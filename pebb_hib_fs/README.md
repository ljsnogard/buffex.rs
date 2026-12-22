# pebb_hib_fs

`pebb_hib_fs` 是基于 compio 异步文件 API 的 `pebb_mq::TrHibernator` 实现。
它把 PEBB 淘汰或绕过写穿的整页数据写入文件，并在 reader 访问冷页时按页号和字节偏移返回数据。

- 一个 `Hibernator` 服务一个 PEBB。
- 内部有一个专用 I/O 线程，持有 compio runtime 和文件句柄；所有文件操作在该线程完成。
- 内存只通过调用方传入的 `Allocator` 按 hibernator 自有页大小申请固定数量的页，数据路径不使用小块分配。
- 只处理字节页，不解释元素类型；上游页的字节数与对齐由构造时传入的 `pebb_mq::PageLayout` 描述。

## 用法

```rust
use pebb_hib_fs::{Hibernator, HibernatorConfig};
use pebb_mq::{PageLayout, PageSize, Pebb, PebbConfig};

let pebb_page_size = PageSize::Z1KB;
let layout = PageLayout::for_pebb::<u8>(pebb_page_size)?;

// 文件路径由调用方指定，父目录必须已经存在。
let hib = Hibernator::create(
    "/path/to/pebb-cold-pages.bin",
    HibernatorConfig::new(PageSize::Z4KB, 8)?,
    layout,
)?;

let cfg = PebbConfig::new(pebb_page_size, 8)?
    .with_high_water(4)?;
let mut pebb = Pebb::<u8, Hibernator>::new(cfg, hib)?;
let (mut writer, mut reader) = pebb.split()?;
```

- `HibernatorConfig::new(page_size, memory_pages)` 配置 hibernator 自有的页大小和页数。
  `memory_pages` 至少为 3：1 页控制页、1 页写端暂存页，其余为读端缓存页。
  hibernator 自有页大小可以和上游 PEBB 页大小不同。
- `HibernatorConfig::new` 默认 `retain_file = false`，退出时删除数据文件。
  使用 `.with_retain_file(true)` 保留文件。
- `Hibernator::create` 使用全局分配器；需要自定义 `Allocator` 时使用
  `Hibernator::create_in(path, config, layout, alloc)`。
- `PageLayout::for_pebb::<T>(pebb_page_size)` 必须与 `Pebb<T>` 实际使用的布局一致。
  `Hibernator::split` 收到的布局与构造布局不一致时，后续读写返回 `HibernatorError::InvalidLayout`。

## 文件与目录

- 文件和目录都由调用方选定：`Hibernator::create` / `create_in` 接收完整的文件路径，
  crate 不提供默认路径，也不创建目录。父目录不存在时，创建返回 I/O 错误。
- 公开 hibernator 句柄不保存路径字段；路径由 I/O 线程在创建时保存，用于打开文件
  以及退出时按选项删除文件。
- 文件以读写模式打开，设置 `create(true)` 和 `truncate(true)`：
  文件不存在时创建，已存在时截断为 0。
- 相对路径在创建时按进程当前工作目录转换为绝对路径；之后工作目录变化不影响退出时删除。
- 同一路径不应被多个 `Hibernator` 同时打开；每个实例都会截断文件。
- 文件内容按上游 PEBB 页号顺序写入，页数据位于文件偏移
  `page_no * PageLayout::bytes()`，没有额外文件头。hibernator 拒绝页号不连续的写入。
- 文件的物理内容可能包含未提交页的残余字节；只有成功提交的页号前缀可读。

### 析构与文件生命周期

- `Pebb` 持有 hibernator 的 writer 和 reader 句柄。`Pebb` 析构会释放它持有的句柄。
- 控制页维护外部引用计数。最后一个 `Hibernator`/writer/reader 句柄以及所有由
  `read_page_async` 借出的 `HibernatorPage`（及其所属读段）都释放后，I/O 线程退出，
  释放控制页和 hibernator 内存页，并关闭文件。
- 默认 `retain_file = false`：文件关闭后，I/O 线程尝试删除创建时指定的文件。
  删除失败不会阻止线程退出，文件可能残留。
- `with_retain_file(true)`：文件保留在磁盘上，由调用方清理。
- 删除发生在 I/O 线程退出阶段，是异步的。句柄全部释放后，如果立即用同一路径新建
  hibernator，应先确认旧文件已删除，或使用保留选项自行管理。
- 再次用相同路径调用 `Hibernator::create` 会截断现有文件，之前的内容丢失。
- `set_retain_floor` 只记录提示，不删除文件中的数据；`close` 只关闭写端，不删除文件；
  `flush` 不提供 `fsync` 语义。
- 如果某个冷页视图仍然存活，文件句柄会保持打开直到该视图释放。

## 行为与边界

- 写入：每个 `write_page_async` 通过一个固定大小的写暂存页分块写入；数据长度必须等于
  `PageLayout::bytes()`，页号必须按 PEBB 页号递增。取消或失败后可以用同一页号重试整页。
- 读取：`read_page_async(page, byte_offset, &Demand<usize>)` 的偏移与上下界均为字节；
  返回页的字节起点满足 `PageLayout::align`。返回的 `HibernatorPage` 引用有限数量的读缓存页，
  直到 Drop 才归还。多个等待者共享同一缓存窗口。
- 内存页数量固定；读缓存页不足时新的读请求等待旧 `HibernatorPage` 释放。
- `TrHibernatorRead` 的安全契约要求返回页满足对齐与长度；错误或取消路径不会交付未提交页。
- 运行期间不回收已写入的外存数据，文件会随上游页号增长；退出时按 `retain_file`
  选项保留或删除。崩溃一致性/掉电语义不在提供范围内。
