# pebb_hib_fs

`pebb_hib_fs` 是基于 compio 异步文件 API 的 `pebb_mq::TrHibernator` 实现。
它把 PEBB 淘汰或绕过写穿的整页数据编码后写入文件，并在 reader 访问冷页时按
上游页号和元素偏移解码返回 `T`。

- 一个 `Hibernator` 服务一个 PEBB。
- 内部有一个专用 I/O 线程，持有 compio runtime 和文件句柄；所有文件操作在该线程完成。
- 内存页通过调用方传入的 `Allocator` 按 hibernator 自有页大小申请固定数量；控制状态、
  页头、缓存链表和请求节点不产生额外小块分配。文件 I/O 统一通过
  `buffex_compio_adapt` 的设备级适配器，适配层的中转缓冲属于运行期开销。
- `T` 只需 `Clone + Sync`；默认的内存 codec 要求 `T: PebbItem`。自定义 encoder/decoder
  可以支持变长编码和非 POD 类型。
- 读写 trait 与自定义 codec 的异步方法都返回 RPITIT 的 `impl TrMayCancel`，调用方
  可以直接 `.await`，也可以选择 `.may_cancel_with(token).await`。

## 用法

```rust
use pebb_hib_fs::{Hibernator, HibernatorConfig};
use pebb_mq::{PageLayout, PageSize, Pebb, PebbConfig};

let pebb_page_size = PageSize::Z1KB;
let layout = PageLayout::for_pebb::<u8>(pebb_page_size)?;

// 文件路径由调用方指定，父目录必须已经存在。
let hib = Hibernator::<u8>::create(
    "/path/to/pebb-cold-pages.bin",
    HibernatorConfig::new(PageSize::Z4KB, 8)?,
    layout,
)?;

let cfg = PebbConfig::new(pebb_page_size, 8)?
    .with_high_water(4)?;
let mut pebb = Pebb::<u8, Hibernator>::new(cfg, hib)?;
let (mut writer, mut reader) = pebb.split()?;
```

使用自定义 codec 时，`Hibernator` 的类型为
`Hibernator<T, Global, Encoder, Decoder>`，并通过 `create_with_codecs`（或
`create_in_with_codecs`）传入 codec：

```rust
let hib = Hibernator::<Record, Global, RecordEncoder, RecordDecoder>::create_with_codecs(
    "/path/to/pebb-records.bin",
    HibernatorConfig::new(PageSize::Z4KB, 8)?,
    PageLayout::for_pebb::<Record>(PageSize::Z1KB)?,
    RecordEncoder,
    RecordDecoder,
)?;
```

- `HibernatorConfig::new(page_size, memory_pages)` 配置 hibernator 自有的页大小和页数。
  `memory_pages` 至少为 3：1 页控制页、1 页写端暂存页，其余为读端缓存页。
  hibernator 自有页大小可以和上游 PEBB 页大小不同。
- `HibernatorConfig::new` 默认 `retain_file = false`，退出时删除数据文件。
  使用 `.with_retain_file(true)` 保留文件。
- `Hibernator::create` / `create_with_codecs` 使用全局分配器；需要自定义 `Allocator`
  时使用 `create_in` / `create_in_with_codecs`。
- `PageLayout::for_pebb::<T>(pebb_page_size)` 必须与 `Pebb<T>` 实际使用的布局一致。
  `Hibernator::split` 收到的布局与构造布局不一致时，后续读写返回
  `HibernatorError::InvalidLayout`。

## 文件格式

文件由一个固定 64 字节文件头和其后的数据区组成。所有整数字段均为小端。

### 文件头

| 偏移 | 字段 | 说明 |
| --- | --- | --- |
| 0 | magic `PEBBHIB\0` | 8 字节文件标识 |
| 8 | version `u32` | 当前为 1 |
| 12 | mode `u32` | 0 = 等长格式，1 = 变长格式 |
| 16 | items_per_page `u64` | 上游页的元素容量 |
| 24 | stride `u64` | 等长格式每个元素的编码字节数；变长格式为 0 |
| 32 | encoded_page_bytes `u64` | 等长格式单页编码字节数；变长格式为 0 |
| 40 | slice_payload_bytes `u64` | 变长格式每个切片的载荷容量；等长格式为 0 |
| 48 | slice_header_bytes `u64` | 变长格式切片头长度（32）；等长格式为 0 |
| 56 | item_size `u64` | `size_of::<T>()` |

等长格式由 encoder 的 `fixed_stride() == Some(stride)` 选择。第 `p` 页第 `i` 个元素的
文件偏移为：

```text
64 + p * encoded_page_bytes + i * stride
```

变长格式由 `fixed_stride() == None` 选择。文件数据区按固定槽位
`32 + slice_payload_bytes` 字节切分；每个槽位有一个 32 字节切片头：

| 偏移 | 字段 | 说明 |
| --- | --- | --- |
| 0 | page `u64` | 切片所属上游页号 |
| 8 | first_item `u64` | 切片首元素在页内的下标 |
| 16 | item_count `u64` | 切片包含的完整元素数量 |
| 24 | payload_len `u64` | 载荷实际字节数，不超过 `slice_payload_bytes` |

切片按页号、页内元素顺序追加，每个切片只包含同一页的一段连续元素。读取时按
`(page, first_item)` 在已提交切片上二分查找目标切片，再调用 decoder 的 `skip`/`count`
只恢复请求元素；跨切片请求会继续读取后续切片。

文件以读写模式打开，设置 `create(true)` 和 `truncate(true)`：文件不存在时创建，
已存在时截断。写入页按页号顺序提交；页提交前切片或页数据不可见，失败重试会覆盖同一页
未提交的区域。

## 文件与目录

- 文件和目录都由调用方选定：`Hibernator::create` / `create_in` 接收完整的文件路径，
  crate 不提供默认路径，也不创建目录。父目录不存在时，创建返回 I/O 错误。
- 公开 hibernator 句柄不保存路径字段；路径由 I/O 线程在创建时保存，用于打开文件
  以及退出时按选项删除文件。
- 相对路径在创建时按进程当前工作目录转换为绝对路径；之后工作目录变化不影响退出时删除。
- 同一路径不应被多个 `Hibernator` 同时打开；每个实例都会截断文件。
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

- 写入：每个 `write_page_async` 接收 `&[T]`，长度必须等于上游页元素容量，页号必须按
  PEBB 页号递增。写端把 `T` 编码进暂存页；等长格式按固定步长分块写入，变长格式逐元素
  切成切片。取消或失败后可以用同一页号重试整页。
- 读取：`read_page_async(page, offset, &Demand<usize>)` 的偏移与上下界均为元素；返回页
  中的 `T` 已由 decoder 恢复，并直接写入读缓存页。返回的 `HibernatorPage` 引用有限数量
  的读缓存页，直到 Drop 才归还。多个等待者共享同一缓存窗口。
- 写端暂存页同时作为读解码的字节暂存页，二者互斥使用；写操作与冷页解码因此在该页上
  串行化。读缓存页不足时新的读请求等待旧 `HibernatorPage` 释放。
- decoder 直接通过 `TrBuffWrite<T>` 写进读缓存页；若 decoder 写出的元素数不足或多于请求，
  返回格式/计数错误，不交付半页。
- 编解码器错误类型必须能转成 `HibernatorError`（或直接使用 `HibernatorError`）；默认
  内存 codec 的错误类型是 `Infallible`。
- 运行期间不回收已写入的外存数据，文件会随上游页号增长；退出时按 `retain_file`
  选项保留或删除。崩溃一致性/掉电语义不在提供范围内。
