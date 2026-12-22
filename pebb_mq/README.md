# pebb_mq

`pebb_mq` 是一个单生产者、多读者的分页广播队列（Paged Evicting Broadcast Buffer，PEBB）。
数据按固定大小的页写入；满页进入 hot cache，超过水位后通过 hibernator 淘汰为冷页。
每个 reader 独立维护 `(page, offset)` 游标，可以落后于生产者从冷页继续读取。

本 crate 是 `no_std`（使用 `alloc`），不依赖标准线程运行时。页帧和控制结构分别向
调用方提供的 `Allocator` 申请；控制结构通过以该 allocator 为 backing 的
`BumpListAlloc` 分配。

## 用法

```rust
use abs_buff::{Demand, TrBuffTryRead, TrBuffTryWrite};
use abs_buff::buffer::{TrSegmMut, TrSegmView};
use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};

let cfg = PebbConfig::new(PageSize::Z1KB, 8)?
    .with_high_water(4)?;
let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new())?;
let (mut writer, mut reader) = pebb.split()?;

let mut write_seg = writer
    .try_write(&Demand::no_more_than(3))
    .pick_left()
    .unwrap();
let _ = write_seg.move_items_from(&[1u8, 2, 3][..]);
drop(write_seg);

let read_seg = reader
    .try_read(&Demand::no_more_than(3))
    .pick_left()
    .unwrap();
assert_eq!(read_seg.least_count(), 3);
```

异步运行时中使用 `TrBuffWrite::write_async` / `TrBuffRead::read_async`。同步
`try_write` / `try_read` 在需要异步淘汰或等待数据时返回 `Stuffed` / `Drained`，
不阻塞。

使用文件 hibernator（需要 `pebb_hib_fs` crate）：

```rust
use pebb_mq::{PageLayout, PageSize, Pebb, PebbConfig};
use pebb_hib_fs::{Hibernator, HibernatorConfig};

let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB)?;
let hib = Hibernator::<u8>::create(
    "/path/to/pebb.bin",
    HibernatorConfig::new(PageSize::Z4KB, 8)?,
    layout,
)?;
let cfg = PebbConfig::new(PageSize::Z1KB, 8)?;
let mut pebb = Pebb::<u8, Hibernator>::new(cfg, hib)?;
let (mut writer, mut reader) = pebb.split()?;
```

## 淘汰与准入算法

高水位时需要分配新页。PEBB 使用基于 reader 游标的 Belady-with-bypass 在线近似：

- 每个 reader 的当前页进入核心维护的有序索引（嵌在 reader 槽位中的侵入式 treap）。
- 对页 `p` 定义 next-use 距离：

  `D(p) = p - max { reader.page | reader.page <= p }`

  没有 reader 位于 `p` 或更旧位置时，视为无穷远。
- 在完整的 `SEALED` 页中选择 `D(p)` 最大的页作为 victim；距离相同选择较旧页。
- 对需要分配的新页 `N`，若 `D(N)` 与 victim 距离都有限且 `D(N) > D(victim)`，
  且有空闲页帧或未分配帧名额，则新页绕过 hot cache，直接写穿到 hibernator；
  否则淘汰 victim 并让新页进入 hot cache。
- 没有 reader、距离为无穷、信息不足以比较或没有空闲帧时，回退到淘汰 victim
  并准入新页；所有页都没有 reader 时选择最旧完整页。
- 绕过的新页先在暂存页帧中接收写入（读者写满前仍可按 hot 读取），写满后立即进入
  淘汰。写入 hibernator 时保持页号升序：写淘汰页 `p` 前，先把更旧的、仍未持久化
  的 hot 页按页号写入并保持其 hot 状态，再用成功写入推进连续持久化上界。

效果与边界：

- reader 游标更新与 next-use 查询为 O(log R)（R 为存活 reader 数）；victim 选择
  遍历受 `max_pages` 限制的页帧链表。
- 活跃 `PebbSegmRef` 始终 pin 住页帧直到 Drop，淘汰完成时只强制摘除没有活跃读段
  的 reader 页引用；reader 游标保留，后续读取走 hibernator。
- `retain_floor` 取所有存活 reader 游标的最小页号，没有 reader 时退化为最旧 hot
  页或 `next_page`。
- 冷页不能重新升为 hot；慢 reader 仍需要从 hibernator 读取已被淘汰或绕过的页。

## Hibernator 接口

hibernator 对元素类型 `T` 泛型；`Pebb<T>` 只要求 `T: Clone`。元素到字节的转换由
hibernator 的关联 encoder/decoder 负责：

- 读写 trait 与 codec trait 的异步方法都以 RPITIT 返回 `impl TrMayCancel`：
  直接 `.await` 是不附加取消令牌的路径，`.may_cancel_with(token).await` 是可选
  取消路径。
- `PageLayout { bytes, align }`：一个上游 PEBB 页的数据字节数与元素对齐要求。
  `PageLayout::for_pebb::<T>(PageSize)` 按 PEBB 页大小计算该布局。
- `TrHibernator<T>`：`split(self, PageLayout) -> (Writer, Reader)`，并带有关联类型
  `Encoder: TrHibernatorEncoder<T>` / `Decoder: TrHibernatorDecoder<T>`。`Writer`
  由 producer 独占，`Reader` 可被多个 reader 共享；`Page: AsRef<[T]>`。
- `TrHibernatorWrite<T>`：
  - `write_page_async(page, &[T])` 写入整页，数据长度必须等于上游页元素容量；
  - 写入页号必须按 PEBB 页号递增，取消后调用方会用同一页号重试整页；
  - `try_flush` / `flush_async`、`close` / `close_async`。
- `TrHibernatorRead<T>`：
  - `read_page_async(page, offset, &Demand<usize>)`：offset 与 demand 均为元素单位；
  - 返回页中的元素已经由 decoder 构造成合法 `T`；
  - `set_retain_floor(floor)` 是保留提示，不是强制删除命令。
- `TrHibernatorEncoder<T>`：把 `&[T]` 写进 `TrBuffWrite<u8>`；`fixed_stride()` 返回
  `Some(stride)` 表示等长编码，`None` 表示变长编码。`encode` 返回
  `impl TrMayCancel<MayCancelOutput = Result<(), E>>`。
- `TrHibernatorDecoder<T>`：从 `TrBuffRead<u8>` 读取，跳过 `skip` 个元素，再把随后
  `count` 个元素写入 `TrBuffWrite<T>`；输出 `T` 通常直接写进 hibernator 的读缓存页。
  `decode` 同样返回 `impl TrMayCancel<MayCancelOutput = Result<(), E>>`。
- `MemoryEncoder<T>` / `MemoryDecoder<T>`：默认的原始内存 codec，仅在 `T: PebbItem`
  时实现。`PebbItem` 是 `unsafe trait`，要求 `T: Copy + 'static`、无 padding、无指针/
  Drop、任意位模式合法；自定义 codec 不受该契约限制。
- `Blackhole`：丢弃页数据的 hibernator 实现，对所有 `T: Clone` 可用。

自定义 codec 的异步方法通常用 `gen_may_cancel_future` 生成具名的 `Async` 类型，
并在内部每个设备 `await` 上传入 `cancel.child_token()`；无需异步设备的实现可以直接
返回 `core::future::ready(...)`。对应方法通过 RPITIT 暴露 `impl TrMayCancel`。

`Pebb<T>` 自身的零大小元素在构造时返回 `PebbConfigError::ZeroSizedItem`。

`PebbSegmRef` 的 `TrSegmRef::move_items_to` 对广播页执行克隆而不是把元素从共享页帧中
移走：这样 `T: Clone` 但非 `Copy` 的元素不会与页帧回收时对原始元素的 drop 重复释放。
