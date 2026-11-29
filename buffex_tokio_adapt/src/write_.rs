//! 出向适配：把**任意** `tokio::io::AsyncWrite` 设备变成
//! [`TrBuffWrite`](abs_buff::TrBuffWrite) / [`TrBuffTryWrite`](abs_buff::TrBuffTryWrite)。
//!
//! # 两种驱动方式
//!
//! 「环 → 设备」的搬运总得有人跑。本适配器给出两个构造入口，选哪一个取决于
//! **上层协议栈会不会替适配器调收尾入口**：
//!
//! | 构造入口 | 谁在驱动「环 → 设备」 | 适用场合 |
//! | --- | --- | --- |
//! | [`BuffWrite::try_new`] | **调用方**：每次 `try_write` / `write_async` 顺带推一轮，`flush_async` / `close_async` 负责收尾 | 调用方自己就是搬运循环（单次收发、benchmark、测试里的假设备） |
//! | [`BuffWrite::try_new_local`] | **后台泵**：构造时经 `abs_art-tokio` 的 `LocalScope` 投到**本线程**那条 `LocalSet` 上，此后自行搬运 | 只借段、**不保证**每次都会走收尾入口的协议栈（例如 `smux_v1`：它在握手每帧后调 `TrBuffFlush::flush_async`，数据面则可能长时间 park） |
//!
//! ## 为什么需要第二种：`TrBuffWrite` 没有 flush 钩子
//!
//! 按需驱动形态的搬运是**借段的副作用**：`write_async` 先冲一轮「环 → 设备」，再借出
//! 空段。上层写泵一旦「把最后一个分片提交进环、然后挂到『等下层有新字节』」，那个分片
//! 就再也没人搬——它在环里等着下一次 `write_async`，而下一次永远不来了。`smux_v1` 的
//! 写泵曾经正是这个形状（连接写环一空就 park），于是握手帧只出去一部分、连接静止。
//! 现在 `smux_v1` 会在握手每帧后与连接退出时按 `TrBuffFlush` 收尾，因此**它不再是
//! 这种协议栈**；本形态仍然适用于"完全不做收尾"的上层。
//!
//! 自驱动形态把这个缺口补上：后台泵**独立于调用方**地循环「借读段（环空则 park）→
//! 写设备 → 提交」，因此「提交进环」本身就等于「迟早送达设备」，不需要谁记得调 flush。
//!
//! 另一条补法（`2026-10` 起可用）：协议栈按 `abs_buff::TrBuffFlush` 在收尾时显式
//! `flush_async` / `close_async`。`smux_v1` 现在正是这样做的——握手每写出一帧就 flush
//! 一次、连接退出时封口——因此**它既可以配 `try_new`，也可以配 `try_new_local`**。
//!
//! ## 为什么后台泵挂在 `LocalScope` 上，而不是 `tokio::spawn`
//!
//! 泵要 await `move_items_into_output_async`，而它的 future 由 `abs_buff` 经 **GAT 投影**
//! （`TrOutput::WriteAsync<'f>`）取得；GAT 投影**不传递 auto trait**：`tokio::spawn`
//! 要求 `Send`，即使设备本身是 `Send`（socket 就是），编译器也证明不出泵 future 是
//! `Send`（rust-lang/rust#100013）。`LocalScope::spawn_local` 不要求 `Send`，因此它是
//! 本 crate 唯一可行的后台投递点。
//!
//! 代价是**构造点必须在本地作用域的驱动栈内**（tokio 的 `LocalSet::run_until`，即
//! [`TrLocalScope::run_until`](abs_art::TrLocalScope::run_until) 内）；否则
//! `spawn_local` 会 panic。这也是「自驱动形态只在本线程内运行」的字面含义。
//!
//! # 按需驱动形态（`try_new`）的语义
//!
//! [`BuffWrite`] 自己持有环（`mm_ptr::Shared<Ring<…>>`，经 `Ring::split_unchecked` 拆成两半）
//! 与设备：
//!
//! * 调用方经 [`TrBuffWrite`](abs_buff::TrBuffWrite) /
//!   [`TrBuffTryWrite`](abs_buff::TrBuffTryWrite) 往环里写段；
//! * 「环 → 设备」的搬运由本适配器**按需推进**：`try_write` 借段前先同步冲一轮
//!   （try-once，设备此刻收不下就返回 `Stuffed`），`write_async` 在等空间的过程中持续
//!   推进；收尾用 [`BuffWrite::flush_async`] / [`BuffWrite::close_async`] 把数据送出去。
//!
//! 段 drop 只是把数据提交进环（`advance_write`），**不代表已经写进设备**；因此调用方
//! 在收尾时必须 await 一次 [`BuffWrite::flush_async`]（或 [`BuffWrite::close_async`]）。
//!
//! # 自驱动形态（`try_new_local`）的语义
//!
//! * 构造时把设备与环的读半部移进后台泵，泵经 `LocalScope` 投到本线程队列上；
//! * 适配器只保留环的写半部：`try_write` / `write_async` 就是**环**的借段（环满时
//!   park，由泵提交消费量后唤醒）；
//! * 泵退出时**关闭环的消费端**，因此此后借段一律拿到 `ProducerError::Closing`；
//! * [`BuffWrite::flush_async`] = 等环被泵取空；[`BuffWrite::close_async`] = 关生产端
//!   + 等泵把剩余数据交给设备、`shutdown` 之后退出（设备错误经它记进 `err_`）；
//! * **`drop` 适配器 = 关生产端 + detach 泵**：已提交进环的字节仍会被搬完并
//!   `shutdown`。前提是本线程此后仍在驱动那条队列（丢完适配器再走几轮 `run_until`）。
//!
//! # 分配点（见 [`TrAllocConfig`](crate::TrAllocConfig)）
//!
//! 写向用到的分配点都从配置 `C` 里取：
//!
//! * 环的缓冲本体 `Box<[MaybeUninit<u8>], _>` ← `C::RingBodyAlloc`；
//! * 装环的 `mm_ptr::Shared<Ring<…>, _>` ← `C::RingSharedAlloc`。
//!
//! # 零拷贝：段直连设备
//!
//! 搬运**不经中转缓冲**：借到环的读段后，直接把段交给
//! `move_items_into_output_async(&mut output)`（`output` 是 [`WriteAsOutput`]
//! 包的设备）。该方法不带 `Demand`，会循环把段内剩余元素交给设备直到段空或出现
//! 终止错误；设备收下多少，段的 offset 就推进多少，drop 时按该量
//! `advance_read` 释放环空间。
//!
//! 这条路径依赖「部分搬运是逐段提交的」：内部每次设备写完成才计入已搬量并推进 offset，
//! 因此「设备只收下一部分」不会丢字节——没写完的部分仍在段里，下一次继续。真正可能
//! 丢数据的是设备自己「已吃进字节、却没能把计数交出来」，那是设备侧的取消语义。
//!
//! # 不空转（no busy-wait）的三条保证
//!
//! `2026-10-02` 的 `buffex_uds_comp_experiment` 观察到 tokio 侧进程 100% CPU 空转，
//! 根因都在出向泵的「进展」判据与收尾循环上。本模块据此定下三条保证：
//!
//! 1. **`pump_` 的返回值只表示「真的向设备交付了至少 1 个字节」**，不以「结果里含
//!    `Left`」为准——`SomeOf::Both(0, err)` 也含 `Left`，按它算进展就是无限循环；
//! 2. **任何带错误的结果都先记进 `err_`**（含 `Both(n, err)`），设备错误不允许被
//!    吞掉：调用方的 `flush_async` / `close_async` 据此终止并可用 `take_error` 取回
//!    真实原因（例如对端退出后的 `EPIPE`）；
//! 3. **收尾循环遇到「环里还有数据、但一整轮零字节交付且设备未报错」时记一条
//!    `WriteZero` 并终止**，绝不重试到天荒地老。
//!
//! 另外，设备在**非空**缓冲上返回 `Ok(0)` 时，上游 `move_items_into_output_async`
//! 自己会空转（内层退回、外层 `continue`），且不让出执行体——`tokio::time::timeout`
//! 都插不进去。这个违约行为在设备边界由 [`ZeroWriteAsErr`] 翻成 `WriteZero` 错误，
//! 适配器便可按第 2、3 条正常收尾。

use core::{
    borrow::{Borrow, BorrowMut},
    io,
    mem::MaybeUninit,
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll},
};

use tokio::io::{AsyncWrite, AsyncWriteExt};

use abs_art::{SPAWN_LOCAL, TrJoinHandle, TrLocalScope};
use abs_art_tokio::{JoinHandle, Runtime};
use abs_buff::{
    Demand, TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite,
    buffer::{TrSegmRef, TrProducerState},
    error::{TrErrorWrapper, WriteErrTag},
    x_deps::{abs_cancel, anylr},
};
use abs_buff_tokio_adapt::{WriteAsOutput, x_deps::tokio};
use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};
use anylr::{SomeOf, some_of::SomeLR};
use buffex::{
    ring::{ProducerError, Ring, RingReader, RingSegmMut, RingWriter},
    x_deps::abs_buff,
};

use crate::{
    alloc_::{DefaultAllocConfig, TrAllocConfig},
    shared_::{InvalidCapacity, RingBufOf, SharedRingOf, poll_once_, split_ring_},
};

/// 出向适配器的写半部类型（容器与缓冲本体由配置 `C` 决定）。
pub type WriterOf<C, S> = RingWriter<S, RingBufOf<C>, u8>;

/// 出向适配器的读半部类型（内部泵持有）。
pub type ReaderOf<C, S> = RingReader<S, RingBufOf<C>, u8>;

/// 自驱动形态的后台泵句柄；它的输出是「设备错误」。
type LocalPump_ = JoinHandle<Option<(io::Error, WriteErrTag)>>;

/// 构造**自驱动**形态时的失败原因。
///
/// [`BuffWrite::try_new`]（按需驱动形态）只可能因容量失败，因此它仍然只返回
/// [`InvalidCapacity`]；本类型只服务于 [`BuffWrite::try_new_local`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryNewError {
    /// 容量不在 ring 允许的区间内（见 [`Ring::check_buffer_size`]）。
    InvalidCapacity(usize),
    /// 当前线程不在 tokio 运行时上下文内，取不到本地作用域。
    NotInRuntime,
}

impl core::fmt::Display for TryNewError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            TryNewError::InvalidCapacity(cap) => {
                write!(f, "容量 {cap} 不在 ring 允许的区间内")
            }
            TryNewError::NotInRuntime => write!(
                f,
                "不在 tokio 运行时上下文内：自驱动形态要把后台泵投到本线程的 LocalScope 上"
            ),
        }
    }
}

impl core::error::Error for TryNewError {}

/// 取本线程的本地作用域（`SPAWN_LOCAL` 能力）。
///
/// 先用 `Handle::try_current` 把「不在运行时上下文内」翻成可返回的错误；
/// 「在运行时内、但不在 `LocalSet` 驱动栈内」无法在构造点探测，由 `spawn_local`
/// 自己 panic（见 [`BuffWrite::try_new_local`] 的 `# Panics`）。
fn local_scope_() -> Result<abs_art_tokio::LocalScope, TryNewError> {
    if tokio::runtime::Handle::try_current().is_err() {
        return Result::Err(TryNewError::NotInRuntime);
    }
    // 已在 tokio 上下文内，`current()` 不会 panic。
    Result::Ok(Runtime::<{ SPAWN_LOCAL }>::current().local_scope())
}

/// 把**任意** tokio [`AsyncWrite`] 设备接上 `buffex` 环的写端适配器。
///
/// 实现 [`TrBuffTryWrite`](abs_buff::TrBuffTryWrite) 与
/// [`TrBuffWrite`](abs_buff::TrBuffWrite)；「环 → 设备」由谁驱动取决于构造入口，
/// 见模块文档的两种驱动方式。
///
/// # 类型参数
///
/// * `C`——分配器配置（默认 [`DefaultAllocConfig`]：各分配点都用 `Global`）；
/// * `S`——环的共享容器（默认 `mm_ptr::Shared`，由配置选分配器）。
///
/// # Examples
///
/// ```no_run
/// #![feature(allocator_api)]
/// use buffex_tokio_adapt::{BuffWrite, DefaultAllocConfig};
///
/// # async fn demo(dev: tokio::io::Sink) {
/// let mut w = BuffWrite::<_, DefaultAllocConfig>::try_new(
///     dev,
///     4096,
///     DefaultAllocConfig,
/// )
/// .expect("容量须在 ring 允许范围内");
/// // 写入后记得收尾（把环内数据真正写进设备）：
/// w.close_async().await.expect("写方向应正常关闭");
/// # }
/// ```
pub struct BuffWrite<W, C = DefaultAllocConfig, S = SharedRingOf<C>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    /// 环的共享容器（查容量 / 「已提交、尚未被设备收下」的字节数）。
    ring_: S,
    /// 调用方这一侧的写半部：**两种驱动方式都从这里借段**。
    tx_: RingWriter<S, RingBufOf<C>, u8>,
    /// 驱动方式（设备与环的读半部在谁手里）。
    drive_: Drive_<W, C, S>,
    /// 最近一次设备写错误及其标签（经 `take_error` 取回）。
    err_: Option<(io::Error, WriteErrTag)>,
}

/// [`BuffWrite`] 的驱动方式。
enum Drive_<W, C, S>
where
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    /// **调用方驱动**（`try_new`）：设备与环的读半部就在适配器里。
    Manual {
        /// 外部设备。
        dev_: W,
        /// 环的读半部（借出后交给设备）。
        rx_: RingReader<S, RingBufOf<C>, u8>,
    },
    /// **本线程自驱动**（`try_new_local`）：设备与读半部在后台泵里。
    Local {
        /// 后台泵句柄；`None` 表示已经被 `close_async` 取走。
        pump_: Option<LocalPump_>,
    },
}

// 同 `BuffRead`：适配器自身不依赖固定地址（环由 `Shared` 分配，地址稳定）。
impl<W, C, S> Unpin for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{}

// `B = RingBufOf<C>` 从不满足 `Debug`（`MaybeUninit`），环半部因而都不 `Debug`，
// 所以这里手写：只打印驱动方式的名字与错误槽。
impl<W, C, S> core::fmt::Debug for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let mode = match self.drive_ {
            Drive_::Manual { .. } => "manual",
            Drive_::Local { .. } => "local",
        };
        f.debug_struct("BuffWrite")
            .field("mode", &mode)
            .field("err_", &self.err_)
            .finish_non_exhaustive()
    }
}

impl<W, C, S> Drop for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    /// 自驱动形态的收尾：**关生产端 + detach 泵**。
    ///
    /// 只丢适配器不能等于「丢掉还没上网的字节」：关生产端会让泵在取空环之后正常退出
    /// （并 `shutdown` 设备），detach 则让它继续在本线程队列上跑完——本线程只要还在
    /// 驱动那条队列（`run_until`）就会推进。按需驱动形态没有后台任务，drop 即原样。
    fn drop(&mut self) {
        if let Drive_::Local { pump_ } = &mut self.drive_ {
            self.tx_.close();
            if let Option::Some(pump) = pump_.take() {
                // tokio 的 `JoinHandle` 丢弃即 detach；这里显式调用，不依赖各后端差异。
                pump.detach();
            }
        }
    }
}

impl<W, C> BuffWrite<W, C, SharedRingOf<C>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
{
    /// 用「设备 + 环容量 + 分配器配置」构造**按需驱动**的写端适配器（容器 `Shared`、
    /// 缓冲本体 [`RingBufOf<C>`]）。
    ///
    /// 搬运由调用方在 `try_write` / `write_async` / `flush_async` / `close_async` 上
    /// 顺带推进，**不 spawn 任何任务**；调用方不调收尾入口，环里的数据就送不出去。
    ///
    /// # Errors
    ///
    /// `cap` 不在 ring 允许的容量区间内时返回 [`InvalidCapacity`]。
    pub fn try_new(dev: W, cap: usize, alloc_cfg: C) -> Result<Self, InvalidCapacity> {
        let ring = crate::shared_::alloc_ring_(cap, &alloc_cfg)?;
        let (tx, rx) = split_ring_(ring.clone());
        Ok(BuffWrite {
            ring_: ring,
            tx_: tx,
            drive_: Drive_::Manual { dev_: dev, rx_: rx },
            err_: Option::None,
        })
    }
}

impl<W, C> BuffWrite<W, C, SharedRingOf<C>>
where
    W: AsyncWrite + Unpin + 'static,
    C: TrAllocConfig + 'static,
    C::RingBodyAlloc: 'static,
    C::RingSharedAlloc: 'static,
{
    /// 用「设备 + 环容量 + 分配器配置」构造**自驱动**的写端适配器：设备与环的读半部
    /// 移进后台泵，泵经 `abs_art-tokio` 的 [`LocalScope`](abs_art_tokio::LocalScope)
    /// 投到**本线程**那条 `LocalSet` 上，此后自行把环里的字节搬给设备。
    ///
    /// 这是「上层协议栈只会借段、且**不保证**在收尾时调
    /// [`TrBuffFlush`](abs_buff::TrBuffFlush)」时的正确入口；自 `2026-10` 起
    /// `smux_v1` 会在握手每帧后与连接退出时收尾，**两种入口都能用**，本入口省掉的是
    /// 「谁来推那一跳」的显式约定。
    ///
    /// # Errors
    ///
    /// * [`TryNewError::InvalidCapacity`]——`cap` 不在 ring 允许的容量区间内；
    /// * [`TryNewError::NotInRuntime`]——当前线程不在 tokio 运行时上下文内。
    ///
    /// # Panics
    ///
    /// 在 tokio 运行时内、但**不在本地作用域驱动栈内**时 panic（`LocalSet::spawn_local`
    /// 的行为）：调用点要落在 [`TrLocalScope::run_until`] 内部。
    pub fn try_new_local(dev: W, cap: usize, alloc_cfg: C) -> Result<Self, TryNewError> {
        let ring = crate::shared_::alloc_ring_(cap, &alloc_cfg)
            .map_err(|InvalidCapacity(cap)| TryNewError::InvalidCapacity(cap))?;
        let (tx, rx) = split_ring_(ring.clone());
        let scope = local_scope_()?;
        let pump = scope.spawn_local(write_pump_::<W, C, SharedRingOf<C>>(dev, rx));
        Ok(BuffWrite {
            ring_: ring,
            tx_: tx,
            drive_: Drive_::Local {
                pump_: Option::Some(pump),
            },
            err_: Option::None,
        })
    }
}

impl<W, C, S> BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    /// 取回最近一次设备的写错误及其标签（取走即清空）。
    ///
    /// 自驱动形态下，错误由后台泵带出、在 [`close_async`](Self::close_async) 里落进
    /// 本槽；不调 `close_async` 就丢适配器时，错误随泵一起消失（只能从
    /// `ProducerError::Closing` 看出「写方向没了」）。
    pub fn take_error(&mut self) -> Option<(io::Error, abs_buff::error::WriteErrTag)> {
        self.err_.take()
    }

    /// 环容量（元素个数）。
    pub fn capacity(&self) -> usize {
        self.ring_.borrow().capacity()
    }

    /// 环里还有多少**已提交、尚未被设备收下**的字节。
    ///
    /// 按需驱动形态下由调用方推进，因此它只在 `flush_async` / `close_async` 之后才保证
    /// 归零；自驱动形态下泵会尽快把它清零。
    pub fn data_size(&self) -> usize {
        self.ring_.borrow().data_size()
    }

    /// 借出可写段（try-once）。
    ///
    /// * 按需驱动：先同步冲一轮「环 → 设备」，再尝试借出空段；
    /// * 自驱动：只借段（搬运在后台泵里）。
    ///
    /// # Errors
    ///
    /// 环满返回 `Stuffed`；写方向已关闭返回 `Closing`（错误详情经
    /// [`take_error`](Self::take_error) 取回）。
    pub fn try_write<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> SomeOf<RingSegmMut<'f, RingBufOf<C>, u8>, ProducerError<usize>> {
        if matches!(&self.drive_, Drive_::Manual { .. }) {
            // 同步冲一轮：把环里已提交的数据交给设备（try-once，设备收不下就算了）。
            let _ = poll_once_(self.pump_(NonCancellableToken::new()));
            if self.err_.is_some() {
                return SomeOf::new_right(ProducerError::Closing);
            }
        }
        // 自驱动形态：设备那侧有泵，「写方向没了」由泵关消费端表达 —— 环自己给 Closing。
        self.tx_.try_write(demand)
    }

    /// 借出可写段（异步）：环满时先推进「环 → 设备」的搬运，再等生产端腾出空间。
    ///
    /// 调用方可经 [`may_cancel_with`](abs_cancel::TrMayCancel::may_cancel_with) 装入
    /// 取消信号。
    pub fn write_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> BuffWriteOpAsync<'f, 'f, W, C, S> {
        BuffWriteOpAsync::new(self, demand)
    }

    /// 把环里已提交的数据尽量搬给设备（异步，可取消）。
    ///
    /// 调用方在「不再写新数据、但要求已提交数据确实送达设备」时 await 它。自驱动形态下
    /// 它就是「等泵把环取空」。
    pub fn flush_async(&mut self) -> BuffWriteFlushOpAsync<'_, '_, W, C, S> {
        BuffWriteFlushOpAsync::new(self)
    }

    /// 冲刷剩余数据并 `shutdown` 设备（关闭写方向）。
    ///
    /// 之后 [`try_write`](Self::try_write) 一律返回 `Closing`。
    ///
    /// # Errors
    ///
    /// 设备写 / `shutdown` 出错时返回 `Closing`（详情经
    /// [`take_error`](Self::take_error) 取回）。
    pub fn close_async(&mut self) -> BuffWriteCloseOpAsync<'_, '_, W, C, S> {
        BuffWriteCloseOpAsync::new(self)
    }

    /// 推一轮「环 → 设备」的搬运（try-once），返回**本次是否真的向设备交付了至少
    /// 1 个字节**。
    ///
    /// 这是**按需驱动形态**的搬运路径：`try_write` 用 [`poll_once_`] 同步推一轮，
    /// `write_async` / `flush_async` / `close_async` 直接 await 它。自驱动形态的设备在
    /// 后台泵手里，本函数立即返回 `false`。
    ///
    /// # 为什么「有进展」的判据是「搬出量 > 0」
    ///
    /// [`SomeOf`] 的 `Both(0, err)` 也**含** `Left`：若按「含 `Left` 就算有进展」，
    /// 调用方的 `while pump_().await {}` 会永远转下去——段每次按已搬出量 0 提交、环里
    /// 数据一个不少，设备错误又没被记下，表现为进程 100% CPU 空转且真实错误（例如
    /// 对端退出后的 `EPIPE`）被吞掉。因此这里：**任何**带错误的结果都先记进 `err_`
    /// （`Both(n, err)` 也记），返回值只看搬出的字节数。
    async fn pump_<K>(&mut self, cancel: K) -> bool
    where
        K: TrCancellationToken,
    {
        if self.err_.is_some() {
            return false;
        }
        // 自驱动形态：搬运不在本对象里。
        let Drive_::Manual { dev_, rx_ } = &mut self.drive_ else {
            return false;
        };
        let demand = Demand::at_least(1);
        let some = rx_.try_read(&demand);
        let Option::Some(mut segm) = some.pick_left() else {
            return false; // 环空
        };
        // 设备边界上把非空缓冲的 `Ok(0)` 判成 `WriteZero`：上游的输出搬移在
        // 「0 字节且无错误」时会空转（见 [`ZeroWriteAsErr`] 的文档）。
        let moved = {
            let mut dev = ZeroWriteAsErr(&mut *dev_);
            let mut output = WriteAsOutput::new(&mut dev);
            segm.move_items_into_output_async(&mut output)
                .may_cancel_with(cancel.child_token())
                .await
        };
        // 段在这里 drop：按已写出量 `advance_read`，释放环空间并唤醒等待的写端。
        drop(segm);
        match moved.into_inner() {
            // 正常交付。`ZeroWriteAsErr` 已把「0 字节且无错误」拦成错误，因此这里
            // `n` 正常都大于 0；真出现 0 也如实报「没有进展」。
            SomeLR::Left(n) => n > 0,
            // 取消由调用方令牌表达，不是粘性设备错误；交给外层循环返回
            // `ProducerError::Cancelled`。
            SomeLR::Right(err) if err.tag() == WriteErrTag::Cancelled => false,
            SomeLR::Both(n, err) if err.tag() == WriteErrTag::Cancelled => n > 0,
            // 一个字节都没写出、只有错误：记错误并收工。
            SomeLR::Right(err) => {
                self.err_ = Option::Some(take_io_err_(err));
                false
            }
            // 写出了一部分又出错：错误照记，但本次确实有进展。
            SomeLR::Both(n, err) => {
                self.err_ = Option::Some(take_io_err_(err));
                n > 0
            }
        }
    }

    /// 记一条「设备零进展」错误：环里还有数据，但一整轮搬运一个字节都没推出去、
    /// 设备也没有给出任何错误。
    ///
    /// 这种状态不会自愈（再试还是同样结果）。收尾循环（`flush_async` / `close_async`）
    /// 用它把「无进展」变成**终止性**错误，而不是继续重试空转 CPU。错误详情可经
    /// [`take_error`](Self::take_error) 取回。
    fn note_zero_progress_(&mut self) {
        self.err_.get_or_insert_with(|| {
            (
                io::Error::new(
                    io::ErrorKind::WriteZero,
                    "设备未接受任何字节且未报错（零进展）",
                ),
                WriteErrTag::Unknown,
            )
        });
    }
}

/// 环读半部的收尾守卫：**退出时关闭消费端**。
///
/// `RingReader` 被 drop **不**置位 `CONSUMER_CLOSED`（`buffex` 的关闭是显式动作），
/// 而泵退出后必须让写端从「环满而 park」变成「拿到 `Closing`」——否则上层会在没人
/// 消费的环上永久 park。因此泵把读半部交本守卫独占持有，退出（含提前 `return`）时
/// 统一关一次。
struct ReaderGuard_<S, B>(RingReader<S, B, u8>)
where
    S: Borrow<Ring<B, u8>>,
    B: BorrowMut<[MaybeUninit<u8>]>;

impl<S, B> Deref for ReaderGuard_<S, B>
where
    S: Borrow<Ring<B, u8>>,
    B: BorrowMut<[MaybeUninit<u8>]>,
{
    type Target = RingReader<S, B, u8>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<S, B> DerefMut for ReaderGuard_<S, B>
where
    S: Borrow<Ring<B, u8>>,
    B: BorrowMut<[MaybeUninit<u8>]>,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<S, B> Drop for ReaderGuard_<S, B>
where
    S: Borrow<Ring<B, u8>>,
    B: BorrowMut<[MaybeUninit<u8>]>,
{
    fn drop(&mut self) {
        self.0.close();
    }
}

/// 「环 → 设备」的后台泵（自驱动形态）：环空则 park，有数据就交给设备。
///
/// 返回 `Some(设备错误)` 表示设备写失败（或 `shutdown` 失败）；`None` 表示生产端关闭、
/// 环已取空，随后已 `shutdown` 设备。
async fn write_pump_<W, C, S>(
    dev: W,
    rx: RingReader<S, RingBufOf<C>, u8>,
) -> Option<(io::Error, WriteErrTag)>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    let mut dev = ZeroWriteAsErr(dev);
    let mut rx = ReaderGuard_(rx);
    loop {
        // 借读段：环空时 park，由生产者的 `advance_write` 唤醒；生产端关闭且环已排空时
        // 这里给 `Closing`，`pick_left()` 于是为 `None`，泵进入收尾。
        let demand = Demand::at_least(1);
        let some = rx.read_async(&demand).await;
        let Option::Some(mut segm) = some.pick_left() else {
            break;
        };
        // 段要握到设备写完再 drop：`advance_read` 在 drop 时发生，等待空间的写端据此被
        // 唤醒。「设备只收下一部分」不会丢字节——没写完的部分仍留在段里。
        let moved = {
            let mut output = WriteAsOutput::new(&mut dev);
            segm.move_items_into_output_async(&mut output)
                .await
        };
        drop(segm);
        match moved.into_inner() {
            SomeLR::Left(_) => {}
            SomeLR::Right(err) => return Option::Some(take_io_err_(err)),
            SomeLR::Both(_n, err) => return Option::Some(take_io_err_(err)),
        }
    }
    // 正常收尾：关掉写方向，对端因此看到 EOF。
    let _ = dev.shutdown().await;
    Option::None
}

/// 设备包装：把**非空缓冲**上的 `Ok(0)` 翻译成 [`io::ErrorKind::WriteZero`] 错误。
///
/// # 为什么必须在设备边界拦截
///
/// `abs_buff` 的 `move_items_into_output_async` 在「设备返回 0 字节且无错误」时会
/// **空转**：内层 `segm_ref_output_async_` 看到 `Ok(0)` 就退回 `Left(0)`，外层
/// `segm_ref_move_items_into_output_async_` 拿不到错误便 `continue` 再试一次，形成
/// 永不退出的紧循环——而且循环里没有任何让出点，连 `tokio::time::timeout` 都无法
/// 插进来（`2026-10-02` 的实验里，这个情形只能靠设备侧计数才观察得到）。
///
/// tokio 的 `AsyncWrite` 只在「空缓冲」时允许 `Ok(0)`；非空缓冲返回 0 是设备违约，
/// `std::io::Write::write_all` 与 `tokio::io::AsyncWriteExt::write_all` 对它的处置
/// 都是 `WriteZero`。这里在**设备边界**做同样的判定，把违约变成终止性设备错误，
/// 适配器便可按 [`BuffWrite::pump_`] 的规则记错误、收尾返回。
///
/// 合法设备（非空缓冲要么写 `n > 0`、要么给出错误或 `Pending`）的行为**完全不变**：
/// 包装只借用设备，不改变底层 `poll_*` 的调用方式。
#[derive(Debug)]
struct ZeroWriteAsErr<W>(W);

impl<W> AsyncWrite for ZeroWriteAsErr<W>
where
    W: AsyncWrite + Unpin,
{
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match Pin::new(&mut self.get_mut().0).poll_write(cx, buf) {
            Poll::Ready(Ok(0)) if !buf.is_empty() => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "设备在非空缓冲上写入 0 字节（上游会因此空转）",
            ))),
            other => other,
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

/// 从设备带标签错误里取出 `std::io::Error` 与标签。
///
/// 设备适配器（`WriteAsOutput`）把 IO 错误包成 `TaggedError<io::Error, WriteErrTag>`；
/// `propagated_err()` 由 `abs_buff` 的 `TrErrorWrapper` 提供，能把内层错误原样取回。
fn take_io_err_(
    err: abs_buff_tokio_adapt::x_deps::abs_buff::error::TaggedError<
        io::Error,
        WriteErrTag,
    >,
) -> (io::Error, abs_buff::error::WriteErrTag) {
    let tag = err.tag();
    match TrErrorWrapper::propagated_err(err) {
        Result::Ok(e) => (e, tag),
        // 理论上设备错误都带 `Propagated` 标签；取不到内层错误就把整个标签错误
        // 包成 `io::Error`，保证信息不丢。
        Result::Err(other) => (io::Error::other(other), tag),
    }
}

abs_buff::impl_into_buff_write!([W, C, S] BuffWrite<W, C, S>, u8
    where W: AsyncWrite + Unpin, C: TrAllocConfig,
          S: Borrow<Ring<RingBufOf<C>, u8>>);

impl<W, C, S> TrBuffTryWrite<u8> for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    type SegmMut<'f>
        = RingSegmMut<'f, RingBufOf<C>, u8>
    where
        Self: 'f;

    type Err = ProducerError<usize>;

    #[inline]
    fn try_write<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        BuffWrite::try_write(self, demand)
    }
}

impl<W, C, S> TrBuffWrite<u8> for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    type WriteAsync<'f>
        = BuffWriteOpAsync<'f, 'f, W, C, S>
    where
        Self: 'f;

    #[inline]
    fn write_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::WriteAsync<'f> {
        BuffWrite::write_async(self, demand)
    }
}

impl<W, C, S> TrProducerState for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    #[inline]
    fn producer_state(&self) -> Option<(usize, bool)> {
        self.tx_.producer_state()
    }
}

abs_buff::impl_into_buff_flush!([W, C, S] BuffWrite<W, C, S>, u8
    where W: AsyncWrite + Unpin, C: TrAllocConfig,
          S: Borrow<Ring<RingBufOf<C>, u8>>);

impl<W, C, S> TrBuffTryFlush<u8> for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    /// 同步冲一轮「环 → 设备」（try-once）。
    ///
    /// 契约与 [`Self::flush_async`] 的**单轮**部分一致：
    ///
    /// - **按需驱动**：推一轮搬运；环里已提交的字节全部交出去了就返回 `Ok(())`，
    ///   设备此刻收不下（环仍非空）则返回 `ProducerError::Stuffed`，设备报错则返回
    ///   `Closing`（详情经 [`Self::take_error`] 取回）；
    /// - **自驱动**：设备在后台泵手里，本函数**不推进也不等待**——环已空即
    ///   `Ok(())`，否则 `Stuffed`。要等它排空请用 [`Self::flush_async`]。
    ///
    /// 它不阻塞、不空转，因此适合放在「每次循环末尾顺手冲一下」的位置。
    fn try_flush(&mut self) -> Result<(), Self::Err> {
        if matches!(&self.drive_, Drive_::Manual { .. }) {
            let _ = poll_once_(self.pump_(NonCancellableToken::new()));
        }
        if self.err_.is_some() {
            return Result::Err(ProducerError::Closing);
        }
        let pending = self.ring_.borrow().data_size();
        if pending == 0usize {
            Result::Ok(())
        } else {
            Result::Err(ProducerError::Stuffed(pending))
        }
    }

    /// 封口：此后本端不再产生新数据，并**唤醒 park 在环读端上的排空方**。
    ///
    /// - 两种驱动形态都只做「置生产端关闭位 + 唤醒排空方」（`RingWriter::close` 的语义），
    ///   因此**幂等**且不阻塞；
    /// - 对自驱动形态，「排空 + `shutdown` 设备 + 等泵退出」由 [`Self::close_async`] 完成；
    /// - 对按需驱动形态，被唤醒的排空方是**调用方自己的搬运循环**（例如
    ///   `smux_v1` 测试里的 `pump_output_`）；设备 `shutdown` 同样由
    ///   [`Self::close_async`] 负责。
    ///
    /// 语义上等价于（并明确优于）drop：`Drop` 只能靠「丢弃」隐式表达这件事，调用方
    /// 拿不到「封口已完成」这个事实。
    fn close(&mut self) -> Result<(), Self::Err> {
        self.tx_.close();
        if self.err_.is_some() {
            return Result::Err(ProducerError::Closing);
        }
        Result::Ok(())
    }
}

impl<W, C, S> TrBuffFlush<u8> for BuffWrite<W, C, S>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
{
    type FlushAsync<'f>
        = BuffWriteFlushOpAsync<'f, 'f, W, C, S>
    where
        Self: 'f;

    /// 等「环 → 设备」的搬运把**已提交的字节全部交出去**（异步，可取消）。
    ///
    /// 两种形态分别等价于各自的 [`Self::flush_async`]：按需形态自己反复推，自驱动形态
    /// 等后台泵把环取空。返回 `Ok(())` 意味着调用 `flush_async` 那一刻的 `data_size`
    /// 已经归零（此后新提交的字节不在本次保证范围内）。
    #[inline]
    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        BuffWrite::flush_async(self)
    }

    type CloseAsync<'f>
        = BuffWriteCloseOpAsync<'f, 'f, W, C, S>
    where
        Self: 'f;

    /// 排空剩余数据、`shutdown` 设备并等自驱动泵退出（异步，可取消）。
    ///
    /// 调用后 [`TrBuffTryWrite::try_write`] 一律返回 `ProducerError::Closing`。
    #[inline]
    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        BuffWrite::close_async(self)
    }
}


/// `write_async` 的循环。
///
/// * **按需驱动**：冲一轮 → 尝试借段 → 环满则 park 等读端消费；
/// * **自驱动**：直接借段 / park（搬运在后台泵里）。
#[abs_buff::gen_may_cancel_future(BuffWriteOp, pub, new(pub(crate)))]
#[allow(clippy::needless_lifetimes)]
async fn buff_write_async_<'f, W, C, S, K>(
    me: &'f mut BuffWrite<W, C, S>,
    demand: &'f Demand<usize>,
    cancel: K,
) -> SomeOf<RingSegmMut<'f, RingBufOf<C>, u8>, ProducerError<usize>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
    K: TrCancellationToken,
{
    if matches!(&me.drive_, Drive_::Local { .. }) {
        return me
            .tx_
            .write_async(demand)
            .may_cancel_with(cancel.child_token())
            .await;
    }
    loop {
        if cancel.is_cancelled() {
            return SomeOf::new_right(ProducerError::Cancelled);
        }
        // 借段前先冲一轮：调用方持续借段时，设备才不会缺数据。
        me.pump_(cancel.child_token()).await;
        if cancel.is_cancelled() {
            return SomeOf::new_right(ProducerError::Cancelled);
        }
        if me.err_.is_some() {
            return SomeOf::new_right(ProducerError::Closing);
        }
        let some = me.tx_.try_write(demand);
        match some.as_ref().pick_right() {
            // 环满：等读端消费后唤醒。
            Option::Some(ProducerError::Stuffed(_)) => {}
            _ => return some,
        }
        drop(some);
        let ring_some = me
            .tx_
            .write_async(demand)
            .may_cancel_with(cancel.child_token())
            .await;
        match ring_some.as_ref().pick_right() {
            Option::Some(ProducerError::Stuffed(_)) => continue,
            Option::Some(ProducerError::Cancelled) => {
                return SomeOf::new_right(ProducerError::Cancelled);
            }
            _ => {}
        }
        return ring_some;
    }
}

/// `flush_async` 的循环：直到环被取空。
///
/// * **按需驱动**：反复 `pump_`（每轮把一个读段交给设备）；
/// * **自驱动**：借段的下限取**满容量**，只有环已空才借得到。
#[abs_buff::gen_may_cancel_future(BuffWriteFlushOp, pub, new(pub(crate)))]
#[allow(clippy::needless_lifetimes)]
async fn buff_write_flush_async_<'f, W, C, S, K>(
    buf_write: &'f mut BuffWrite<W, C, S>,
    cancel: K,
) -> Result<(), ProducerError<usize>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
    K: TrCancellationToken,
{
    if matches!(&buf_write.drive_, Drive_::Local { .. }) {
        return wait_drained_(buf_write, cancel).await;
    }
    loop {
        if cancel.is_cancelled() {
            return Result::Err(ProducerError::Cancelled);
        }
        // 反复推：`pump_` 每轮把一个读段交给设备（段按已写出量提交）。
        // 同时记下「本轮是否真的送出了字节」，供下面的零进展兜底判断使用。
        let mut progressed = false;
        while buf_write.pump_(cancel.child_token()).await {
            progressed = true;
        }
        if buf_write.err_.is_some() {
            return Result::Err(ProducerError::Closing);
        }
        if buf_write.ring_.borrow().data_size() == 0 {
            return Result::Ok(());
        }
        // 环里还有数据，但这一整轮一个字节都没送出去、设备也没报错：再循环只会
        // 空转（100% CPU）。记一条零进展错误后终止，把控制权还给调用方。
        if !progressed {
            buf_write.note_zero_progress_();
            return Result::Err(ProducerError::Closing);
        }
    }
}

/// 自驱动形态的「等环被取空」：借段下限取满容量，只有 `data_size == 0` 时才借得到。
///
/// 等待本身复用环的生产端等待槽（由后台泵的 `advance_read` 唤醒），不需要自造原语。
async fn wait_drained_<W, C, S, K>(
    buf_write: &mut BuffWrite<W, C, S>,
    cancel: K,
) -> Result<(), ProducerError<usize>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
    K: TrCancellationToken,
{
    let cap = buf_write.ring_.borrow().capacity();
    let demand = Demand::at_least(cap);
    loop {
        if cancel.is_cancelled() {
            return Result::Err(ProducerError::Cancelled);
        }
        // 先试一次同步借段：环已空就直接成功。
        match buf_write.tx_.try_write(&demand).into_inner() {
            SomeLR::Left(segm) => {
                // 提交 0 字节：只是把「借到的那一刻」当作冲刷完成。
                drop(segm);
                return Result::Ok(());
            }
            SomeLR::Right(ProducerError::Stuffed(_)) => {}
            SomeLR::Right(err) => return Result::Err(err),
            SomeLR::Both(_, err) => return Result::Err(err),
        }
        let some = buf_write
            .tx_
            .write_async(&demand)
            .may_cancel_with(cancel.child_token())
            .await;
        match some.into_inner() {
            SomeLR::Left(segm) => {
                drop(segm);
                return Result::Ok(());
            }
            SomeLR::Right(ProducerError::Stuffed(_)) => continue,
            SomeLR::Right(err) => return Result::Err(err),
            SomeLR::Both(_, err) => return Result::Err(err),
        }
    }
}

/// `close_async`：冲净环内数据后 `shutdown` 设备。
///
/// * **按需驱动**：自己把环推空，再 `shutdown`；
/// * **自驱动**：关生产端 → 等后台泵把剩余数据交给设备、`shutdown` 之后退出。
#[abs_buff::gen_may_cancel_future(BuffWriteCloseOp, pub, new(pub(crate)))]
#[allow(clippy::needless_lifetimes)]
async fn buff_write_close_async_<'f, W, C, S, K>(
    buf_write: &'f mut BuffWrite<W, C, S>,
    _cancel: K,
) -> Result<(), ProducerError<usize>>
where
    W: AsyncWrite + Unpin,
    C: TrAllocConfig,
    S: Borrow<Ring<RingBufOf<C>, u8>>,
    K: TrCancellationToken,
{
    if matches!(&buf_write.drive_, Drive_::Local { .. }) {
        // ① 关生产端：泵据此把环里剩余数据交给设备、`shutdown` 之后自行退出。
        buf_write.tx_.close();
        // ② 取出泵句柄（`JoinHandle` 只能取一次），等它退出并接回设备错误。
        let pump = match &mut buf_write.drive_ {
            Drive_::Local { pump_ } => pump_.take(),
            Drive_::Manual { .. } => Option::None,
        };
        if let Option::Some(pump) = pump {
            match pump.await {
                Result::Ok(Option::Some(err)) => {
                    buf_write.err_ = Option::Some(err);
                }
                Result::Ok(Option::None) => {}
                Result::Err(join_err) => {
                    buf_write.err_ = Option::Some((
                        io::Error::other(format!("后台写泵未能正常收尾：{join_err}")),
                        WriteErrTag::Unknown,
                    ));
                }
            }
        }
        return if buf_write.err_.is_some() {
            Result::Err(ProducerError::Closing)
        } else {
            Result::Ok(())
        };
    }
    // 环里可能还有数据，且设备可能背压：必须循环到环取空再 shutdown。
    loop {
        let mut progressed = false;
        while buf_write.pump_(NonCancellableToken::new()).await {
            progressed = true;
        }
        if buf_write.err_.is_some() {
            break;
        }
        if buf_write.ring_.borrow().data_size() == 0 {
            break;
        }
        // 同 `flush_async`：零字节交付且无错误不会再自愈，记错误后终止。
        if !progressed {
            buf_write.note_zero_progress_();
            break;
        }
    }
    if buf_write.err_.is_none() {
        let Drive_::Manual { dev_, .. } = &mut buf_write.drive_ else {
            unreachable!("非自驱动形态的分支已在函数开头返回");
        };
        if let Result::Err(err) = dev_.shutdown().await {
            buf_write.err_ = Option::Some((err, WriteErrTag::Propagated));
        }
    }
    if buf_write.err_.is_some() {
        return Result::Err(ProducerError::Closing);
    }
    Result::Ok(())
}
