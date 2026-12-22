//! Hibernator 写端/读端接口、内存 codec 与黑洞实现。
//!
//! Hibernator 被抽象成**按上游 PEBB 页寻址的冷页存储**：
//!
//! * PEBB 通过 [`TrHibernatorWrite`] 的唯一写端把写满的页按原页号、原元素内容写入
//!   hibernator；
//! * reader 通过 [`TrHibernatorRead`] 请求某一页从页内元素偏移开始的数据；
//! * 页号与页内偏移都以 PEBB 的上游页坐标为基准；hibernator 的磁盘页大小和
//!   内部布局可以不同，由实现负责映射；
//! * PEBB 向 hibernator 传入 [`PageLayout`]，显式告知上游页的数据字节数与
//!   对齐要求；
//! * hibernator 可以把 `T` 与字节之间的转换交给关联的 encoder/decoder；
//! * PEBB 用 [`TrHibernatorRead::set_retain_floor`] 把“所有 reader 中最旧的
//!   位置”作为保留提示送给 hibernator。
//!
//! 写端与读端分开的原因：
//!
//! * 写端只应由生产者访问，方法接收 `&mut self`，便于实现者依赖单生产者；
//! * 读端可能被多个 reader 共享，方法接收 `&self`；
//! * 写端和读端可以由同一类型的不同句柄实现，也可以是完全不同的类型。

use core::{
    convert::Infallible,
    fmt, future,
    marker::PhantomData,
    mem::MaybeUninit,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use alloc::sync::Arc;

use abs_buff::{
    Demand, IncompleteError, TrBuffRead, TrBuffTryRead, TrBuffTryWrite, TrBuffWrite,
    gen_may_cancel_future,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;

use super::{
    config_::{PageSize, PebbConfigError, validate_page_size_},
    error_::PebbConsumerError,
    item_::PebbItem,
    page_::PageNo,
    state_::page_capacity_,
};

/// 上游 PEBB 页的数据布局：一页的数据字节数与元素对齐要求。
///
/// `bytes` 是一个上游 PEBB 页中元素数据的字节数（不包含 PEBB 自己的页头），
/// `align` 是元素类型 `T` 的对齐要求。hibernator 只负责按自己编码后的格式保存
/// 和返回数据；`T` 的生命周期由 hibernator 的解码器与 PEBB 共同保证。
///
/// 一个 hibernator 只服务一个 PEBB，因此 `Hibernator` 在构造时就需要布局；
/// `PageLayout::for_pebb::<T>` 可由 PEBB 页大小计算出正确的布局。
///
/// # Examples
///
/// ```
/// use pebb_mq::{PageLayout, PageSize};
///
/// let layout = PageLayout::for_pebb::<u32>(PageSize::Z4KB).unwrap();
/// assert_eq!(layout.align(), core::mem::align_of::<u32>());
/// assert!(layout.bytes() > 0);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageLayout {
    bytes_: usize,
    align_: usize,
}

impl PageLayout {
    /// 以数据字节数与对齐要求构造上游页布局。
    ///
    /// 调用方需要保证 `bytes > 0`、`align` 是非零的 2 的幂，并与实际要写入的
    /// 元素类型一致；由 PEBB 配置推导时请优先使用
    /// [`for_pebb`](Self::for_pebb)。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageLayout;
    ///
    /// let layout = PageLayout::new(2048, 1);
    /// assert_eq!(layout.bytes(), 2048);
    /// assert_eq!(layout.align(), 1);
    /// ```
    pub const fn new(bytes: usize, align: usize) -> Self {
        PageLayout {
            bytes_: bytes,
            align_: align,
        }
    }

    /// 返回一个上游 PEBB 页的数据字节数。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageLayout;
    ///
    /// assert_eq!(PageLayout::new(8, 1).bytes(), 8);
    /// ```
    pub const fn bytes(self) -> usize {
        self.bytes_
    }

    /// 返回元素类型 `T` 的对齐要求。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageLayout;
    ///
    /// assert_eq!(PageLayout::new(8, 4).align(), 4);
    /// ```
    pub const fn align(self) -> usize {
        self.align_
    }

    /// 计算元素类型 `T` 在给定 PEBB 页大小下的上游页布局。
    ///
    /// 返回的 `bytes` 是单页可容纳的元素数乘以 `size_of::<T>()`，`align` 是
    /// `align_of::<T>()`。页大小、元素大小与对齐的合法性由本方法校验。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::{PageLayout, PageSize};
    ///
    /// let layout = PageLayout::for_pebb::<u64>(PageSize::Z1KB).unwrap();
    /// assert_eq!(layout.align(), core::mem::align_of::<u64>());
    /// assert_eq!(layout.bytes() % core::mem::size_of::<u64>(), 0);
    /// ```
    pub fn for_pebb<T>(page_size: PageSize) -> Result<Self, PebbConfigError> {
        validate_page_size_(page_size)?;
        let capacity = page_capacity_::<T>(page_size.bytes())?;
        Self::from_capacity_::<T>(capacity).ok_or(PebbConfigError::CapacityOverflow)
    }

    /// 由单页元素容量与 `T` 的大小计算布局；供 PEBB 构造路径复用。
    pub(crate) fn from_capacity_<T>(capacity: usize) -> Option<Self> {
        let bytes = capacity.checked_mul(core::mem::size_of::<T>())?;
        Option::Some(PageLayout {
            bytes_: bytes,
            align_: core::mem::align_of::<T>(),
        })
    }
}

impl fmt::Display for PageLayout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PageLayout(bytes={}, align={})",
            self.bytes_, self.align_
        )
    }
}

/// 把 `&[T]` 编码后写进字节设备的 encoder。
///
/// 实现者需要满足以下页面语义：
///
/// * 每次 [`encode`](Self::encode) 接收的是一段**完整元素**；
/// * 当 [`fixed_stride`](Self::fixed_stride) 返回 `Some(stride)` 时，编码 `n`
///   个元素必须恰好写出 `n * stride` 字节，且每个元素在输出中占用固定步长；
/// * 当返回 `None` 时，编码器可以变长；上位 hibernator 会按元素边界切分切片，
///   并通过 decoder 的 `skip` 参数支持从切片中部开始读取；
/// * 编码状态不得依赖上一次调用留下的未消费字节；同一个 encoder 可以按页、
///   按元素或按连续元素段重复调用。
///
/// 错误类型 `E` 由调用方选定。实现通常只需要把自身错误、设备错误以及
/// [`IncompleteError`] 转成 `E`。
///
/// 异步实现可以用 `abs_buff::gen_may_cancel_future` 生成具名的 `Async` 类型，
/// 并在内部每个设备 `await` 上调用 `.may_cancel_with(cancel.child_token())`；
/// 无需异步设备的实现可以直接返回 `core::future::ready(...)`。
pub trait TrHibernatorEncoder<T> {
    /// 编码器自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 返回每个 `T` 编码后的固定字节数；`None` 表示变长编码。
    ///
    /// 默认返回 `None`。默认的内存 codec 返回 `Some(size_of::<T>())`。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::{MemoryEncoder, TrHibernatorEncoder};
    ///
    /// let encoder = MemoryEncoder::<u32>::new();
    /// assert_eq!(
    ///     TrHibernatorEncoder::<u32>::fixed_stride(&encoder),
    ///     Some(core::mem::size_of::<u32>()),
    /// );
    /// ```
    fn fixed_stride(&self) -> Option<usize> {
        Option::None
    }

    /// 把 `data` 中的完整元素编码后写入 `writer`。
    ///
    /// 返回的 future 实现 [`TrMayCancel`]：直接 `.await` 表示不附加取消令牌，
    /// `.may_cancel_with(token).await` 表示选择取消路径。实现内部应把令牌继续
    /// 传给异步设备操作。实现不得在把半个元素提交给上层可见位置后才返回成功。
    fn encode<'a, W, E>(
        &'a mut self,
        data: &'a [T],
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        T: 'a;
}

/// 从字节设备恢复 `T` 并写进 `TrBuffWrite<T>` 的 decoder。
///
/// decoder 从输入字节流开头解析完整的元素，先跳过 `skip` 个元素，再只把后续
/// `count` 个元素写进 `writer`。`skip` 用于变长格式按元素下标定位：切片从页内
/// 较前的位置开始编码，但读取请求可能落在切片中部。
///
/// 输出 `writer` 通常由 hibernator 提供：它把 `T` 直接写入读缓存内存页。实现
/// 只需通过 [`TrBuffWrite`] 的段接口写入，不应分配额外的 `T` 容器。
///
/// 错误类型 `E` 由调用方选定；实现通常需要把自身错误、输入/输出设备错误以及
/// [`IncompleteError`] 转成 `E`。
///
/// 异步实现可以用 `abs_buff::gen_may_cancel_future` 生成具名的 `Async` 类型，
/// 并在内部每个设备 `await` 上调用 `.may_cancel_with(cancel.child_token())`；
/// 无需异步设备的实现可以直接返回 `core::future::ready(...)`。
pub trait TrHibernatorDecoder<T> {
    /// 解码器自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 从 `reader` 跳过 `skip` 个元素，再把随后 `count` 个元素写入 `writer`。
    ///
    /// `reader` 从一段编码字节的开头开始；实现必须按元素边界解析 `skip` 个元素
    /// 并丢弃，然后只输出接下来的 `count` 个元素。`count == 0` 时实现应当只跳过
    /// `skip` 个元素（或立即成功）。
    ///
    /// 返回的 future 实现 [`TrMayCancel`]：直接 `.await` 表示不附加取消令牌，
    /// `.may_cancel_with(token).await` 表示选择取消路径。实现内部应把令牌继续
    /// 传给异步设备操作。
    fn decode<'a, R, W, E>(
        &'a mut self,
        reader: &'a mut R,
        skip: usize,
        count: usize,
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        R: TrBuffRead<u8> + 'a,
        W: TrBuffWrite<T> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<T>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<T>>::Err>>
            + 'a,
        T: 'a;
}

/// Hibernator 的总入口：持有共享状态并在拆分时创建写端和读端。
///
/// PEBB 构造时会把 hibernator 拆成唯一写端和至少一个读端，并传入上游页规格
/// [`PageLayout`]。实现者应把共享状态放入写端/读端句柄（例如内部使用 `Arc`），
/// 因为总入口本身在拆分后会被消费掉。
///
/// `Encoder`/`Decoder` 是关联类型而不是 trait 泛型参数：PEBB 只需要知道
/// `H: TrHibernator<T>`，不需要在 `Pebb<T, H, A>` 上再增加两个 codec 泛型参数。
///
/// # Examples
///
/// ```
/// use pebb_mq::{Blackhole, PageLayout, TrHibernator};
///
/// let (writer, reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = (writer, reader);
/// ```
pub trait TrHibernator<T>: Sized
where
    T: Clone,
{
    /// hibernator 自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取操作返回的页数据；以元素切片暴露。
    type Page: AsRef<[T]>;

    /// 把 `&[T]` 编码成字节的 codec 类型。
    type Encoder: TrHibernatorEncoder<T>;

    /// 从字节恢复 `T` 的 codec 类型。
    type Decoder: TrHibernatorDecoder<T>;

    /// 写端类型。PEBB 只持有并访问一个写端句柄。
    type Writer: TrHibernatorWrite<T, Error = Self::Error>;

    /// 读端类型。PEBB 内部共享一个读端句柄，供所有 reader 调用。
    type Reader: TrHibernatorRead<T, Error = Self::Error, Page = Self::Page>;

    /// 把 hibernator 拆成写端和读端，并告知上游 PEBB 页规格。
    ///
    /// 页规格描述的是**上游 PEBB 页的数据布局**，不是 hibernator 的磁盘页。实现者可以
    /// 在内部按自己的页大小重新组织，但对外必须接受 PEBB 的页号和页内元素偏移，
    /// 返回同一上游页坐标下的元素。
    fn split(self, layout: PageLayout) -> (Self::Writer, Self::Reader);
}

/// Hibernator 写端接口。
///
/// 写端由 PEBB 唯一持有；所有修改性方法接收 `&mut self`。这样实现者不需要
/// 在接口内部处理多个生产者并发的写入。
///
/// # Examples
///
/// ```
/// use core::future::{Future, IntoFuture};
/// use core::pin::pin;
/// use core::task::{Context, Poll, Waker};
///
/// use pebb_mq::{Blackhole, PageLayout, TrHibernator, TrHibernatorWrite};
///
/// fn block_on<F: IntoFuture>(fut: F) -> F::Output {
///     let mut cx = Context::from_waker(Waker::noop());
///     let mut fut = pin!(fut.into_future());
///     loop {
///         match fut.as_mut().poll(&mut cx) {
///             Poll::Ready(v) => return v,
///             Poll::Pending => core::hint::spin_loop(),
///         }
///     }
/// }
///
/// let (mut writer, _reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = block_on(TrHibernatorWrite::write_page_async(
///     &mut writer, 0, &[1u8],
/// ));
/// ```
pub trait TrHibernatorWrite<T>: Sized
where
    T: Clone,
{
    /// hibernator 写端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 写入一个完整的上游 PEBB 页。
    ///
    /// `data` 的长度是 PEBB 单页的元素容量（由 [`PageLayout`] 与 `T` 的大小推得），
    /// 页号按上游 PEBB 页号传入。返回的 future 实现 [`TrMayCancel`]：直接
    /// `.await` 表示不附加取消令牌，`.may_cancel_with(token).await` 表示选择
    /// 取消路径。
    ///
    /// 取消安全契约：future 在就绪前被丢弃时，不得向读者暴露半页数据；调用方
    /// 会用同一页号重试整页写入。
    fn write_page_async<'f>(
        &'f mut self,
        page: PageNo,
        data: &'f [T],
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f;

    /// 同步刷新写端。
    fn try_flush(&mut self) -> Result<(), Self::Error>;

    /// 刷新写端（跨进程实现可能失败）。
    ///
    /// 返回的 future 实现 [`TrMayCancel`]；取消令牌是可选的。
    fn flush_async<'f>(
        &'f mut self,
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f;

    /// 同步关闭写端。
    fn close(&mut self) -> Result<(), Self::Error>;

    /// 关闭写端（封生产端）。
    ///
    /// 返回的 future 实现 [`TrMayCancel`]；取消令牌是可选的。
    fn close_async<'f>(
        &'f mut self,
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f;
}

/// Hibernator 读端接口。
///
/// 读端可被多个 reader 共享，所有方法接收 `&self`。这里的“读取”指按上游
/// PEBB 页坐标从冷存储取回数据，不涉及 PEBB 内的热页路径。
///
/// # Examples
///
/// ```
/// use core::future::{Future, IntoFuture};
/// use core::pin::pin;
/// use core::task::{Context, Poll, Waker};
///
/// use abs_buff::Demand;
/// use pebb_mq::{
///     Blackhole, PageLayout, PebbConsumerError, TrHibernator,
///     TrHibernatorRead, TrHibernatorWrite,
/// };
///
/// fn block_on<F: IntoFuture>(fut: F) -> F::Output {
///     let mut cx = Context::from_waker(Waker::noop());
///     let mut fut = pin!(fut.into_future());
///     loop {
///         match fut.as_mut().poll(&mut cx) {
///             Poll::Ready(v) => return v,
///             Poll::Pending => core::hint::spin_loop(),
///         }
///     }
/// }
///
/// let (mut writer, reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = block_on(TrHibernatorWrite::write_page_async(
///     &mut writer, 0, &[1u8],
/// ));
/// let out = block_on(TrHibernatorRead::<u8>::read_page_async(
///     &reader, 0, 0, &Demand::no_more_than(1),
/// ));
/// match out.pick_right() {
///     Some(PebbConsumerError::Lost { next_page }) => assert_eq!(next_page, 1),
///     _ => panic!("expected Lost"),
/// }
/// ```
pub trait TrHibernatorRead<T>: Sized
where
    T: Clone,
{
    /// hibernator 读端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取时返回的页数据；以元素切片暴露。
    type Page: AsRef<[T]>;

    /// 请求 `page` 页从元素偏移 `offset` 开始的连续数据。
    ///
    /// `demand` 的上下界同样以**元素**为单位。返回 `SomeOf::Left(page)` 时，
    /// `page` 应从元素 `offset` 起提供连续元素（实现可以多返回，PEBB 会按
    /// 元素容量与 demand 截断）。返回页中的每个元素都必须是已经由 decoder
    /// 成功构造的合法 `T`。
    ///
    /// 返回的 future 实现 [`TrMayCancel`]：直接 `.await` 表示不附加取消令牌，
    /// `.may_cancel_with(token).await` 表示选择取消路径。
    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        offset: usize,
        demand: &'f Demand<usize>,
    ) -> impl TrMayCancel<'f, MayCancelOutput = SomeOf<Self::Page, PebbConsumerError<Self::Error>>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        Self::Page: 'f,
        T: 'f;

    /// 告知 hibernator：页号 `< floor` 的页不再被任何上层 reader 需要。
    ///
    /// 这是提示而不是强制回收命令。实现可以据此释放内存，也可以忽略。
    fn set_retain_floor(&self, floor: PageNo);
}

/// 默认内存 encoder：把 `T` 按原始内存字节写入 `TrBuffWrite<u8>`。
///
/// 只在 `T: PebbItem` 时实现 [`TrHibernatorEncoder`]；`PebbItem` 的“无 padding、
/// 任意位模式合法、无 Drop/指针”契约保证按字节复制与恢复是安全的。
///
/// # Examples
///
/// ```
/// use pebb_mq::MemoryEncoder;
///
/// let encoder = MemoryEncoder::<u32>::new();
/// let _ = encoder;
/// ```
pub struct MemoryEncoder<T> {
    _marker_: PhantomData<fn() -> T>,
}

impl<T> MemoryEncoder<T> {
    /// 创建适用元素类型 `T` 的内存 encoder。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::MemoryEncoder;
    ///
    /// let _ = MemoryEncoder::<u8>::new();
    /// ```
    pub const fn new() -> Self {
        MemoryEncoder {
            _marker_: PhantomData,
        }
    }
}

impl<T> Default for MemoryEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// 默认内存 decoder：把字节流按 `size_of::<T>()` 恢复成 `T`。
///
/// 只在 `T: PebbItem` 时实现 [`TrHibernatorDecoder`]。
///
/// # Examples
///
/// ```
/// use pebb_mq::MemoryDecoder;
///
/// let decoder = MemoryDecoder::<u32>::new();
/// let _ = decoder;
/// ```
pub struct MemoryDecoder<T> {
    _marker_: PhantomData<fn() -> T>,
}

impl<T> MemoryDecoder<T> {
    /// 创建适用元素类型 `T` 的内存 decoder。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::MemoryDecoder;
    ///
    /// let _ = MemoryDecoder::<u8>::new();
    /// ```
    pub const fn new() -> Self {
        MemoryDecoder {
            _marker_: PhantomData,
        }
    }
}

impl<T> Default for MemoryDecoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// `MemoryEncoder` 的异步编码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(MemoryEncode, pub(crate), new(pub(crate)))]
async fn memory_encode_impl_<'a, T, W, E, K>(
    _encoder: &'a mut MemoryEncoder<T>,
    data: &'a [T],
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    T: PebbItem + 'a,
    W: TrBuffWrite<u8> + 'a,
    E: From<Infallible>
        + From<<W as TrBuffTryWrite<u8>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    let byte_len = core::mem::size_of::<T>().saturating_mul(data.len());
    // SAFETY: `T: PebbItem` 保证 `T` 无 padding、按位可存储且没有指针/Drop；
    // 切片起点按 `T` 对齐，长度由元素数与 `size_of::<T>()` 精确计算。
    let bytes = unsafe { core::slice::from_raw_parts(data.as_ptr().cast::<u8>(), byte_len) };
    let _ = writer
        .write_all_async(bytes)
        .may_cancel_with(cancel.child_token())
        .await?;
    Result::Ok(())
}

impl<T> TrHibernatorEncoder<T> for MemoryEncoder<T>
where
    T: PebbItem,
{
    type Error = Infallible;

    fn fixed_stride(&self) -> Option<usize> {
        Option::Some(core::mem::size_of::<T>())
    }

    fn encode<'a, W, E>(
        &'a mut self,
        data: &'a [T],
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        T: 'a,
    {
        MemoryEncodeAsync::<'a, 'a, T, W, E>::new(self, data, writer)
    }
}

/// `MemoryDecoder` 的异步解码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(MemoryDecode, pub(crate), new(pub(crate)))]
async fn memory_decode_impl_<'a, T, R, W, E, K>(
    _decoder: &'a mut MemoryDecoder<T>,
    reader: &'a mut R,
    skip: usize,
    count: usize,
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    T: PebbItem + 'a,
    R: TrBuffRead<u8> + 'a,
    W: TrBuffWrite<T> + 'a,
    E: From<Infallible>
        + From<<R as TrBuffTryRead<u8>>::Err>
        + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
        + From<<W as TrBuffTryWrite<T>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<T>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    let size = core::mem::size_of::<T>();
    if size == 0 {
        // `T: PebbItem` 且为零大小类型时没有需要读取的字节；按零大小类型的
        // 唯一值构造并写入，跳过阶段也不需要消费输入。
        for _ in 0..count {
            // SAFETY: 零大小类型没有未初始化的位；`PebbItem` 允许任意位模式。
            let value = unsafe { MaybeUninit::<T>::zeroed().assume_init() };
            let _ = writer
                .write_all_async(core::slice::from_ref(&value))
                .may_cancel_with(cancel.child_token())
                .await?;
        }
        return Result::Ok(());
    }
    for _ in 0..skip {
        let mut slot = MaybeUninit::<T>::uninit();
        // SAFETY: `slot` 独占地借用为 `size` 个未初始化字节；读取只会写入这些
        // 字节，且不会同时存在别的别名。
        let buf = unsafe {
            core::slice::from_raw_parts_mut(slot.as_mut_ptr().cast::<MaybeUninit<u8>>(), size)
        };
        let _ = reader
            .read_all_async(buf)
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    for _ in 0..count {
        let mut slot = MaybeUninit::<T>::uninit();
        // SAFETY: 同跳过阶段；读完 `size` 个字节后，`PebbItem` 保证该位模式
        // 是合法的 `T`。
        let buf = unsafe {
            core::slice::from_raw_parts_mut(slot.as_mut_ptr().cast::<MaybeUninit<u8>>(), size)
        };
        let _ = reader
            .read_all_async(buf)
            .may_cancel_with(cancel.child_token())
            .await?;
        // SAFETY: 上一行已读满 `size_of::<T>()` 个字节，且 `T: PebbItem`。
        let value = unsafe { slot.assume_init() };
        let _ = writer
            .write_all_async(core::slice::from_ref(&value))
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl<T> TrHibernatorDecoder<T> for MemoryDecoder<T>
where
    T: PebbItem,
{
    type Error = Infallible;

    fn decode<'a, R, W, E>(
        &'a mut self,
        reader: &'a mut R,
        skip: usize,
        count: usize,
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        R: TrBuffRead<u8> + 'a,
        W: TrBuffWrite<T> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<T>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<T>>::Err>>
            + 'a,
        T: 'a,
    {
        MemoryDecodeAsync::<'a, 'a, T, R, W, E>::new(self, reader, skip, count, writer)
    }
}

#[derive(Debug, Default)]
struct BlackholeState_ {
    end_: AtomicU64,
    closed_: AtomicBool,
}

/// 黑洞 hibernator：接收淘汰页后直接丢弃。
///
/// 它记录已经接收到的页号，使冷页读取请求能明确报告“数据丢到哪一页”：
/// 请求页号小于已接收末尾时返回
/// [`PebbConsumerError::Lost`](crate::PebbConsumerError::Lost)，否则在
/// close 后返回 `Closing`，未 close 时返回 `Drained`（正常流程不应出现）。
/// 由于写端和读端是分离的句柄，本实现内部用共享引用计数状态保存页尾和关闭
/// 标志；`Blackhole::new` 本身使用 `alloc::sync::Arc`。
///
/// # Examples
///
/// ```
/// use pebb_mq::{Blackhole, PageLayout, TrHibernator};
///
/// let (writer, reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = (writer, reader);
/// ```
#[derive(Clone, Debug, Default)]
pub struct Blackhole {
    state_: Arc<BlackholeState_>,
}

impl Blackhole {
    /// 创建一个空的黑洞 hibernator。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::Blackhole;
    ///
    /// let bh = Blackhole::new();
    /// let _ = bh;
    /// ```
    pub fn new() -> Self {
        Blackhole {
            state_: Arc::new(BlackholeState_::default()),
        }
    }
}

impl fmt::Display for Blackhole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Blackhole(end={}, closed={})",
            self.state_.end_.load(Ordering::Acquire),
            self.state_.closed_.load(Ordering::Acquire)
        )
    }
}

impl<T: Clone> TrHibernator<T> for Blackhole {
    type Error = Infallible;
    type Page = [T; 0];
    type Encoder = Blackhole;
    type Decoder = Blackhole;
    type Writer = Blackhole;
    type Reader = Blackhole;

    fn split(self, _layout: PageLayout) -> (Self::Writer, Self::Reader) {
        (self.clone(), self)
    }
}

impl<T> TrHibernatorEncoder<T> for Blackhole {
    type Error = Infallible;

    fn encode<'a, W, E>(
        &'a mut self,
        _data: &'a [T],
        _writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        T: 'a,
    {
        future::ready(Result::Ok(()))
    }
}

impl<T> TrHibernatorDecoder<T> for Blackhole {
    type Error = Infallible;

    fn decode<'a, R, W, E>(
        &'a mut self,
        _reader: &'a mut R,
        _skip: usize,
        _count: usize,
        _writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        R: TrBuffRead<u8> + 'a,
        W: TrBuffWrite<T> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<T>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<T>>::Err>>
            + 'a,
        T: 'a,
    {
        future::ready(Result::Ok(()))
    }
}

impl<T: Clone> TrHibernatorWrite<T> for Blackhole {
    type Error = Infallible;

    fn write_page_async<'f>(
        &'f mut self,
        page: PageNo,
        _data: &'f [T],
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f,
    {
        self.state_
            .end_
            .fetch_max(page.saturating_add(1), Ordering::AcqRel);
        future::ready(Result::Ok(()))
    }

    fn try_flush(&mut self) -> Result<(), Self::Error> {
        Result::Ok(())
    }

    fn flush_async<'f>(
        &'f mut self,
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f,
    {
        future::ready(Result::Ok(()))
    }

    fn close(&mut self) -> Result<(), Self::Error> {
        self.state_.closed_.store(true, Ordering::Release);
        Result::Ok(())
    }

    fn close_async<'f>(
        &'f mut self,
    ) -> impl TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        T: 'f,
    {
        self.state_.closed_.store(true, Ordering::Release);
        future::ready(Result::Ok(()))
    }
}

impl<T: Clone> TrHibernatorRead<T> for Blackhole {
    type Error = Infallible;
    type Page = [T; 0];

    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        _offset: usize,
        _demand: &'f Demand<usize>,
    ) -> impl TrMayCancel<'f, MayCancelOutput = SomeOf<Self::Page, PebbConsumerError<Self::Error>>> + 'f
    where
        Self: 'f,
        Self::Error: 'f,
        Self::Page: 'f,
        T: 'f,
    {
        let end = self.state_.end_.load(Ordering::Acquire);
        let out = if page < end {
            SomeOf::new_right(PebbConsumerError::Lost { next_page: end })
        } else if self.state_.closed_.load(Ordering::Acquire) {
            SomeOf::new_right(PebbConsumerError::Closing)
        } else {
            SomeOf::new_right(PebbConsumerError::Drained)
        };
        future::ready(out)
    }

    fn set_retain_floor(&self, _floor: PageNo) {}
}
