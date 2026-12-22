//! Hibernator 写端/读端接口与黑洞实现。
//!
//! Hibernator 被抽象成**按上游 PEBB 页寻址的冷页存储**：
//!
//! * PEBB 通过 [`TrHibernatorWrite`] 的唯一写端把写满的页按原页号、原内容写入
//!   hibernator；
//! * reader 通过 [`TrHibernatorRead`] 请求某一页从页内偏移开始的数据；
//! * 页号与页内偏移都以 PEBB 的上游页坐标为基准；hibernator 的磁盘页大小和
//!   内部布局可以不同，由实现负责映射；
//! * PEBB 向 hibernator 传入 [`PageLayout`]，显式告知上游页的数据字节数与
//!   对齐要求；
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
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use alloc::sync::Arc;

use abs_buff::{
    Demand,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::TrMayCancel;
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
/// `align` 是元素类型 `T` 的对齐要求。hibernator 只负责按字节保存和返回这段
/// 数据；`T` 的解释与生命周期由 `Pebb<T>` 负责。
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
    pub fn for_pebb<T: PebbItem>(page_size: PageSize) -> Result<Self, PebbConfigError> {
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

/// Hibernator 的总入口：持有共享状态并在拆分时创建写端和读端。
///
/// PEBB 构造时会把 hibernator 拆成唯一写端和至少一个读端，并传入上游页规格
/// [`PageLayout`]。实现者应把共享状态放入写端/读端句柄（例如内部使用 `Arc`），
/// 因为总入口本身在拆分后会被消费掉。
///
/// # Examples
///
/// ```
/// use pebb_mq::{Blackhole, PageLayout, TrHibernator};
///
/// let (writer, reader) =
///     TrHibernator::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = (writer, reader);
/// ```
pub trait TrHibernator: Sized {
    /// hibernator 自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取操作返回的页数据；以字节切片暴露，由 PEBB 按元素布局解释。
    type Page: AsRef<[u8]>;

    /// 写端类型。PEBB 只持有并访问一个写端句柄。
    type Writer: TrHibernatorWrite<Error = Self::Error>;

    /// 读端类型。PEBB 内部共享一个读端句柄，供所有 reader 调用。
    type Reader: TrHibernatorRead<Error = Self::Error, Page = Self::Page>;

    /// 把 hibernator 拆成写端和读端，并告知上游 PEBB 页规格。
    ///
    /// 页规格描述的是**上游 PEBB 页的数据布局**，不是 hibernator 的磁盘页。实现者可以
    /// 在内部按自己的页大小重新组织，但对外必须接受 PEBB 的页号和页内偏移，
    /// 返回同一上游页坐标下的数据。返回的 [`TrHibernator::Page`] 字节起点必须
    /// 满足 `layout.align()` 对齐要求。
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
///     TrHibernator::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = block_on(TrHibernatorWrite::write_page_async(
///     &mut writer, 0, &[1u8],
/// ));
/// ```
pub trait TrHibernatorWrite {
    /// hibernator 写端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 写入一页的 future。
    type WritePageAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f;

    /// 写入一个完整的上游 PEBB 页。
    ///
    /// `data` 长度是 PEBB 单页的数据字节数（由 [`PageLayout::bytes`] 给出），
    /// 页号按上游 PEBB 页号传入。
    ///
    /// 取消安全契约：future 在就绪前被丢弃时，不得向读者暴露半页数据；调用方
    /// 会用同一页号重试整页写入。
    fn write_page_async<'f>(&'f mut self, page: PageNo, data: &'f [u8]) -> Self::WritePageAsync<'f>
    where
        Self: 'f;

    /// 同步刷新写端。
    fn try_flush(&mut self) -> Result<(), Self::Error>;

    /// 刷新写端的 future。
    type FlushAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f;

    /// 刷新写端（跨进程实现可能失败）。
    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f;

    /// 同步关闭写端。
    fn close(&mut self) -> Result<(), Self::Error>;

    /// 关闭写端的 future。
    type CloseAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f;

    /// 关闭写端（封生产端）。
    fn close_async<'f>(&'f mut self) -> Self::CloseAsync<'f>
    where
        Self: 'f;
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
///     TrHibernator::split(Blackhole::new(), PageLayout::new(1, 1));
/// let _ = block_on(TrHibernatorWrite::write_page_async(
///     &mut writer, 0, &[1u8],
/// ));
/// let out = block_on(TrHibernatorRead::read_page_async(
///     &reader, 0, 0, &Demand::no_more_than(1),
/// ));
/// match out.pick_right() {
///     Some(PebbConsumerError::Lost { next_page }) => assert_eq!(next_page, 1),
///     _ => panic!("expected Lost"),
/// }
/// ```
///
/// # Safety
///
/// 实现者必须保证：该读端已通过 [`TrHibernator::split`] 获得上游
/// [`PageLayout`]，并且 `read_page_async` 成功返回的 [`Page`](Self::Page)
/// 字节切片起点满足该布局的 `align`，且在请求范围内提供足够的连续字节。
/// PEBB 会在该字节切片上直接构造 `&[T]`，违反对齐或长度约束会产生未定义行为。
pub unsafe trait TrHibernatorRead {
    /// hibernator 读端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取时返回的页数据；以字节切片暴露，由 PEBB 按元素布局解释。
    type Page: AsRef<[u8]>;

    /// 从冷存储读取一页的 future。
    type ReadPageAsync<'f>: TrMayCancel<'f, MayCancelOutput = SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f;

    /// 请求 `page` 页从字节偏移 `offset` 开始的连续数据。
    ///
    /// `demand` 的上下界同样以**字节**为单位。返回 `SomeOf::Left(page)` 时，
    /// `page` 应从字节 `offset` 起提供连续字节（实现可以多返回，PEBB 会按
    /// 元素容量与 demand 截断）。返回页的字节起点必须满足 `PageLayout::align`。
    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        offset: usize,
        demand: &'f Demand<usize>,
    ) -> Self::ReadPageAsync<'f>
    where
        Self: 'f;

    /// 告知 hibernator：页号 `< floor` 的页不再被任何上层 reader 需要。
    ///
    /// 这是提示而不是强制回收命令；实现可以据此释放内存，也可以忽略。
    fn set_retain_floor(&self, floor: PageNo);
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
///     TrHibernator::split(Blackhole::new(), PageLayout::new(1, 1));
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

impl TrHibernator for Blackhole {
    type Error = Infallible;
    type Page = [u8; 0];
    type Writer = Blackhole;
    type Reader = Blackhole;

    fn split(self, _layout: PageLayout) -> (Self::Writer, Self::Reader) {
        (self.clone(), self)
    }
}

impl TrHibernatorWrite for Blackhole {
    type Error = Infallible;

    type WritePageAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f;

    fn write_page_async<'f>(&'f mut self, page: PageNo, _data: &'f [u8]) -> Self::WritePageAsync<'f>
    where
        Self: 'f,
    {
        self.state_
            .end_
            .fetch_max(page.saturating_add(1), Ordering::AcqRel);
        future::ready(Result::Ok(()))
    }

    fn try_flush(&mut self) -> Result<(), Self::Error> {
        Result::Ok(())
    }

    type FlushAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f;

    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f,
    {
        future::ready(Result::Ok(()))
    }

    fn close(&mut self) -> Result<(), Self::Error> {
        self.state_.closed_.store(true, Ordering::Release);
        Result::Ok(())
    }

    type CloseAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f;

    fn close_async<'f>(&'f mut self) -> Self::CloseAsync<'f>
    where
        Self: 'f,
    {
        self.state_.closed_.store(true, Ordering::Release);
        future::ready(Result::Ok(()))
    }
}

// SAFETY: Blackhole 的读取永远返回错误（不返回 Page），不存在返回页对齐问题。
unsafe impl TrHibernatorRead for Blackhole {
    type Error = Infallible;
    type Page = [u8; 0];

    type ReadPageAsync<'f>
        = future::Ready<SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f;

    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        _offset: usize,
        _demand: &'f Demand<usize>,
    ) -> Self::ReadPageAsync<'f>
    where
        Self: 'f,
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
