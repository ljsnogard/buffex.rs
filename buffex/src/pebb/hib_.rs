//! Hibernator 写端/读端接口与黑洞实现。
//!
//! Hibernator 被抽象成**按上游 PEBB 页寻址的冷页存储**：
//!
//! * PEBB 通过 [`TrHibernatorWrite`] 的唯一写端把写满的页按原页号、原内容写入
//!   hibernator；
//! * reader 通过 [`TrHibernatorRead`] 请求某一页从页内偏移开始的数据；
//! * 页号与页内偏移都以 PEBB 的上游页坐标为基准；hibernator 的磁盘页大小和
//!   内部布局可以不同，由实现负责映射；
//! * PEBB 向 hibernator 传入 [`PageSpec`]，显式告知上游页可容纳的元素数；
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

use super::{error_::PebbConsumerError, page_::PageNo};

/// 上游 PEBB 页规格：一页能容纳的元素个数。
///
/// PEBB 在拆分 hibernator 时通过这个值把上游页坐标告诉实现者。Hibernator
/// 内部写入磁盘的页大小可以与此不同，但所有页号、页内偏移和返回数据都必须
/// 按这个上游页规格解释。
///
/// # Examples
///
/// ```
/// use buffex::pebb::PageSpec;
///
/// let spec = PageSpec::new(64);
/// assert_eq!(spec.items_per_page(), 64);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSpec {
    items_per_page_: usize,
}

impl PageSpec {
    /// 构造上游 PEBB 页规格。
    ///
    /// `items_per_page` 必须大于 0；PEBB 构造时传入的是已经校验过的单页容量。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSpec;
    ///
    /// assert_eq!(PageSpec::new(1).items_per_page(), 1);
    /// ```
    pub const fn new(items_per_page: usize) -> Self {
        PageSpec {
            items_per_page_: items_per_page,
        }
    }

    /// 返回单页最多容纳的元素数。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSpec;
    ///
    /// assert_eq!(PageSpec::new(8).items_per_page(), 8);
    /// ```
    pub const fn items_per_page(self) -> usize {
        self.items_per_page_
    }
}

impl fmt::Display for PageSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PageSpec(items_per_page={})", self.items_per_page_)
    }
}

/// Hibernator 的总入口：持有共享状态并在拆分时创建写端和读端。
///
/// PEBB 构造时会把 hibernator 拆成唯一写端和至少一个读端，并传入上游页规格
/// [`PageSpec`]。实现者应把共享状态放入写端/读端句柄（例如内部使用 `Arc`），
/// 因为总入口本身在拆分后会被消费掉。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{Blackhole, PageSpec, TrHibernator};
///
/// let (writer, reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageSpec::new(1));
/// let _ = (writer, reader);
/// ```
pub trait TrHibernator<T: Clone>: Sized {
    /// hibernator 自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取操作返回的页数据；必须能按只读切片访问。
    type Page: AsRef<[T]>;

    /// 写端类型。PEBB 只持有并访问一个写端句柄。
    type Writer: TrHibernatorWrite<T, Error = Self::Error>;

    /// 读端类型。PEBB 内部共享一个读端句柄，供所有 reader 调用。
    type Reader: TrHibernatorRead<T, Error = Self::Error, Page = Self::Page>;

    /// 把 hibernator 拆成写端和读端，并告知上游 PEBB 页规格。
    ///
    /// 页规格描述的是**上游 PEBB 页**，不是 hibernator 的磁盘页。实现者可以
    /// 在内部按自己的页大小重新组织，但对外必须接受 PEBB 的页号和页内偏移，
    /// 返回同一上游页坐标下的数据。
    fn split(self, spec: PageSpec) -> (Self::Writer, Self::Reader);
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
/// use buffex::pebb::{Blackhole, PageSpec, TrHibernator, TrHibernatorWrite};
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
///     TrHibernator::<u8>::split(Blackhole::new(), PageSpec::new(1));
/// let _ = block_on(TrHibernatorWrite::<u8>::write_page_async(
///     &mut writer, 0, &[1u8],
/// ));
/// ```
pub trait TrHibernatorWrite<T: Clone> {
    /// hibernator 写端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 写入一页的 future。
    type WritePageAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    /// 写入一个完整的上游 PEBB 页。
    ///
    /// `data` 长度是 PEBB 当前页容量，页号按上游 PEBB 页号传入。
    ///
    /// 取消安全契约：future 在就绪前被丢弃时，不得向读者暴露半页数据；调用方
    /// 会用同一页号重试整页写入。
    fn write_page_async<'f>(&'f mut self, page: PageNo, data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f;

    /// 同步刷新写端。
    fn try_flush(&mut self) -> Result<(), Self::Error>;

    /// 刷新写端的 future。
    type FlushAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    /// 刷新写端（跨进程实现可能失败）。
    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f;

    /// 同步关闭写端。
    fn close(&mut self) -> Result<(), Self::Error>;

    /// 关闭写端的 future。
    type CloseAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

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
/// use buffex::pebb::{
///     Blackhole, PageSpec, PebbConsumerError, TrHibernator,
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
///     TrHibernator::<u8>::split(Blackhole::new(), PageSpec::new(1));
/// let _ = block_on(TrHibernatorWrite::<u8>::write_page_async(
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
pub trait TrHibernatorRead<T: Clone> {
    /// hibernator 读端自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 读取时返回的页数据；必须能按只读切片访问。
    type Page: AsRef<[T]>;

    /// 从冷存储读取一页的 future。
    type ReadPageAsync<'f>: TrMayCancel<'f, MayCancelOutput = SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f,
        T: 'f;

    /// 请求 `page` 页从 `offset` 开始的连续数据。
    ///
    /// 返回 `SomeOf::Left(page)` 时，`page` 应包含从 `offset` 起直到该页末尾的
    /// 数据（实现可以多返回，PEBB 会按页容量截断）。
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
/// [`PebbConsumerError::Lost`](crate::pebb::PebbConsumerError::Lost)，否则在
/// close 后返回 `Closing`，未 close 时返回 `Drained`（正常流程不应出现）。
/// 由于写端和读端是分离的句柄，本实现内部用共享引用计数状态保存页尾和关闭
/// 标志；`Blackhole::new` 本身使用 `alloc::sync::Arc`。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{Blackhole, PageSpec, TrHibernator};
///
/// let (writer, reader) =
///     TrHibernator::<u8>::split(Blackhole::new(), PageSpec::new(1));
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
    /// use buffex::pebb::Blackhole;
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
    type Writer = Blackhole;
    type Reader = Blackhole;

    fn split(self, _spec: PageSpec) -> (Self::Writer, Self::Reader) {
        (self.clone(), self)
    }
}

impl<T: Clone> TrHibernatorWrite<T> for Blackhole {
    type Error = Infallible;

    type WritePageAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    fn write_page_async<'f>(&'f mut self, page: PageNo, _data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f,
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

    type FlushAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f,
        T: 'f,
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
        Self: 'f,
        T: 'f;

    fn close_async<'f>(&'f mut self) -> Self::CloseAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        self.state_.closed_.store(true, Ordering::Release);
        future::ready(Result::Ok(()))
    }
}

impl<T: Clone> TrHibernatorRead<T> for Blackhole {
    type Error = Infallible;
    type Page = [T; 0];

    type ReadPageAsync<'f>
        = future::Ready<SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f,
        T: 'f;

    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        _offset: usize,
        _demand: &'f Demand<usize>,
    ) -> Self::ReadPageAsync<'f>
    where
        Self: 'f,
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
