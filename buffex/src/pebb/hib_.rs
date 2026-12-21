//! Hibernator 同构 trait 与黑洞实现（初版）。
//!
//! # 初版模型
//!
//! Hibernator 被抽象成**按页寻址的冷页存储**：
//!
//! * PEBB 把一个写满的页按原页号、原内容交给
//!   [`write_page_async`](TrHibernator::write_page_async)；
//! * 慢 reader 缺页时，用页号和页内偏移调用
//!   [`fault_page_async`](TrHibernator::fault_page_async)，拿回该页从偏移起的
//!   数据；
//! * 页号就是上游 PEBB 的逻辑页号，hibernator 内部如何组织自己的内存页由实现
//!   决定（黑洞直接丢弃，真实实现可以重新分页）；
//! * PEBB 用 [`set_retain_floor`](TrHibernator::set_retain_floor) 把“所有
//!   reader 中最旧的位置”作为保留提示送给 hibernator。
//!
//! 选择页级 `fault` 而不是顺序 reader 的原因：PEBB 的每个 reader 自己管理
//! “当前页 + 页内偏移”，缺页时可以只针对某一页发起请求，不需要在 hibernator
//! 里再维护一条从头扫描的 reader 游标。
//!
//! 真实 hibernator 尚未实现；本 trait 是先写出来讨论的版本。

use core::{
    convert::Infallible,
    fmt, future,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use abs_buff::{Demand, x_deps::{abs_cancel, anylr}};
use abs_cancel::TrMayCancel;
use anylr::SomeOf;

use super::{error_::PebbConsumerError, page_::PageNo};

// FIXME: 这个设计里面隐含了如下条件：
// 1. Hibernator 和 PEBB 共同使用相同的 Page 大小约定，但是这个约定没有通过 API 表达出来
//    Hibernator 的写在硬盘上的实际页大小几乎可以确定必然与 PEBB 不一样，如果不表达清楚容易出错。
// 2. Hibernator 也是一个单生产者多消费者的设计，但是现在把缺页和写页写在同一个 trait 中，并且全是 &self 。
//    无法约束实现者是单生产者设计。

/// 同构的 hibernator 接口（初版，页级缺页模型）。
///
/// `T` 必须可 Clone：热路径共享只读页不复制，淘汰页交给 hibernator 时可以
/// 复制。`Error` 是 hibernator 自己的错误类型；在 [`Blackhole`] 中取
/// [`Infallible`]，从而与“没有实质 hibernator”共用同一个错误泛型。
///
/// # Examples
///
/// ```
/// use core::future::{Future, IntoFuture};
/// use core::pin::pin;
/// use core::task::{Context, Poll, Waker};
///
/// use abs_buff::Demand;
/// use abs_buff::x_deps::anylr::SomeOf;
/// use buffex::pebb::{Blackhole, PebbConsumerError, TrHibernator};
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
/// let bh = Blackhole::new();
/// // 先让黑洞吞掉第 0 页，再见证一次缺页丢失。
/// let _ = block_on(TrHibernator::<u8>::write_page_async(&bh, 0, &[1u8]));
/// let out = block_on(TrHibernator::<u8>::fault_page_async(
///     &bh, 0, 0, &Demand::no_more_than(1),
/// ));
/// match out.pick_right() {
///     Some(PebbConsumerError::Lost { next_page }) => assert_eq!(next_page, 1),
///     _ => panic!("expected Lost"),
/// }
/// ```
pub trait TrHibernator<T: Clone> {
    /// hibernator 自身的错误类型。
    type Error: fmt::Debug + fmt::Display;

    /// 缺页时返回的页数据；必须能按只读切片访问。
    type Page: AsRef<[T]>;

    /// 写入一页的 future。
    type WritePageAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    /// 写入一个完整页。页号按上游 PEBB 的页号传入。
    ///
    /// 取消安全契约（初版）：future 在就绪前被丢弃时，不得向读者暴露半页数据；
    /// 调用方会用同一页号重试整页写入。
    fn write_page_async<'f>(&'f self, page: PageNo, data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f;

    /// 缺页读取的 future。
    type FaultAsync<'f>: TrMayCancel<'f, MayCancelOutput = SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f,
        T: 'f;

    /// 缺页处理：请求 `page` 页从 `offset` 开始的连续数据。
    ///
    /// 返回 `SomeOf::Left(page)` 时，`page` 应包含从 `offset` 起直到该页末尾的
    /// 数据（实现可以多返回，PEBB 会按页容量截断）。
    fn fault_page_async<'f>(
        &'f self,
        page: PageNo,
        offset: usize,
        demand: &'f Demand<usize>,
    ) -> Self::FaultAsync<'f>
    where
        Self: 'f;

    /// 同步刷新 hibernator 的写端。
    fn try_flush(&self) -> Result<(), Self::Error>;

    /// 刷新写端的 future。
    type FlushAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    /// 刷新 hibernator 的写端（跨进程实现可能失败）。
    fn flush_async<'f>(&'f self) -> Self::FlushAsync<'f>
    where
        Self: 'f;

    /// 同步关闭 hibernator 的写端。
    fn close(&self) -> Result<(), Self::Error>;

    /// 关闭写端的 future。
    type CloseAsync<'f>: TrMayCancel<'f, MayCancelOutput = Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    /// 关闭 hibernator 的写端（封生产端）。
    fn close_async<'f>(&'f self) -> Self::CloseAsync<'f>
    where
        Self: 'f;

    /// 告知 hibernator：页号 `< floor` 的页不再被任何上层 reader 需要。
    ///
    /// 这是提示而不是强制回收命令；实现可以据此释放内存，也可以忽略。
    fn set_retain_floor(&self, floor: PageNo);
}

/// 黑洞 hibernator：接收淘汰页后直接丢弃。
///
/// 它记录已经接收到的页号，使缺页请求能明确报告“数据丢到哪一页”：
/// 请求页号小于已接收末尾时返回
/// [`PebbConsumerError::Lost`](crate::pebb::PebbConsumerError::Lost)，否则在
/// close 后返回 `Closing`，未 close 时返回 `Drained`（正常流程不应出现）。
///
/// # Examples
///
/// ```
/// use buffex::pebb::Blackhole;
/// let _ = Blackhole::new();
/// ```
#[derive(Debug, Default)]
pub struct Blackhole {
    end_: AtomicU64,
    closed_: AtomicBool,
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
    pub const fn new() -> Self {
        Blackhole {
            end_: AtomicU64::new(0),
            closed_: AtomicBool::new(false),
        }
    }
}

impl fmt::Display for Blackhole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Blackhole(end={}, closed={})",
            self.end_.load(Ordering::Acquire),
            self.closed_.load(Ordering::Acquire)
        )
    }
}

impl<T: Clone> TrHibernator<T> for Blackhole {
    type Error = Infallible;
    type Page = [T; 0];

    type WritePageAsync<'f> = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    fn write_page_async<'f>(&'f self, page: PageNo, _data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        self.end_
            .fetch_max(page.saturating_add(1), Ordering::AcqRel);
        future::ready(Result::Ok(()))
    }

    type FaultAsync<'f> = future::Ready<SomeOf<Self::Page, PebbConsumerError<Self::Error>>>
    where
        Self: 'f,
        T: 'f;

    fn fault_page_async<'f>(
        &'f self,
        page: PageNo,
        _offset: usize,
        _demand: &'f Demand<usize>,
    ) -> Self::FaultAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        let end = self.end_.load(Ordering::Acquire);
        let out = if page < end {
            SomeOf::new_right(PebbConsumerError::Lost { next_page: end })
        } else if self.closed_.load(Ordering::Acquire) {
            SomeOf::new_right(PebbConsumerError::Closing)
        } else {
            SomeOf::new_right(PebbConsumerError::Drained)
        };
        future::ready(out)
    }

    fn try_flush(&self) -> Result<(), Self::Error> {
        Result::Ok(())
    }

    type FlushAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    fn flush_async<'f>(&'f self) -> Self::FlushAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        future::ready(Result::Ok(()))
    }

    fn close(&self) -> Result<(), Self::Error> {
        self.closed_.store(true, Ordering::Release);
        Result::Ok(())
    }

    type CloseAsync<'f>
        = future::Ready<Result<(), Self::Error>>
    where
        Self: 'f,
        T: 'f;

    fn close_async<'f>(&'f self) -> Self::CloseAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        self.closed_.store(true, Ordering::Release);
        future::ready(Result::Ok(()))
    }

    fn set_retain_floor(&self, _floor: PageNo) {}
}
