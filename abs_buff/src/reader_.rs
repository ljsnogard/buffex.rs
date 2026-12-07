use core::borrow::{Borrow, BorrowMut};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    Demand,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
    convert::IntoSegmMut,
    error::{IncompleteError, ReadErrTag, TrTaggedError},
};

/// 同步借出可读段的最小设备接口。
///
/// 作为 [`TrBuffRead`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryRead`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_read`](crate::impl_into_buff_read) 宏一并生成这两个
/// 转换实现。
pub trait TrBuffTryRead<T = u8> {
    type SegmRef<'f>: TrSegmRef<'f, T> where Self: 'f;

    type Err: TrTaggedError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err>;
}

/// A kind of buffer that owns the memory for reading data by lending some
/// segments to the consumer.
///
/// This design is to keep compatible with `io_uring` and polling model.
///
/// 设备自身必须实现 [`IntoBuffRead`]（`IntoBuff = Self`），因此实现者可以
/// 直接被 `impl IntoBuffRead` 参数接收。可用
/// [`impl_into_buff_read`](crate::impl_into_buff_read) 宏生成对应的转换实现。
pub trait TrBuffRead<T = u8>
where
    Self: TrBuffTryRead<T>,
{
    type ReadAsync<'f>: TrMayCancel<'f,
        MayCancelOutput = SomeOf<Self::SegmRef<'f>, Self::Err>,
    > where
        Self: 'f;

    /// Emit borrowed segment which carries the buffered items. The amount of
    /// items can be specified by the parameter `demand`.
    fn read_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::ReadAsync<'f>;

    /// 把 `buff` 的剩余容量**全部读满**。
    ///
    /// 与按需借段的 [`read_async`](Self::read_async) 不同，本方法保证「全有或报错」：
    /// 返回的 future 成功时整个 `buff` 已被填满，失败时错误里带着实际读到的元素数。
    ///
    /// - 成功：`Ok(n)`，`n` 为读满的元素数（等于 `buff` 的元素总数）；
    /// - 失败：`Err(IncompleteError)`：
    ///   - [`IncompleteError::Io`]：设备报出终止性错误，`done` 是出错前已读到的元素数；
    ///   - [`IncompleteError::Unsatisfied`]：设备没有终止性错误，但借出空段 / 搬移
    ///     0 个元素，无法继续推进（本方法不会原地空转）。
    ///
    /// 取消：返回的 future 可用 [`may_cancel_with`](abs_cancel::TrMayCancel::may_cancel_with)
    /// 接入取消令牌；令牌触发时设备应报出 `Cancelled`，最终以
    /// [`IncompleteError::Io`] 返回。
    ///
    /// # Errors
    ///
    /// - [`IncompleteError::Io`]：设备报出终止性错误（`Closing` / `Cancelled` /
    ///   `Propagated` / `Unknown`）；
    /// - [`IncompleteError::Unsatisfied`]：设备未报错但无法再推进。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::{
    ///     future::{Future, IntoFuture},
    ///     pin::pin,
    ///     task::{Context, Poll, Waker},
    /// };
    ///
    /// use abs_buff::{SliceBuffRead, TrBuffRead};
    ///
    /// // 最小执行器：`SliceBuffRead` 永远立即就绪。
    /// // 生成的 `*Async` 实现的是 `IntoFuture`（不是 `Future`）。
    /// fn block_on<F: IntoFuture>(fut: F) -> F::Output {
    ///     let mut cx = Context::from_waker(Waker::noop());
    ///     let mut fut = pin!(fut.into_future());
    ///     loop {
    ///         match fut.as_mut().poll(&mut cx) {
    ///             Poll::Ready(value) => return value,
    ///             Poll::Pending => core::hint::spin_loop(),
    ///         }
    ///     }
    /// }
    ///
    /// let mut src = SliceBuffRead::new(&b"hello"[..]);
    /// let mut dst = [0u8; 5usize];
    /// let n = block_on(src.read_all_async(&mut dst[..])).expect("应当读满");
    /// assert_eq!(n, 5usize);
    /// assert_eq!(&dst, b"hello");
    /// ```
    fn read_all_async<'f, B>(&'f mut self, buff: B) -> ReadAllAsync<'f, 'f, Self, T, B>
    where
        T: 'f,
        B: 'f + IntoSegmMut<'f, T>,
        Self: 'f + Sized,
    {
        ReadAllAsync::new(self, buff)
    }
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

#[gen_may_cancel_future(ReadAll, pub, new(pub(super)))]
async fn buff_read_all_async_<'f, R, T, B, C>(
    read: &'f mut R,
    buff: B,
    cancel: C,
) -> Result<usize, IncompleteError<<R as TrBuffTryRead<T>>::Err>>
where
    R: 'f + TrBuffRead<T>,
    T: 'f,
    B: 'f + IntoSegmMut<'f, T>,
    C: TrCancellationToken,
{
    let mut segm = buff.into_segm_mut();
    // 读满的目标数量在开始时固定：`segm` 的剩余元素数就是本次要填的总量。
    let expected = segm.borrow().least_count();
    let mut c = 0usize;
    loop {
        let len = segm.borrow().least_count();
        if len == 0 {
            return Result::Ok(c);
        }
        let demand = Demand::no_more_than(len);
        let mut x = read
            .read_async(&demand)
            .may_cancel_with(cancel.child_token())
            .await;
        let moved = if let Option::Some(src_segm) = x.as_mut().pick_left()
            && let Option::Some(mut dst) = segm.borrow_mut().first_segm_mut()
        {
            let moved = src_segm.move_items_to(&mut dst);
            c += moved;
            moved
        } else {
            0usize
        };
        if let Option::Some(err) = x.pick_right()
            && err.err_tag().should_terminate()
        {
            return Result::Err(IncompleteError::Io { done: c, err });
        }
        // 借到了段却一个元素都搬不动：设备没有报终止性错误，但本次全量读已经
        // 无法推进，按「未满足」收尾而不是继续空转。
        if moved == 0usize {
            return Result::Err(IncompleteError::Unsatisfied { done: c, expected });
        }
    }
}
