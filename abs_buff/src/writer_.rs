use core::borrow::{Borrow, BorrowMut};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    Demand,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
    convert::IntoSegmRef,
    error::{IncompleteError, TrTaggedError, WriteErrTag},
};

/// 同步借出可写段的最小设备接口。
///
/// 作为 [`TrBuffWrite`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryWrite`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_write`](crate::impl_into_buff_write) 宏一并生成这两个
/// 转换实现。
pub trait TrBuffTryWrite<T = u8> {
    type SegmMut<'f>: TrSegmMut<'f, T> where Self: 'f;
    type Err: TrTaggedError<WriteErrTag>;

    fn try_write<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err>;
}

/// A kind of buffer that owns the memory for writing data by lending some
/// segments to the producer.
///
/// This design is to keep compatible with `io_uring` and polling model.
///
/// 设备自身必须实现 [`IntoBuffWrite`]（`IntoBuff = Self`），因此实现者可以
/// 直接被 `impl IntoBuffWrite` 参数接收。可用
/// [`impl_into_buff_write`](crate::impl_into_buff_write) 宏生成对应的转换实现。
pub trait TrBuffWrite<T = u8>
where
    Self: TrBuffTryWrite<T>,
{
    type WriteAsync<'f>: TrMayCancel<'f,
        MayCancelOutput = SomeOf<Self::SegmMut<'f>, Self::Err>,
    > where
        Self: 'f;

    /// Lend some segments for writing in an async manner. The total amount of
    /// items is specified by the parameter `demand`.
    fn write_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::WriteAsync<'f>;

    /// 把 `buff` 的全部元素**写进本设备**。
    ///
    /// 与按需借段的 [`write_async`](Self::write_async) 不同，本方法保证「全有或报错」：
    /// 返回的 future 成功时 `buff` 中所有元素都已写入，失败时错误里带着实际写入的
    /// 元素数。
    ///
    /// - 成功：`Ok(n)`，`n` 为写出的元素数（等于 `buff` 的元素总数）；
    /// - 失败：`Err(IncompleteError)`：
    ///   - [`IncompleteError::Io`]：设备报出终止性错误，`done` 是出错前已写出的元素数；
    ///   - [`IncompleteError::Unsatisfied`]：设备没有终止性错误，但借出空段 / 搬移
    ///     0 个元素，无法继续推进（本方法不会原地空转）。
    ///
    /// `buff` 接受所有 [`IntoSegmRef`] 来源：`&[T]`、`&mut [T]`、`&[MaybeUninit<T>]`
    /// 以及已实现段的类型。对 `&[u8]` 调用时走安全路径，不需要再手写 `unsafe`
    /// 把切片重解释成 `MaybeUninit`。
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
    /// use abs_buff::{SliceBuffWrite, TrBuffWrite};
    ///
    /// // 最小执行器：`SliceBuffWrite` 永远立即就绪。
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
    /// let mut storage = [0u8; 5usize];
    /// {
    ///     let mut dst = SliceBuffWrite::new(&mut storage[..]);
    ///     let n = block_on(dst.write_all_async(&b"hello"[..])).expect("应当写完");
    ///     assert_eq!(n, 5usize);
    /// }
    /// assert_eq!(&storage, b"hello");
    /// ```
    fn write_all_async<'f, B>(&'f mut self, buff: B) -> WriteAllAsync<'f, 'f, Self, T, B>
    where
        T: 'f,
        B: 'f + IntoSegmRef<'f, T>,
        Self: 'f + Sized,
    {
        WriteAllAsync::new(self, buff)
    }
}

/// 同步刷新/封口的设备接口。
///
/// 作为 [`TrBuffFlush`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryFlush`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_flush`](crate::impl_into_buff_flush) 宏生成这两个转换实现。
pub trait TrBuffTryFlush<T = u8>
where
    Self: TrBuffTryWrite<T>,
{
    fn try_flush(&mut self) -> Result<(), Self::Err>;

    /// An idempotent way to tell the other side that, the write end is sealed
    /// and will sends no more data.
    fn close(&mut self) -> Result<(), Self::Err>;
}

/// A kind of buffer that has downstream consumer.
///
/// 设备自身必须实现 [`IntoBuffFlush`]（`IntoBuff = Self`），因此实现者可以
/// 直接被 `impl IntoBuffFlush` 参数接收。可用
/// [`impl_into_buff_flush`](crate::impl_into_buff_flush) 宏生成对应的转换实现。
pub trait TrBuffFlush<T = u8>
where
    Self: TrBuffWrite<T> + TrBuffTryFlush<T>,
{
    type FlushAsync<'f>: TrMayCancel<'f,
        MayCancelOutput = Result<(), <Self as TrBuffTryWrite<T>>::Err>,
    > where
        Self: 'f;

    /// Make sure all the data in the buffer is delivered to the stream consumer.
    fn flush_async(&mut self) -> Self::FlushAsync<'_>;

    type CloseAsync<'f>: TrMayCancel<'f,
        MayCancelOutput = Result<(), <Self as TrBuffTryWrite<T>>::Err>,
    > where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_>;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

#[gen_may_cancel_future(WriteAll, pub, new(pub(super)))]
async fn buff_write_all_async_<'f, W, T, B, C>(
    write: &'f mut W,
    buff: B,
    cancel: C,
) -> Result<usize, IncompleteError<<W as TrBuffTryWrite<T>>::Err>>
where
    W: 'f + TrBuffWrite<T>,
    T: 'f,
    B: 'f + IntoSegmRef<'f, T>,
    C: TrCancellationToken,
{
    let mut segm = buff.into_segm_ref();
    // 要写出的总量在开始时固定：`segm` 的剩余元素数就是本次要写的全部内容。
    let expected = segm.borrow().least_count();
    let mut c = 0usize;
    loop {
        let len = segm.borrow().least_count();
        if len == 0 {
            return Result::Ok(c);
        }
        let demand = Demand::no_more_than(len);
        let mut x = write
            .write_async(&demand)
            .may_cancel_with(cancel.child_token())
            .await;
        let moved = if let Option::Some(dst_segm) = x.as_mut().pick_left()
            && let Option::Some(mut dst) = dst_segm.first_segm_mut()
        {
            let moved = segm.borrow_mut().move_items_to(&mut dst);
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
        // 借到了段却一个元素都写不进去：设备没有报终止性错误，但本次全量写已经
        // 无法推进，按「未满足」收尾而不是继续空转。
        if moved == 0usize {
            return Result::Err(IncompleteError::Unsatisfied { done: c, expected });
        }
    }
}
