use core::borrow::{Borrow, BorrowMut};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    Demand,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
    convert::IntoSegmMut,
    error::{ReadErrTag, TrTaggedError},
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

    /// Fill the given buffer with the data read from this instance.
    /// Returns the number of units filled by this op if succeeded.
    fn fill_async<'f, B>(
        &'f mut self,
        buff: B,
    ) -> FillAsync<'f, 'f, Self, T, B>
    where
        T: 'f,
        B: 'f + IntoSegmMut<'f, T>,
        Self: 'f + Sized,
    {
        FillAsync::new(self, buff)
    }
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

#[gen_may_cancel_future(Fill, pub, new(pub(super)))]
async fn buff_fill_async_<'f, R, T, B, C>(
    read: &'f mut R,
    buff: B,
    cancel: C
) -> Result<usize, <R as TrBuffTryRead<T>>::Err>
where
    R: 'f + TrBuffRead<T>,
    T: 'f,
    B: 'f + IntoSegmMut<'f, T>,
    C: TrCancellationToken,
{
    let mut segm = buff.into_segm_mut();
    let mut c = 0usize;
    loop {
        let len = segm.borrow().least_count();
        if len == 0 {
            break;
        }
        let demand = Demand::no_more_than(len);
        let mut x = read
            .read_async(&demand)
            .may_cancel_with(cancel.child_token())
            .await;
        if let Option::Some(src_segm) = x.as_mut().pick_left() &&
            let Option::Some(mut dst) = segm.borrow_mut().first_segm_mut()
        {
            c += src_segm.move_items_to(&mut dst);
        }
        if let Option::Some(err) = x.pick_right() && err.err_tag().should_terminate() {
            return Result::Err(err)
        }
    }
    Result::Ok(c)
}
