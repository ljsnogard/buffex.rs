use abs_cancel::TrMayCancel;
use anylr::SomeOf;

use crate::{
    Demand,
    buffer::TrSegmRef,
    convert::{IntoBuffRead, IntoBuffTryRead},
    error::{ReadErrTag, TrTaggedError},
};

/// 同步借出可读段的最小设备接口。
///
/// 作为 [`TrBuffRead`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryRead`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_read`](crate::impl_into_buff_read) 宏一并生成这两个
/// 转换实现。
pub trait TrBuffTryRead<T = u8>
where
    Self: IntoBuffTryRead<T, IntoBuff = Self>,
{
    type SegmRef<'f>: TrSegmRef<'f, T> where Self: 'f;

    type Err: TrTaggedError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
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
    Self: TrBuffTryRead<T>
        + IntoBuffRead<T, IntoBuff = Self>,
{
    type ReadAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        SomeOf<Self::SegmRef<'f>, Self::Err>>
    where
        Self: 'f;

    /// Emits borrowed segment which carries the buffered items. The amount of
    /// items can be specified by the parameter `demand`.
    fn read_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::ReadAsync<'f>;
}
