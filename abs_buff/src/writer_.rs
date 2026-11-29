use abs_cancel::TrMayCancel;
use anylr::SomeOf;

use crate::{
    Demand,
    buffer::TrSegmMut,
    convert::{IntoBuffFlush, IntoBuffTryFlush, IntoBuffTryWrite, IntoBuffWrite},
    error::{TrTaggedError, WriteErrTag},
};

/// 同步借出可写段的最小设备接口。
///
/// 作为 [`TrBuffWrite`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryWrite`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_write`](crate::impl_into_buff_write) 宏一并生成这两个
/// 转换实现。
pub trait TrBuffTryWrite<T = u8>
where
    Self: IntoBuffTryWrite<T, IntoBuff = Self>,
{
    type SegmMut<'f>: TrSegmMut<'f, T>
    where
        Self: 'f;

    type Err: TrTaggedError<WriteErrTag>;

    fn try_write<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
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
    Self: TrBuffTryWrite<T>
        + IntoBuffWrite<T, IntoBuff = Self>,
{
    type WriteAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        SomeOf<Self::SegmMut<'f>, Self::Err>>
    where
        Self: 'f;

    /// Lend some segments for writing in an async manner. The total amount of
    /// items is specified by the parameter `demand`.
    fn write_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::WriteAsync<'f>;
}

/// 同步刷新/封口的设备接口。
///
/// 作为 [`TrBuffFlush`] 的 super trait，所有实现者都必须同时实现
/// [`IntoBuffTryFlush`]（`IntoBuff = Self`）。可以用
/// [`impl_into_buff_flush`](crate::impl_into_buff_flush) 宏生成这两个转换实现。
pub trait TrBuffTryFlush<T = u8>
where
    Self: TrBuffTryWrite<T>
        + IntoBuffTryFlush<T, IntoBuff = Self>,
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
    Self: TrBuffWrite<T>
        + TrBuffTryFlush<T>
        + IntoBuffFlush<T, IntoBuff = Self>,
{
    type FlushAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        Result<(), <Self as TrBuffTryWrite<T>>::Err>>
    where
        Self: 'f;

    /// Make sure all the data in the buffer is delivered to the stream consumer.
    fn flush_async(&mut self) -> Self::FlushAsync<'_>;

    type CloseAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        Result<(), <Self as TrBuffTryWrite<T>>::Err>>
    where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_>;
}
