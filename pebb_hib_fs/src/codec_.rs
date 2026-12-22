//! 把 decoder 输出直接写进 hibernator 读缓存内存页的 `TrBuffWrite<T>`。

use core::{mem::MaybeUninit, pin::Pin};

use buffex::x_deps::{
    abs_buff::{
        Demand, ReadySegm, TrBuffTryWrite, TrBuffWrite,
        buffer::{SegmMut, SegmReclaim},
    },
    anylr::SomeOf,
};

use crate::error_::HibernatorError;

/// 以 `MaybeUninit<T>` 内存页为目标的 `TrBuffWrite<T>`。
///
/// 写入进度由内部的元素偏移记录；段被 drop 时通过 `SegmReclaim` 推进偏移。
/// 它不负责析构已写入的 `T`：调用方在成功时把内存页交给读缓存，在失败时按
/// [`written`](Self::written) 归还的元素数量自行 drop。
pub(crate) struct PageWriter<'a, T> {
    data_: &'a mut [MaybeUninit<T>],
    offset_: usize,
}

impl<'a, T> PageWriter<'a, T> {
    /// 用一段未初始化的元素内存构造 writer。
    pub(crate) fn new_(data: &'a mut [MaybeUninit<T>]) -> Self {
        PageWriter {
            data_: data,
            offset_: 0,
        }
    }

    /// 已经成功写入的元素数量。
    pub(crate) fn written_(&self) -> usize {
        self.offset_
    }
}

impl<T> TrBuffTryWrite<T> for PageWriter<'_, T> {
    type SegmMut<'f>
        = SegmMut<'f, T, SegmReclaim<'f>>
    where
        Self: 'f;

    type Err = HibernatorError;

    fn try_write<'f>(&'f mut self, demand: &Demand<usize>) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        let remaining = self.data_.len().saturating_sub(self.offset_);
        let min = demand.min().unwrap_or(0);
        if demand.is_empty() || remaining == 0 || remaining < min {
            return SomeOf::new_right(HibernatorError::Internal);
        }
        let max = demand.max().unwrap_or(usize::MAX).min(remaining);
        if max == 0 {
            return SomeOf::new_right(HibernatorError::Internal);
        }
        let target = &mut self.data_[self.offset_..self.offset_ + max];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        SomeOf::new_left(SegmMut::new(target, reclaim))
    }
}

impl<T> TrBuffWrite<T> for PageWriter<'_, T> {
    type WriteAsync<'f>
        = ReadySegm<Self::SegmMut<'f>, Self::Err>
    where
        Self: 'f;

    fn write_async<'f>(&'f mut self, demand: &Demand<usize>) -> Self::WriteAsync<'f> {
        ReadySegm::new(self.try_write(demand))
    }
}
