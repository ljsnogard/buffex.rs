//! PEBB 的读写段类型。
//!
//! 读段需要同时表达两种数据来源：hot page 的借用切片，以及从 hibernator
//! 冷页回来、由 reader 持有的页数据。写段总是写当前尾页的未初始化槽位。
//!
//! 与 [`Ring`](crate::ring) 的段一样，父段在 drop 时把已消费量提交给
//! reader/writer；`first_segm_*` / `take_segm_*` 产生的子段只更新父段的
//! 内部偏移。

use core::{borrow::Borrow, mem::MaybeUninit, pin::Pin};

use alloc::alloc::Allocator;

use abs_buff::{
    Demand,
    buffer::{SegmMut, SegmReclaim, SegmRef, TrSegmMut, TrSegmRef, TrSegmView},
};

use super::{
    hib_::TrHibernator, item_::PebbItem, page_::PageHandle, reader_::PebbReader, state_::Pebb,
    writer_::PebbWriter,
};

fn non_empty_slice<T>(s: &&[T]) -> bool {
    !s.is_empty()
}

enum PageSource<'a, T, P>
where
    P: AsRef<[u8]>,
{
    Borrowed(&'a [T]),
    Owned { page_: P, len_: usize },
}

impl<'a, T, P> PageSource<'a, T, P>
where
    P: AsRef<[u8]>,
    T: PebbItem,
{
    fn as_slice_(&self) -> &[T] {
        match self {
            PageSource::Borrowed(s) => s,
            PageSource::Owned { page_, len_ } => {
                let bytes = page_.as_ref();
                let size = core::mem::size_of::<T>();
                let needed = len_.checked_mul(size).unwrap_or(usize::MAX);
                debug_assert!(
                    needed <= bytes.len(),
                    "hibernator page did not provide enough bytes for the requested items"
                );
                debug_assert_eq!(
                    bytes.as_ptr() as usize % core::mem::align_of::<T>(),
                    0,
                    "hibernator page must satisfy the upstream PageLayout alignment"
                );
                // SAFETY: `PebbItem` 保证任意位模式都是合法 `T`；`TrHibernatorRead`
                // 保证 `Page` 起点满足 `align_of::<T>()` 且在请求范围内提供足够
                // 字节；`Pebb` 在构造本段时已按实际字节长度截断 item 数。
                unsafe { core::slice::from_raw_parts(bytes.as_ptr().cast::<T>(), *len_) }
            }
        }
    }
}

/// PEBB 读段：hot 页切片或 hibernator 冷页返回的页数据。
///
/// # Examples
///
/// ```
/// use abs_buff::{Demand, TrBuffTryRead, TrBuffTryWrite};
/// use abs_buff::buffer::{TrSegmMut, TrSegmView};
/// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
///
/// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
/// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let (mut writer, mut reader) = pebb.split().unwrap();
/// {
///     let mut w = writer
///         .try_write(&Demand::no_more_than(1))
///         .pick_left()
///         .unwrap();
///     let _ = w.move_items_from(&[7u8][..]);
/// }
/// let r = reader
///     .try_read(&Demand::no_more_than(1))
///     .pick_left()
///     .unwrap();
/// assert_eq!(r.least_count(), 1);
/// ```
pub struct PebbSegmRef<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    src_: PageSource<'a, T, H::Page>,
    offset_: usize,
    reader_: &'a mut PebbReader<S, T, H, A>,
    _marker_: core::marker::PhantomData<&'a ()>,
}

impl<'a, S, T, H, A> PebbSegmRef<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    pub(crate) fn new_hot_(slice: &'a [T], reader: &'a mut PebbReader<S, T, H, A>) -> Self {
        PebbSegmRef {
            src_: PageSource::Borrowed(slice),
            offset_: 0,
            reader_: reader,
            _marker_: core::marker::PhantomData,
        }
    }

    pub(crate) fn new_cold_(
        page: H::Page,
        len: usize,
        reader: &'a mut PebbReader<S, T, H, A>,
    ) -> Self {
        PebbSegmRef {
            src_: PageSource::Owned {
                page_: page,
                len_: len,
            },
            offset_: 0,
            reader_: reader,
            _marker_: core::marker::PhantomData,
        }
    }

    fn least_count_(&self) -> usize {
        self.src_.as_slice_().len() - self.offset_
    }
}

impl<'a, S, T, H, A> Drop for PebbSegmRef<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        if matches!(&self.src_, PageSource::Borrowed(_)) {
            self.reader_.commit_read_hot_(self.offset_);
        } else {
            self.reader_.commit_read_cold_(self.offset_);
        }
    }
}

impl<'a, S, T, H, A> TrSegmView for PebbSegmRef<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type SlicesIter<'f>
        = core::iter::Filter<core::array::IntoIter<&'f [T], 1>, fn(&&'f [T]) -> bool>
    where
        Self: 'f,
        T: 'f;

    type Item = T;

    fn is_empty(&self) -> bool {
        self.least_count_() == 0
    }

    fn least_count(&self) -> usize {
        self.least_count_()
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let slice = &self.src_.as_slice_()[self.offset_..];
        [slice].into_iter().filter(non_empty_slice)
    }
}

impl<'a, S, T, H, A> TrSegmRef<'a, T> for PebbSegmRef<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type Reclaim<'f>
        = SegmReclaim<'f>
    where
        Self: 'f;

    type TakeSegmRef<'f>
        = Option<SegmRef<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    fn first_segm_ref<'f>(&'f mut self) -> Option<SegmRef<'f, T, Self::Reclaim<'f>>> {
        if self.least_count_() == 0 {
            return Option::None;
        }
        let slice = &self.src_.as_slice_()[self.offset_..];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmRef::new(slice, reclaim))
    }

    fn take_segm_ref<'f>(&'f mut self, demand: &Demand<usize>) -> Self::TakeSegmRef<'f> {
        let c = self.least_count_();
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let slice = &self.src_.as_slice_()[self.offset_..];
        let take = core::cmp::min(max_len, c);
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmRef::new(&slice[..take], reclaim))
    }
}

/// PEBB 写段：当前尾页的一段未初始化槽位。
///
/// # Examples
///
/// ```
/// use abs_buff::{Demand, TrBuffTryWrite};
/// use abs_buff::buffer::TrSegmMut;
/// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
///
/// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
/// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let (mut writer, _reader) = pebb.split().unwrap();
/// let mut w = writer
///     .try_write(&Demand::no_more_than(2))
///     .pick_left()
///     .unwrap();
/// let _ = w.move_items_from(&[1u8, 2u8][..]);
/// ```
pub struct PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    src_: &'a mut [MaybeUninit<T>],
    offset_: usize,
    // PageHandle 只是页定位器，不是页内存所有权；单 writer 由 PebbWriter 的
    // `&mut self` 借用和 `split`/`split_unchecked` 约定保证。
    page_: PageHandle<T>,
    writer_: &'a mut PebbWriter<S, T, H, A>,
    _marker_: core::marker::PhantomData<&'a ()>,
}

impl<'a, S, T, H, A> PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    pub(crate) fn new_(
        src: &'a mut [MaybeUninit<T>],
        page: PageHandle<T>,
        writer: &'a mut PebbWriter<S, T, H, A>,
    ) -> Self {
        PebbSegmMut {
            src_: src,
            offset_: 0,
            page_: page,
            writer_: writer,
            _marker_: core::marker::PhantomData,
        }
    }

    fn least_count_(&self) -> usize {
        self.src_.len() - self.offset_
    }
}

impl<'a, S, T, H, A> Drop for PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        self.writer_.commit_write_(self.page_, self.offset_);
    }
}

impl<'a, S, T, H, A> TrSegmView for PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type SlicesIter<'f>
        = core::iter::Filter<
        core::array::IntoIter<&'f [MaybeUninit<T>], 1>,
        fn(&&'f [MaybeUninit<T>]) -> bool,
    >
    where
        Self: 'f,
        T: 'f;

    type Item = MaybeUninit<T>;

    fn is_empty(&self) -> bool {
        self.least_count_() == 0
    }

    fn least_count(&self) -> usize {
        self.least_count_()
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let slice = &self.src_[self.offset_..];
        [slice].into_iter().filter(non_empty_slice)
    }
}

impl<'a, S, T, H, A> TrSegmMut<'a, T> for PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type Reclaim<'f>
        = SegmReclaim<'f>
    where
        Self: 'f;

    type TakeSegmMut<'f>
        = Option<SegmMut<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    fn first_segm_mut<'f>(&'f mut self) -> Option<SegmMut<'f, T, Self::Reclaim<'f>>> {
        if self.least_count_() == 0 {
            return Option::None;
        }
        let slice = &mut self.src_[self.offset_..];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmMut::new(slice, reclaim))
    }

    fn take_segm_mut<'f>(&'f mut self, demand: &Demand<usize>) -> Self::TakeSegmMut<'f> {
        let c = self.least_count_();
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let slice = &mut self.src_[self.offset_..];
        let take = core::cmp::min(max_len, c);
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmMut::new(&mut slice[..take], reclaim))
    }
}
