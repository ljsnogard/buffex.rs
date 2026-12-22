//! PEBB 的读写段类型。
//!
//! 读段需要同时表达两种数据来源：hot page 的借用切片，以及从 hibernator
//! 冷页回来、由 reader 持有的页数据。写段总是写当前尾页的未初始化槽位。
//!
//! 与 [`Ring`](crate::ring) 的段一样，父段在 drop 时把已消费量提交给
//! reader/writer；`first_segm_*` / `take_segm_*` 产生的子段只更新父段的
//! 内部偏移。

use core::{
    borrow::{Borrow, BorrowMut},
    mem::MaybeUninit,
    pin::Pin,
};

use alloc::alloc::Allocator;

use abs_buff::{
    Demand,
    buffer::{SegmMut, SegmReclaim, SegmRef, TrSegmMut, TrSegmRef, TrSegmView},
    convert::IntoSegmMut,
};

use super::{
    hib_::TrHibernator, page_::PageHandle, reader_::PebbReader, state_::Pebb, writer_::PebbWriter,
};

fn non_empty_slice<T>(s: &&[T]) -> bool {
    !s.is_empty()
}

enum PageSource<'a, T, P>
where
    P: AsRef<[T]>,
{
    Borrowed(&'a [T]),
    Owned { page_: P, len_: usize },
}

impl<'a, T, P> PageSource<'a, T, P>
where
    P: AsRef<[T]>,
    T: Clone,
{
    fn as_slice_(&self) -> &[T] {
        match self {
            PageSource::Borrowed(s) => s,
            PageSource::Owned { page_, len_ } => {
                let items = page_.as_ref();
                debug_assert!(
                    *len_ <= items.len(),
                    "hibernator page did not provide enough items for the request"
                );
                &items[..core::cmp::min(*len_, items.len())]
            }
        }
    }
}

/// PEBB 读段：hot 页切片或 hibernator 冷页返回的页数据。
///
/// 由于同一页会被多个 reader 共享，`TrSegmRef::move_items_to` 对本类型执行
/// 克隆而不是从页帧中移出元素；`T: Clone` 的非 `Copy` 元素也不会与页帧回收
/// 产生重复释放。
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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

    /// 从 broadcast 页复制元素到 `target`。
    ///
    /// PEBB 的同一页会被多个 reader 共享，不能把底层 `T` 从页帧中 move 走；
    /// 因此这里按 `T: Clone` 克隆到目标段，并只推进本 reader 自己的游标。这样
    /// 非 `Copy` 的 `T` 也不会与页帧回收时对原始元素的 drop 形成重复释放。
    fn move_items_to<'f, 't>(&'f mut self, target: impl IntoSegmMut<'t, T>) -> usize
    where
        T: 't,
    {
        let mut target = target.into_segm_mut();
        let mut cloned = 0usize;
        while let Option::Some(mut dst) = target.borrow_mut().first_segm_mut() {
            let source = &self.src_.as_slice_()[self.offset_..];
            if source.is_empty() {
                break;
            }
            let count = dst.clone_items_from_buff(source);
            if count == 0 {
                break;
            }
            self.offset_ = self.offset_.saturating_add(count);
            cloned = cloned.saturating_add(count);
        }
        cloned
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        self.writer_.commit_write_(self.page_, self.offset_);
    }
}

impl<'a, S, T, H, A> TrSegmView for PebbSegmMut<'a, S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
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
    T: Clone,
    H: TrHibernator<T>,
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
