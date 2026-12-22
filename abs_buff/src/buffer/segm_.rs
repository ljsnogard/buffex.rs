use core::{
    borrow::BorrowMut,
    cmp,
    mem::MaybeUninit,
    ops::{Deref, DerefMut, Try},
    pin::Pin,
    ptr,
    slice,
};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    Demand,
    convert::{IntoSegmMut, IntoSegmRef},
    error::TrTaggedError,
    io::{TrInput, TrOutput},
};

/// Represent a sequence of slices that are logically contiguous but physically
/// they are divided
pub trait TrSegmView {
    type SlicesIter<'f>: IntoIterator<Item = &'f [Self::Item]> where Self: 'f;
    type Item: Sized;

    /// Returns true if no available items to consume, false otherwise.
    fn is_empty(&self) -> bool;

    /// The minimum count of unconsumed items. For a segment view that has only
    /// ONE PIECE, this is the unconsumed item count. For those views grouped
    /// by more than one slice, this is the unconsumed item count of the first
    /// available slice.
    fn least_count(&self) -> usize;

    /// Iterate the unconsumed parts of the segment slice by slice.
    ///
    /// This is for viewing the content of the segment without actually
    /// consuming the items in it. DO NOT use it for data moving, the job
    /// that the segment is designed for.
    fn iter_slices(&self) -> Self::SlicesIter<'_>;
}

/// An instance to instantly tell the consumer usage of a buffer.
pub trait TrReclaim
where
    Self: Send + Sync,
{
    /// Indicate the reclaimer the amount of consumption, and returns the
    /// amount before the consumption.
    fn reclaim(&mut self, amount: usize) -> usize;
}


/// A buffer that its data is organized with one or more slices
pub trait TrSegmRef<'a, T>
where
    Self: TrSegmView<Item = T>,
{
    type Reclaim<'f>: TrReclaim where Self: 'f;
    type TakeSegmRef<'f>: Try<Output: TrSegmRef<'f, T>> where Self: 'f;

    /// Take a slice starting from the beginning of the unconsumed part, length
    /// suggested by the demand argument. Will reduce the length of actually
    /// consumed.
    fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmRef<'f>;

    /// Get the first part of contiguous memory as a child segment. Or `None`
    /// if a non-empty first segment is not available.
    ///
    /// To end the evaluation of recursive downcast from TrBuffSegmRef, this
    /// returns a `SegmRef<T>` that contains only one contiguous memory, and
    /// can move items to a `SegmMut<T>` or any other target supported.
    ///
    /// Moving items out of the segment will effectively reducing the length of
    /// super segment.
    fn first_segm_ref<'f>(
        &'f mut self,
    ) -> Option<SegmRef<'f, T, Self::Reclaim<'f>>>;

    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Provided methods
    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// Do a memory copy to the target `SegmMut<T>`.
    ///
    /// The items that are being memory copied will be treated as moved and
    /// will no longer drop by this `SegmRef<T>`. And the return result of
    /// `least_count()`, either from this `SegmRef<T>` or from the target
    /// `SegmMut<T>` shall change.
    fn move_items_to<'f, 't>(
        &'f mut self,
        target: impl IntoSegmMut<'t, T>,
    ) -> usize
    where
        T: 't,
    {
        let mut target = target.into_segm_mut();
        let mut c = 0usize;
        while let Option::Some(mut src_segm) = self.first_segm_ref() &&
            let Option::Some(mut dst_segm) = target.borrow_mut().first_segm_mut()
        {
            c += src_segm.move_items_to_segm(&mut dst_segm);
        }
        c
    }

    #[inline]
    fn move_items_into_output_async<'f, TyOutput>(
        &'f mut self,
        output: &'f mut TyOutput,
    ) -> SegmRefMoveItemsIntoOutputAsync<'a, 'f, 'f, Self, T, TyOutput>
    where
        TyOutput: TrOutput<T>,
        Self: Sized,
    {
        SegmRefMoveItemsIntoOutputAsync::new(self, output)
    }
}


/// A buffer that its data is organized with one or more slices mut.
pub trait TrSegmMut<'a, T>
where
    Self: TrSegmView<Item = MaybeUninit<T>>,
{
    type Reclaim<'f>: TrReclaim where Self: 'f;
    type TakeSegmMut<'f>: Try<Output: TrSegmMut<'f, T>> where Self: 'f;

    /// Take a slice starting from the beginning of the unconsumed part, length
    /// suggested by the demand argument. Will reduce the length of actually
    /// consumed.
    fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmMut<'f>;

    /// Get the first part of contiguous memory as a child segment. Or `None`
    /// if a non-empty first segment is not available.
    ///
    /// To end the evaluation of recursive downcast from TrBuffSegmRef, this
    /// returns a `SegmRef<T>` that contains only one contiguous memory, and
    /// can move items from a `SegmRef<T>` or any other source supported.
    ///
    /// Moving items into the segment will effectively reducing the length of
    /// super segment.
    fn first_segm_mut<'f>(
        &'f mut self,
    ) -> Option<SegmMut<'f, T, Self::Reclaim<'f>>>;

    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Provided methods
    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// Do a memory copy to the target `SegmMut<T>`.
    ///
    /// This function heavily relies on `first_segm_mut` and `first_segm_ref` to
    /// do the actual memory copying.
    fn move_items_from<'f, 't>(
        &'f mut self,
        source: impl IntoSegmRef<'t, T>,
    ) -> usize
    where
        T: 't,
    {
        let mut source = source.into_segm_ref();
        let mut c = 0usize;
        while let Option::Some(mut dst_segm) = self.first_segm_mut() &&
            let Option::Some(mut src_segm) = source.borrow_mut().first_segm_ref()
        {
            c += dst_segm.move_items_from_segm(&mut src_segm);
        }
        c
    }

    #[inline]
    fn move_items_from_input_async<'f, TyInput>(
        &'f mut self,
        input: &'f mut TyInput,
    ) -> SegmMutMoveItemsFromInputAsync<'a, 'f, 'f, Self, T, TyInput>
    where
        TyInput: TrInput<T>,
        Self: Sized,
    {
        SegmMutMoveItemsFromInputAsync::new(self, input)
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// SegmReclaim,
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

pub struct SegmReclaim<'a>(Pin<&'a mut usize>);

impl<'a> SegmReclaim<'a> {
    pub const fn new(p: Pin<&'a mut usize>) -> Self {
        SegmReclaim(p)
    }
}

impl<'a> TrReclaim for SegmReclaim<'a> {
    #[inline]
    fn reclaim(&mut self, amount: usize) -> usize {
        let p = self.0.as_mut();
        // This safe if the one who creates this `SegmReclaim` guarantees that,
        // it is always created within a borrow mut context.
        unsafe {
            let p = p.get_mut() as *mut usize;
            let c = &mut *p;
            let x = *c;
            *c += amount;
            x
        }
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// SegmRef, SegmMut, declaration
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// A wrapper around a slice borrowed from a buffer and its reclaim function.
/// Designed for `RingBuffer` but capable of
/// being a simple stream buffer to support the consuming semantics.
#[repr(C)]
pub struct SegmRef<'a, T, R>
where
    R: TrReclaim,
{
    buffer_: &'a [T],
    offset_: usize,
    reclaim_: Option<R>,
    _pinned_: core::marker::PhantomPinned,
}

pub struct SegmMut<'a, T, R>
where
    R: TrReclaim,
{
    buffer_: &'a mut [MaybeUninit<T>],
    offset_: usize,
    reclaim_: Option<R>,
    _pinned_: core::marker::PhantomPinned,
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// SegmRef, SegmMut, implementation
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<'a, T, R> SegmRef<'a, T, R>
where
    R: TrReclaim,
{
    /// Create by borrowing a slice from an implicit source. And the items of
    /// this slice will be returned back to or moved out of the source by
    /// `reclaim`.
    pub const fn new(buffer: &'a [T], reclaim: R) -> Self {
        SegmRef {
            buffer_: buffer,
            offset_: 0usize,
            reclaim_: Option::Some(reclaim),
            _pinned_: core::marker::PhantomPinned,
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.least_count() == 0
    }

    #[inline]
    pub const fn least_count(&self) -> usize {
        self.buffer_.len() - self.offset_
    }

    pub const fn iter_slices(&self) -> Option<&[T]> {
        let len = self.buffer_.len() - self.offset_;
        if len == 0 {
            Option::None
        } else {
            // SAFETY: `self.offset_ <= self.buffer_.len()` always holds (it is
            // only ever advanced by at most the remaining count), so the
            // sub-slice `[offset_, offset_ + len)` stays inside the buffer.
            unsafe {
                Option::Some(slice::from_raw_parts(
                    self.buffer_.as_ptr().add(self.offset_),
                    len,
                ))
            }
        }
    }

    pub fn first_segm_ref<'f>(
        &'f mut self,
    ) -> Option<SegmRef<'f, T, SegmReclaim<'f>>> {
        if self.is_empty() {
            Option::None
        } else {
            let buffer = &self.buffer_[self.offset_..];
            let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
            Option::Some(SegmRef::new(buffer, reclaim))
        }
    }

    /// Do a memory copy to the target `SegmMut<T>`.
    ///
    /// The items that are being memory copied will be treated as moved and
    /// will no longer drop by this `SegmRef<T>`. And the return result of
    /// `least_count()`, either from this `SegmRef<T>` or from the target
    /// `SegmMut<T>` shall change.
    pub fn move_items_to_segm<TyRecl>(
        &mut self,
        target: &mut SegmMut<'_, T, TyRecl>,
    ) -> usize
    where
        TyRecl: TrReclaim,
    {
        let dst = &mut target.buffer_[target.offset_..];
        let count = unsafe { self.move_items_to_buff(dst) };
        debug_assert!(count <= target.least_count());
        target.offset_ += count;
        count
    }

    pub fn move_items_to_output_async<'f, TyOutput>(
        &'f mut self,
        output: &'f mut TyOutput,
        demand: &'f Demand<usize>,
    ) -> SegmRefOutputAsync<'a, 'f, 'f, T, R, TyOutput>
    where
        TyOutput: TrOutput<T>,
    {
        SegmRefOutputAsync::new(self, output, demand)
    }

    /// Do a memory copy to the target buffer. And the items that are being
    /// memory copied will be treated as moved and will no longer drop. The
    /// result of `least_count()` shall change after calling this function.
    ///
    /// # Safety
    /// - The target buffer should guaraneed that the items being moved into
    ///   will drop properly if needed.
    /// - The target buffer must not be any borrowed form from this segment
    ///   buff.
    pub unsafe fn move_items_to_buff(
        &mut self,
        buff: &mut [MaybeUninit<T>],
    ) -> usize {
        let dst_size = buff.borrow_mut().len();
        let src_size = self.least_count();
        let count = cmp::min(dst_size, src_size);
        if count == 0 {
            return 0;
        };
        let src = self.buffer_[self.offset_..self.offset_ + count].as_ptr()
            as *const MaybeUninit<T>;
        let dst = buff.borrow_mut()[0..count].as_mut_ptr();
        unsafe {
            ptr::copy_nonoverlapping(src, dst, count);
        }
        self.offset_ += count;
        count
    }

    pub fn clone_items_to_segm<TyRecl>(
        &self,
        target: &mut SegmMut<'_, T, TyRecl>,
    ) -> usize
    where
        TyRecl: TrReclaim,
        T: Clone,
    {
        let dst = &mut target.buffer_[target.offset_..];
        let count = unsafe { self.clone_items_to_buff(dst) };
        debug_assert!(count <= target.least_count());
        target.offset_ += count;
        count
    }

    /// Clone items to buffer and keep this `SegmRef<T>` unchanged. However,
    /// it is the `buff`'s responsibility to keep tracking the lifetime of
    /// the copied items.
    ///
    /// # Safety
    /// - The target buffer should guaraneed that the items being moved into
    ///   will drop properly if needed.
    pub unsafe fn clone_items_to_buff(
        &self,
        buff: &mut [MaybeUninit<T>],
    ) -> usize
    where
        T: Clone,
    {
        let dst_size = buff.borrow_mut().len();
        let src_size = self.least_count();
        let count = cmp::min(dst_size, src_size);
        if count == 0 {
            return 0;
        };
        let src = &self.buffer_[self.offset_..self.offset_ + count];
        let dst = &mut buff.borrow_mut()[0..count];
        let dst = dst.as_mut_ptr() as *mut T;
        let dst = unsafe { slice::from_raw_parts_mut(dst, count) };
        dst.clone_from_slice(src);
        count
    }

    pub fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Option<SegmRef<'f, T, SegmReclaim<'f>>> {
        let c = self.least_count();
        if c == 0usize {
            return Option::None;
        };
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let dst = &self.buffer_[self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        let child = SegmRef::new(dst, reclaim);
        Option::Some(child)
    }

    /// Take a slice of the internal buffer lend it to a instance that will
    /// report how many units it actually consumes when drop.
    pub fn take_slice_ref<'f, F, S>(
        &'f mut self,
        length: usize,
        factory: F,
    ) -> Option<S>
    where
        F: FnOnce(&'f [T], SegmReclaim<'f>) -> S,
        S: 'f,
    {
        if length >= self.least_count() {
            return Option::None;
        }
        let buf = &self.buffer_[self.offset_..self.offset_ + length];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(factory(buf, reclaim))
    }
}

impl<'a, T, R> SegmMut<'a, T, R>
where
    R: TrReclaim,
{
    /// Create by borrowing a slice from an implicit source. And the items of
    /// this slice will be returned back to or moved out of the source by
    /// `reclaim`.
    pub const fn new(buffer: &'a mut [MaybeUninit<T>], reclaim: R) -> Self {
        SegmMut {
            buffer_: buffer,
            offset_: 0usize,
            reclaim_: Option::Some(reclaim),
            _pinned_: core::marker::PhantomPinned,
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.least_count() == 0
    }

    #[inline]
    pub const fn least_count(&self) -> usize {
        self.buffer_.len() - self.offset_
    }

    pub const fn iter_slices(&self) -> Option<&[MaybeUninit<T>]> {
        let len = self.buffer_.len() - self.offset_;
        if len == 0 {
            Option::None
        } else {
            // SAFETY: `self.offset_ <= self.buffer_.len()` always holds.
            unsafe {
                Option::Some(slice::from_raw_parts(
                    self.buffer_.as_ptr().add(self.offset_),
                    len,
                ))
            }
        }
    }

    pub const fn iter_slices_mut(&mut self) -> Option<&mut [MaybeUninit<T>]> {
        let len = self.buffer_.len() - self.offset_;
        if len == 0 {
            Option::None
        } else {
            // SAFETY: `self.offset_ <= self.buffer_.len()` always holds.
            unsafe {
                Option::Some(slice::from_raw_parts_mut(
                    self.buffer_.as_mut_ptr().add(self.offset_),
                    len,
                ))
            }
        }
    }

    pub fn first_segm_mut<'f>(
        &'f mut self,
    ) -> Option<SegmMut<'f, T, SegmReclaim<'f>>> {
        if self.is_empty() {
            Option::None
        } else {
            let buffer = &mut self.buffer_[self.offset_..];
            let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
            Option::Some(SegmMut::new(buffer, reclaim))
        }
    }

    /// Do a memory copy to the target `SegmMut<T>`.
    ///
    /// The items that are being memory copied will be treated as moved and
    /// will no longer drop by this `SegmRef<T>`. And the return result of
    /// `least_count()`, either from this `SegmRef<T>` or from the target
    /// `SegmMut<T>` shall change.
    #[inline]
    pub fn move_items_from_segm<TyRecl>(
        &mut self,
        source: &mut SegmRef<'_, T, TyRecl>,
    ) -> usize
    where
        TyRecl: TrReclaim,
    {
        source.move_items_to_segm(self)
    }

    pub fn move_items_from_input_async<'f, TyInput>(
        &'f mut self,
        input: &'f mut TyInput,
        demand: &'f Demand<usize>,
    ) -> SegmMutInputAsync<'a, 'f, 'f, T, R, TyInput>
    where
        TyInput: TrInput<T>,
    {
        SegmMutInputAsync::new(self, input, demand)
    }

    /// Do a memory copy to the target buffer. And the items that are being
    /// memory copied will be treated as moved and will no longer drop. The
    /// result of `least_count()` shall change after calling this function.
    ///
    /// # Safety
    /// - The source buffer should guaraneed that the remaining items will
    ///   drop properly if needed.
    pub unsafe fn move_items_from_buff(
        &mut self,
        source: &[MaybeUninit<T>],
    ) -> usize {
        let dst_size = self.least_count();
        let src_size = source.len();
        let count = cmp::min(dst_size, src_size);
        if count == 0 {
            return 0;
        };
        let dst = self.buffer_[self.offset_..self.offset_ + count].as_ptr()
            as *mut MaybeUninit<T>;
        let src = source[0..count].as_ptr();
        unsafe { ptr::copy_nonoverlapping(src, dst, count) };
        self.offset_ += count;
        count
    }

    pub fn clone_items_from_buff(&mut self, source: &[T]) -> usize
    where
        T: Clone,
    {
        let dst_size = self.least_count();
        let src_size = source.len();
        let count = cmp::min(dst_size, src_size);
        if count == 0 {
            return 0;
        };
        let dst = &mut self.buffer_[self.offset_..self.offset_ + count];
        for (slot, item) in dst.iter_mut().zip(source[..count].iter()) {
            // 目标区是尚未初始化的空闲槽位；`write` 不会像 `clone_from_slice`
            // 那样把旧槽位当作已初始化的 `T` 读取或 drop 掉。
            slot.write(item.clone());
        }
        self.offset_ += count;
        count
    }

    pub fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Option<SegmMut<'f, T, SegmReclaim<'f>>> {
        let c = self.least_count();
        if c == 0usize {
            return Option::None;
        };
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let dst = &mut self.buffer_[self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        let child = SegmMut::new(dst, reclaim);
        Option::Some(child)
    }

    /// Take a slice of the internal buffer lend it to a instance that will
    /// report how many units it actually consumes when drop.
    pub fn take_slice_mut<'f, F, S>(
        &'f mut self,
        length: usize,
        factory: F,
    ) -> Option<S>
    where
        F: FnOnce(&'f mut [MaybeUninit<T>], SegmReclaim<'f>) -> S,
        S: 'f,
    {
        if length >= self.least_count() {
            return Option::None;
        }
        let buf = &mut self.buffer_[self.offset_..self.offset_ + length];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(factory(buf, reclaim))
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// impl Drop for SegmRef and SegmMut
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<'a, T, R> Drop for SegmRef<'a, T, R>
where
    R: TrReclaim,
{
    fn drop(&mut self) {
        let Option::Some(mut r) = self.reclaim_.take() else {
            return;
        };
        r.reclaim(self.offset_);
    }
}

impl<'a, T, R> Drop for SegmMut<'a, T, R>
where
    R: TrReclaim,
{
    fn drop(&mut self) {
        let Option::Some(mut r) = self.reclaim_.take() else {
            return;
        };
        r.reclaim(self.offset_);
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// impl TrBuffSegmRef for SegmRef
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<'a, T, R> TrSegmView for SegmRef<'a, T, R>
where
    R: TrReclaim,
{
    type SlicesIter<'f> = Option<&'f [T]> where Self: 'f, T: 'f;
    type Item = T;

    #[inline]
    fn is_empty(&self) -> bool {
        SegmRef::is_empty(self)
    }

    #[inline]
    fn least_count(&self) -> usize {
        SegmRef::least_count(self)
    }

    #[inline]
    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        SegmRef::iter_slices(self)
    }
}

impl<'b, 's, T, R> TrSegmRef<'s, T> for SegmRef<'b, T, R>
where
    'b: 's,
    R: TrReclaim,
{
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmRef<'f> = Option<SegmRef<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    #[inline]
    fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmRef<'f> {
        SegmRef::take_segm_ref(self, demand)
    }

    #[inline]
    fn first_segm_ref<'f>(
        &'f mut self,
    ) -> Option<SegmRef<'f, T, Self::Reclaim<'f>>> {
        SegmRef::first_segm_ref(self)
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// impl TrBuffSegmMut for SegmMut
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<'a, T, R> TrSegmView for SegmMut<'a, T, R>
where
    R: TrReclaim,
{
    type SlicesIter<'f> = Option<&'f [MaybeUninit<T>]> where Self: 'f, T: 'f;
    type Item = MaybeUninit<T>;

    #[inline]
    fn is_empty(&self) -> bool {
        SegmMut::is_empty(self)
    }

    #[inline]
    fn least_count(&self) -> usize {
        SegmMut::least_count(self)
    }

    #[inline]
    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        SegmMut::iter_slices(self)
    }
}

impl<'b, 's, T, R> TrSegmMut<'s, T> for SegmMut<'b, T, R>
where
    'b: 's,
    R: TrReclaim,
{
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;
    type TakeSegmMut<'f> = Option<SegmMut<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    #[inline]
    fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmMut<'f> {
        SegmMut::take_segm_mut(self, demand)
    }

    #[inline]
    fn first_segm_mut<'f>(
        &'f mut self,
    ) -> Option<SegmMut<'f, T, Self::Reclaim<'f>>> {
        SegmMut::first_segm_mut(self)
    }
}

//== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// expose internal buffer for direct access
//== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

/// 以「手动提交」方式访问 [`SegmRef`] 内部连续切片的只读包装。
///
/// 本类型通过 [`Deref`] 把段中**当前未被消费**的那一段连续内存整体暴露成
/// `&[T]`，调用者可以把它直接交给任何只接受 `&[T]` 的接口（例如
/// `std::io::Write::write`、`copy_from_slice`、校验函数等），再根据接口实际
/// 处理的数量调用 [`commit`](ManualCommitSegmRef::commit)（`T: Copy`）或
/// [`commit_unchecked`](ManualCommitSegmRef::commit_unchecked) 手动提交。
///
/// 与 [`SegmRef`] 自带的 `move_items_to_buff`、`take_segm_ref` 相比，本包装不
/// 要求调用者预先知道要搬移多少，也不要求目标是一段 `MaybeUninit` 缓冲区：
/// 「实际用了多少」由外部接口的返回值决定，**由调用者在拿到结果后告诉段**。
///
/// # 与 [`TrSegmView`] 的区别
///
/// 两个类型都能让调用者看到段内的数据，但契约完全不同：
///
/// | 能力 | [`TrSegmView`] | [`ManualCommitSegmRef`] |
/// | --- | --- | --- |
/// | 数据形态 | `iter_slices()` 逐段返回，可能有多段（如环形缓冲跨末端的两段） | `Deref` 返回**恰好一段**连续切片，因为底层 [`SegmRef`] 本身只含一段 |
/// | 是否消费 | 从不消费，纯观察；`least_count()` 只读 | 提交方法（`commit` / `commit_unchecked`）会立即推进段内 `offset_`，把提交的部分视为已消费 |
/// | 空段表示 | `iter_slices()` 返回 `None` | `Deref` 返回空切片 `&[]`（`Deref` 无法返回 `Option`） |
/// | 适用场景 | 窥视、取多个不连续片段做校验/拼接 | 把连续切片交给外部 API，按实际处理量提交 |
///
/// 简言之：[`TrSegmView`] 是「看」，`ManualCommitSegmRef` 是「看并就地提交」。
/// 需要只读窥视且不改变消费进度时请用 [`TrSegmView::iter_slices`]；需要把切片
/// 直接借给外部接口并让外部接口决定消费量时用本类型。
///
/// # 正确使用方法
///
/// 1. 用 [`SegmRef::into_manual_commit`]（或 [`ManualCommitSegmRef::new`]）包装
///    一个已有的 [`SegmRef`]；此步会按值消耗原段。
/// 2. 通过 `Deref` 读取当前剩余切片。切片借用本包装，而提交方法会按值消耗
///    包装，因此不能把切片跨提交保存。
/// 3. 外部接口返回「实际处理了多少」后，提交这 `n` 个元素：
///    - `T: Copy` 时用安全方法 [`commit`](ManualCommitSegmRef::commit)；
///    - 其他 `T` 用 [`unsafe` 的 `commit_unchecked`](ManualCommitSegmRef::commit_unchecked)，
///      并保证这 `n` 个元素已被移出/丢弃（或确定下游 [`TrReclaim`] 会负责
///      drop）；否则源缓冲不会 drop 它们，造成泄漏。
///
///    两者成功时返回推进后的 [`SegmRef`]，失败则原样返回 `Self` 且不推进。
/// 4. **提交不会立刻回写源缓冲**：和 [`SegmRef`] 一样，累计的消费量在段
///    drop 时才通过 [`TrReclaim::reclaim`] 一次性上报。因此提交之后请
///    继续使用或显式 `drop` 返回的 [`SegmRef`]。
/// 5. `commit(n)` / `commit_unchecked(n)` 只表示「这 `n` 个元素已从源缓冲
///    移出」，之后不能再通过本段读取它们；源缓冲是否复用这些槽位由下层缓冲
///    实现决定。
///
/// # Examples
///
/// ```
/// use core::pin::Pin;
///
/// use abs_buff::buffer::{SegmRef, SegmReclaim};
///
/// let data = [1u8, 2, 3, 4];
/// let mut consumed = 0usize;
/// let segm = SegmRef::new(
///     &data[..],
///     SegmReclaim::new(Pin::new(&mut consumed)),
/// );
///
/// let manual = segm.into_manual_commit();
/// // `Deref` 暴露的是一整段连续切片，可以直接交给外部接口。
/// assert_eq!(&manual[..], &[1, 2, 3, 4]);
///
/// // 外部接口只处理了前 2 个元素，据此提交。
/// let segm = manual
///     .commit(2)
///     .unwrap_or_else(|_| unreachable!("2 <= 4"));
/// assert_eq!(segm.least_count(), 2);
///
/// // 累计消费量在段 drop 时才上报给 `TrReclaim`。
/// drop(segm);
/// assert_eq!(consumed, 2);
/// ```
pub struct ManualCommitSegmRef<'a, T, R>(SegmRef<'a, T, R>)
where
    R: TrReclaim;

/// 以「手动提交」方式访问 [`SegmMut`] 内部连续切片的可写包装。
///
/// 本类型通过 [`Deref`] / [`DerefMut`] 把段中**当前空闲**的那一段连续内存整体
/// 暴露成 `[MaybeUninit<T>]`，调用者可以直接填充它（例如交给
/// `std::io::Read::read`、`read_exact`、`copy_from_slice` 等接口），再根据
/// 实际写入/初始化的数量调用
/// [`commit_unchecked`](ManualCommitSegmMut::commit_unchecked) 手动提交。
///
/// # 与 [`TrSegmView`] 的区别
///
/// 与 [`ManualCommitSegmRef`] 完全对称，差别只在可写：
///
/// | 能力 | [`TrSegmView`] | [`ManualCommitSegmMut`] |
/// | --- | --- | --- |
/// | 数据形态 | `iter_slices()` 返回 `&[MaybeUninit<T>]`，可能有多段 | `Deref` / `DerefMut` 返回**恰好一段**连续空闲切片 |
/// | 是否消费 | 从不消费，纯观察 | [`commit_unchecked`](ManualCommitSegmMut::commit_unchecked) 立即推进段内 `offset_`，把提交的槽位视为已初始化并交给下层 |
/// | 空段表示 | `iter_slices()` 返回 `None` | `Deref` 返回空切片 `&[]` |
/// | 适用场景 | 窥视空闲区、统计可用空间 | 直接写入连续空闲区，按实际写入量提交 |
///
/// # 正确使用方法
///
/// 1. 用 [`SegmMut::into_manual_commit`]（或 [`ManualCommitSegmMut::new`]）包装
///    一个已有的 [`SegmMut`]；此步会按值消耗原段。
/// 2. 通过 `DerefMut` 写入前 `n` 个槽位，`n` 由写入接口的返回值决定。
/// 3. 调用 `unsafe { commit_unchecked(n) }` 提交。**调用者必须保证 `[0, n)`
///    范围内的每个槽位都已真正初始化**。
///
///    本类型**没有安全的 `commit`**：即使 `T: Copy`，`Copy` 也只保证按位
///    复制、不保证内存已初始化；安全代码可以在一个槽位都没写的情况下调用
///    提交，下层随后把它当作已初始化的 `T` 读取，构成未定义行为。因此
///    初始化保证必须由调用者用 `unsafe` 承担，本类型无法在运行时校验。
/// 4. 提交同样不立刻回写源缓冲：累计量在段 drop 时通过 [`TrReclaim::reclaim`]
///    上报。提交之后请继续使用或显式 `drop` 返回的 [`SegmMut`]。
/// 5. 未提交的槽位仍属于空闲区，下一次 `Deref` / `DerefMut` 仍会从同一位置
///    开始暴露它们；若其中已有被写入但未提交的数据，调用者需自行避免重复
///    初始化或泄漏。
///
/// # Examples
///
/// ```
/// use core::{mem::MaybeUninit, pin::Pin};
///
/// use abs_buff::buffer::{SegmMut, SegmReclaim};
///
/// let mut slots = [MaybeUninit::<u8>::uninit(); 4];
/// let mut consumed = 0usize;
/// let segm = SegmMut::new(
///     &mut slots[..],
///     SegmReclaim::new(Pin::new(&mut consumed)),
/// );
///
/// let mut manual = segm.into_manual_commit();
/// // 直接写入连续空闲区，只初始化了前 2 个槽位。
/// manual[0].write(7);
/// manual[1].write(8);
///
/// // SAFETY: 前 2 个槽位已在上方初始化。
/// let segm = unsafe { manual.commit_unchecked(2) }
///     .unwrap_or_else(|_| unreachable!("2 <= 4"));
/// assert_eq!(segm.least_count(), 2);
///
/// drop(segm);
/// assert_eq!(consumed, 2);
/// // SAFETY: 前 2 个槽位已在上方初始化并提交。
/// assert_eq!(unsafe { slots[0].assume_init() }, 7);
/// assert_eq!(unsafe { slots[1].assume_init() }, 8);
/// ```
pub struct ManualCommitSegmMut<'a, T, R>(SegmMut<'a, T, R>)
where
    R: TrReclaim;

impl<'a, T, R> ManualCommitSegmRef<'a, T, R>
where
    R: TrReclaim,
{
    /// 从现有的 [`SegmRef`] 构造只读的手动提交包装。
    ///
    /// 一般不需要直接调用，等价写法是 [`SegmRef::into_manual_commit`]。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::pin::Pin;
    ///
    /// use abs_buff::buffer::{ManualCommitSegmRef, SegmRef, SegmReclaim};
    ///
    /// let data = [1u8, 2];
    /// let mut consumed = 0usize;
    /// let segm = SegmRef::new(
    ///     &data[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// );
    /// let manual = ManualCommitSegmRef::new(segm);
    /// assert_eq!(&manual[..], &[1, 2]);
    /// ```
    pub const fn new(segm: SegmRef<'a, T, R>) -> Self {
        ManualCommitSegmRef(segm)
    }

    /// 提交本次已消费的 `len` 个元素，推进段内消费位置。
    ///
    /// 这是不检查类型是否可安全消费的版本：对所有 `T` 可用，但调用者必须按
    /// `# Safety` 的要求保证这些元素确实已被消费。`T: Copy` 时优先使用安全
    /// 方法 [`commit`](ManualCommitSegmRef::commit)。
    ///
    /// 参数 `len` 相对于当前剩余内容的起点，即 `Deref` 暴露的切片的起始位置。
    /// 成功时返回推进后的 [`SegmRef`]，其 `least_count()` 减少 `len`；失败时
    /// 原样返回 `self`，消费位置保持不变，调用者可以改用更小的 `len` 重试或
    /// 直接 drop。
    ///
    /// 提交只记录进度，不会立即调用 [`TrReclaim::reclaim`]；累计消费量在返回
    /// 的 [`SegmRef`]（或本包装）被 drop 时才上报。
    ///
    /// # Safety
    ///
    /// 当 `len <= self.len()` 时，调用者必须保证 `[0, len)` 的这
    /// `len` 个元素已经按源缓冲的契约处理：对于 `T: !Copy`，必须已经把它们
    /// 移出（例如通过 `ptr::read`）或丢弃，或者确认下游 [`TrReclaim`] 会在
    /// 提交时负责 drop；否则源缓冲不会 drop 它们，造成泄漏。本函数本身不会
    /// 读取或 drop 任何元素。
    ///
    /// 当 `len > self.len()` 时函数返回 `Err(self)` 且不推进，不会
    /// 读取或消费任何元素。
    ///
    /// # Errors
    ///
    /// 当 `len > self.len()`（即超过当前剩余元素数）时返回
    /// `Err(self)`，且不推进消费位置。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::pin::Pin;
    ///
    /// use abs_buff::buffer::{SegmRef, SegmReclaim};
    ///
    /// let data = [1u8, 2, 3];
    /// let mut consumed = 0usize;
    /// let manual = SegmRef::new(
    ///     &data[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// )
    /// .into_manual_commit();
    ///
    /// // SAFETY: 这 3 个 `u8` 是 `Copy`，提交不会留下需要 drop 的元素。
    /// let segm = unsafe { manual.commit_unchecked(3) }
    ///     .unwrap_or_else(|_| unreachable!("3 <= 3"));
    /// assert!(segm.is_empty());
    /// ```
    pub unsafe fn commit_unchecked(mut self, len: usize) -> Result<SegmRef<'a, T, R>, Self> {
        if self.0.buffer_.len() - self.0.offset_ >= len {
            self.0.offset_ += len;
            Result::Ok(self.0)
        } else {
            Result::Err(self)
        }
    }
}

impl<'a, T, R> ManualCommitSegmRef<'a, T, R>
where
    R: TrReclaim,
    T: Copy,
{
    /// 提交本次已消费的 `len` 个元素，推进段内消费位置。
    ///
    /// 本方法只在 `T: Copy` 时可用。`Copy` 类型没有 drop glue，源缓冲在提交后
    /// 不再 drop 这些元素也不会泄漏；`Deref` 暴露的又已经是已初始化的 `&[T]`，
    /// 因此可以安全地读取/复制后提交。
    ///
    /// 参数 `len` 相对于当前剩余内容的起点，即 `Deref` 暴露的切片的起始位置。
    /// 成功时返回推进后的 [`SegmRef`]，其 `least_count()` 减少 `len`；失败时
    /// 原样返回 `self`，消费位置保持不变，调用者可以改用更小的 `len` 重试或
    /// 直接 drop。
    ///
    /// 提交只记录进度，不会立即调用 [`TrReclaim::reclaim`]；累计消费量在返回
    /// 的 [`SegmRef`]（或本包装）被 drop 时才上报。
    ///
    /// # Errors
    ///
    /// 当 `len > self.len()`（即超过当前剩余元素数）时返回
    /// `Err(self)`，且不推进消费位置。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::pin::Pin;
    ///
    /// use abs_buff::buffer::{SegmRef, SegmReclaim};
    ///
    /// let data = [1u8, 2, 3];
    /// let mut consumed = 0usize;
    /// let manual = SegmRef::new(
    ///     &data[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// )
    /// .into_manual_commit();
    ///
    /// let segm = manual
    ///     .commit(3)
    ///     .unwrap_or_else(|_| unreachable!("3 <= 3"));
    /// assert!(segm.is_empty());
    /// ```
    pub fn commit(self, len: usize) -> Result<SegmRef<'a, T, R>, Self> {
        // SAFETY: `T: Copy` 没有 drop glue，提交不会把需要 drop 的元素丢给
        // 源缓冲；`Deref` 暴露的是已初始化的 `&[T]`，也不存在未初始化读取。
        unsafe { self.commit_unchecked(len) }
    }
}

impl<'a, T, R> ManualCommitSegmMut<'a, T, R>
where
    R: TrReclaim,
{
    /// 从现有的 [`SegmMut`] 构造可写的手动提交包装。
    ///
    /// 一般不需要直接调用，等价写法是 [`SegmMut::into_manual_commit`]。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::{mem::MaybeUninit, pin::Pin};
    ///
    /// use abs_buff::buffer::{ManualCommitSegmMut, SegmMut, SegmReclaim};
    ///
    /// let mut slots = [MaybeUninit::<u8>::uninit(); 2];
    /// let mut consumed = 0usize;
    /// let segm = SegmMut::new(
    ///     &mut slots[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// );
    /// let manual = ManualCommitSegmMut::new(segm);
    /// assert_eq!(manual.len(), 2);
    /// ```
    pub const fn new(segm: SegmMut<'a, T, R>) -> Self {
        ManualCommitSegmMut(segm)
    }

    /// 提交本次已初始化的 `len` 个槽位，推进段内空闲位置。
    ///
    /// 本方法没有安全版本：即使 `T: Copy`，`MaybeUninit<T>` 的初始化状态也
    /// 无法由类型系统校验，安全代码可以在一个槽位都没写的情况下调用提交，
    /// 导致下层读取未初始化内存。因此初始化保证必须由调用者用 `unsafe` 承担。
    ///
    /// 参数 `len` 相对于当前空闲区的起点，即 `DerefMut` 暴露的切片的起始位置。
    /// 成功时返回推进后的 [`SegmMut`]，其 `least_count()` 减少 `len`；失败时
    /// 原样返回 `self`，空闲位置保持不变，调用者可以改用更小的 `len` 重试或
    /// 直接 drop。
    ///
    /// 提交只记录进度，不会立即调用 [`TrReclaim::reclaim`]；累计量在返回的
    /// [`SegmMut`]（或本包装）被 drop 时才上报。
    ///
    /// # Safety
    ///
    /// 当 `len <= self.len()` 时，调用者必须保证 `[0, len)` 范围内的
    /// 每个槽位都已真正初始化。下层会把提交的槽位当作已初始化的 `T` 读取；
    /// 提交未初始化槽位属于违反 `MaybeUninit` 契约，会导致未定义行为。本类型
    /// 不会在运行时校验初始化状态。
    ///
    /// 当 `len > self.len()` 时函数返回 `Err(self)` 且不推进，不会
    /// 读取任何槽位。
    ///
    /// # Errors
    ///
    /// 当 `len > self.len()`（即超过当前空闲槽位数）时返回
    /// `Err(self)`，且不推进空闲位置。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::{mem::MaybeUninit, pin::Pin};
    ///
    /// use abs_buff::buffer::{SegmMut, SegmReclaim};
    ///
    /// let mut slots = [MaybeUninit::<u8>::uninit(); 3];
    /// let mut consumed = 0usize;
    /// let mut manual = SegmMut::new(
    ///     &mut slots[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// )
    /// .into_manual_commit();
    ///
    /// manual[0].write(b'a');
    /// manual[1].write(b'b');
    ///
    /// // SAFETY: 前 2 个槽位已在上方初始化。
    /// let segm = unsafe { manual.commit_unchecked(2) }
    ///     .unwrap_or_else(|_| unreachable!("2 <= 3"));
    /// assert_eq!(segm.least_count(), 1);
    /// ```
    pub unsafe fn commit_unchecked(mut self, len: usize) -> Result<SegmMut<'a, T, R>, Self> {
        if self.0.buffer_.len() - self.0.offset_ >= len {
            self.0.offset_ += len;
            Result::Ok(self.0)
        } else {
            Result::Err(self)
        }
    }
}

impl<'a, T, R> Deref for ManualCommitSegmRef<'a, T, R>
where
    R: TrReclaim,
{
    type Target = [T];

    /// 返回段中当前未被消费的连续切片。
    ///
    /// 空段返回空切片（而不是 [`Option::None`]，与
    /// [`TrSegmView::iter_slices`] 不同）。切片借用本包装，提交方法会消耗
    /// 包装，因此不存在提交后仍能使用旧切片的时机。
    fn deref(&self) -> &Self::Target {
        &self.0.buffer_[self.0.offset_..]
    }
}

impl<'a, T, R> Deref for ManualCommitSegmMut<'a, T, R>
where
    R: TrReclaim,
{
    type Target = [MaybeUninit<T>];

    /// 返回段中当前空闲的连续切片。
    ///
    /// 空段返回空切片（而不是 [`Option::None`]，与
    /// [`TrSegmView::iter_slices`] 不同）。
    fn deref(&self) -> &Self::Target {
        &self.0.buffer_[self.0.offset_..]
    }
}

impl<'a, T, R> DerefMut for ManualCommitSegmMut<'a, T, R>
where
    R: TrReclaim,
{
    /// 以 `&mut [MaybeUninit<T>]` 暴露当前空闲的连续切片，供调用者就地写入。
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0.buffer_[self.0.offset_..]
    }
}

//== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// Convert SegmRef/SegmMut to CommittableSliceRef/Mut
//== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<'a, T, R> SegmRef<'a, T, R>
where
    R: TrReclaim,
{
    /// 把本段转换为只读的手动提交包装 [`ManualCommitSegmRef`]。
    ///
    /// 转换按值消耗 `self`：转换后原 [`SegmRef`] 不再可用，消费进度改由包装
    /// 的 [`commit`](ManualCommitSegmRef::commit)（`T: Copy`）或
    /// [`commit_unchecked`](ManualCommitSegmRef::commit_unchecked) 推进。若只是
    /// 想观察数据而不改变消费进度，请改用 [`TrSegmView::iter_slices`]。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::pin::Pin;
    ///
    /// use abs_buff::buffer::{SegmRef, SegmReclaim};
    ///
    /// let data = [1u8, 2, 3];
    /// let mut consumed = 0usize;
    /// let manual = SegmRef::new(
    ///     &data[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// )
    /// .into_manual_commit();
    ///
    /// assert_eq!(&manual[..], &[1, 2, 3]);
    /// ```
    pub fn into_manual_commit(self) -> ManualCommitSegmRef<'a, T, R> {
        ManualCommitSegmRef::new(self)
    }
}

impl<'a, T, R> SegmMut<'a, T, R>
where
    R: TrReclaim,
{
    /// 把本段转换为可写的手动提交包装 [`ManualCommitSegmMut`]。
    ///
    /// 转换按值消耗 `self`：转换后原 [`SegmMut`] 不再可用，空闲区进度改由包装
    /// 的 [`commit_unchecked`](ManualCommitSegmMut::commit_unchecked) 推进。
    ///
    /// # Examples
    ///
    /// ```
    /// use core::{mem::MaybeUninit, pin::Pin};
    ///
    /// use abs_buff::buffer::{SegmMut, SegmReclaim};
    ///
    /// let mut slots = [MaybeUninit::<u8>::uninit(); 3];
    /// let mut consumed = 0usize;
    /// let manual = SegmMut::new(
    ///     &mut slots[..],
    ///     SegmReclaim::new(Pin::new(&mut consumed)),
    /// )
    /// .into_manual_commit();
    ///
    /// assert_eq!(manual.len(), 3);
    /// ```
    pub fn into_manual_commit(self) -> ManualCommitSegmMut<'a, T, R> {
        ManualCommitSegmMut(self)
    }
}


#[gen_may_cancel_future(SegmRefOutput, pub, new(pub(crate)))]
async fn segm_ref_output_async_<'a, 'f, TyData, TyRecl, TyOut, TyTok>(
    segm: &'f mut SegmRef<'a, TyData, TyRecl>,
    output: &'f mut TyOut,
    demand: &'f Demand<usize>,
    cancel: TyTok,
) -> SomeOf<usize, <TyOut as TrOutput<TyData>>::Err>
where
    'a: 'f,
    TyRecl: TrReclaim,
    TyOut: TrOutput<TyData>,
    TyTok: TrCancellationToken,
{
    let buff = &segm.buffer_[segm.offset_..];
    let size = buff.len();
    let Option::Some(compromised) = demand.compromise(&Demand::no_more_than(size))
    else {
        return SomeOf::new_left(0usize);
    };
    let Option::Some(max) = compromised.max() else {
        unreachable!()
    };
    debug_assert!(max <= size);
    let mut c = 0usize;
    loop {
        if c >= max {
            return SomeOf::new_left(c);
        };
        let remaining = size - c;
        let take = core::cmp::min(remaining, max - c);
        let buff = &buff[c..];
        let source = {
            let p = buff.as_ptr() as *const _ as *const MaybeUninit<TyData>;
            unsafe { slice::from_raw_parts(p, take) }
        };
        let x = output
            .write_async(source)
            .may_cancel_with(cancel.child_token())
            .await;
        if let Option::Some(cc) = x.as_ref().pick_left() {
            assert!(*cc > 0 || x.contains_right());
            segm.offset_ += *cc;
            c += cc;
        };
        if let Option::Some(err) = x.pick_right() {
            return SomeOf::new_both(c, err);
        };
        if core::hint::black_box(false) {
            // this is just to please the compiler, will never enter.
            // However, if it did enter, we have to know.
            assert!(c > 0usize);
            break;
        }
    }
    SomeOf::new_left(c)
}

#[gen_may_cancel_future(SegmMutInput, pub, new(pub(crate)))]
async fn segm_mut_input_async_<'a, 'f, TyData, TyRecl, TyInput, TyTok>(
    segm: &'f mut SegmMut<'a, TyData, TyRecl>,
    input: &'f mut TyInput,
    demand: &'f Demand<usize>,
    cancel: TyTok,
) -> SomeOf<usize, <TyInput as TrInput<TyData>>::Err>
where
    'a: 'f,
    TyRecl: TrReclaim,
    TyInput: TrInput<TyData>,
    TyTok: TrCancellationToken,
{
    let buff = &mut segm.buffer_[segm.offset_..];
    let size = buff.len();
    let available = Demand::no_more_than(size);
    let Option::Some(compromised) = demand.compromise(&available) else {
        return SomeOf::new_left(0usize);
    };
    let Option::Some(max) = compromised.max() else {
        unreachable!()
    };
    debug_assert!(max <= size);
    let mut c = 0usize;
    loop {
        if c >= max {
            return SomeOf::new_left(c);
        };
        let remaining = size - c;
        let take = core::cmp::min(remaining, max - c);
        let buff = &mut buff[c..];
        let target = {
            let p = buff.as_mut_ptr();
            unsafe { slice::from_raw_parts_mut(p, take) }
        };
        let x = input
            .read_async(target)
            .may_cancel_with(cancel.child_token())
            .await;
        if let Option::Some(cc) = x.as_ref().pick_left() {
            assert!(*cc > 0 || x.contains_right());
            segm.offset_ += *cc;
            c += cc;
        };
        if let Option::Some(err) = x.pick_right() {
            return SomeOf::new_both(c, err);
        };
        if core::hint::black_box(false) {
            // this is just to please the compiler, will never enter.
            // However, if it did enter, we have to know.
            assert!(c > 0usize);
            break;
        }
    }
    SomeOf::new_left(c)
}

#[gen_may_cancel_future(SegmMutMoveItemsFromInput, pub, new(pub(crate)))]
async fn segm_mut_move_items_from_input_async_<'a, 'f, TySegm, TyData, TyInput, TyTok>(
    segm: &'f mut TySegm,
    input: &'f mut TyInput,
    cancel: TyTok,
) -> SomeOf<usize, <TyInput as TrInput<TyData>>::Err>
where
    'a: 'f,
    TySegm: TrSegmMut<'a, TyData>,
    TyData: 'static,
    TyInput: TrInput<TyData>,
    TyTok: TrCancellationToken,
{
    // 空需求（`less_than(0)`）不允许任何数量：它的 `min()` / `max()` 都是 `None`，
    // 若按下面的 `unwrap_or` 缺省解释会变成"至少 1 个、无上界"并照常搬移。
    // 这里显式尊重"空集"语义，一个都不搬。
    if segm.is_empty() {
        return SomeOf::new_left(0usize);
    }
    let mut c = 0usize;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let Option::Some(mut child_segm) = segm.first_segm_mut() else {
            break;
        };
        let move_demand = Demand::no_more_than(child_segm.least_count());
        let mv_res = child_segm
            .move_items_from_input_async(input, &move_demand)
            .may_cancel_with(cancel.child_token())
            .await;
        if let Option::Some(moved) = mv_res.as_ref().pick_left() {
            assert!(*moved > 0 || mv_res.contains_right());
            c += moved;
        }
        let Option::Some(err) = mv_res.pick_right() else {
            continue
        };
        if err.err_tag().should_terminate() {
            if c > 0 {
                return SomeOf::new_both(c, err);
            } else {
                return SomeOf::new_right(err);
            }
        }
    }
    SomeOf::new_left(c)
}

#[gen_may_cancel_future(SegmRefMoveItemsIntoOutput, pub, new(pub(crate)))]
async fn segm_ref_move_items_into_output_async_<'a, 'f, TySegm, TyData, TyOutput, TyTok>(
    segm: &'f mut TySegm,
    output: &'f mut TyOutput,
    cancel: TyTok,
) -> SomeOf<usize, <TyOutput as TrOutput<TyData>>::Err>
where
    'a: 'f,
    TySegm: TrSegmRef<'a, TyData>,
    TyData: 'static,
    TyOutput: TrOutput<TyData>,
    TyTok: TrCancellationToken,
{
    // 同 `segm_mut_move_items_from_input_async_`：空需求一个都不搬。
    if segm.is_empty() {
        return SomeOf::new_left(0usize);
    }
    let mut c = 0usize;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let Option::Some(mut child_segm) = segm.first_segm_ref() else {
            break;
        };
        let move_demand = Demand::no_more_than(child_segm.least_count());
        let mv_res = child_segm
            .move_items_to_output_async(output, &move_demand)
            .may_cancel_with(cancel.child_token())
            .await;
        if let Option::Some(moved) = mv_res.as_ref().pick_left() {
            assert!(*moved > 0 || mv_res.contains_right());
            c += moved;
        }
        let Option::Some(err) = mv_res.pick_right() else {
            continue
        };
        if err.err_tag().should_terminate() {
            if c > 0 {
                return SomeOf::new_both(c, err);
            } else {
                return SomeOf::new_right(err);
            }
        }
    }
    SomeOf::new_left(c)
}

#[cfg(test)]
mod tests_ {
    use std::{
        string::String,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        vec,
        vec::Vec,
    };

    use super::*;

    /// Fill `dst` (of MaybeUninit) with the values consumed from `segm`, moving
    /// them out of the segment.
    fn move_all<T, R>(
        segm: &mut SegmRef<'_, T, R>,
        dst: &mut [MaybeUninit<T>],
    ) -> usize
    where
        R: TrReclaim,
    {
        unsafe { segm.move_items_to_buff(dst) }
    }

    fn read_init<T: Copy>(dst: &[MaybeUninit<T>]) -> Vec<T> {
        dst.iter()
            .map(|m| unsafe { m.assume_init_read() })
            .collect()
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // SegmRef: borrow → consume → the next borrow is exactly the next content
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    #[test]
    fn segm_ref_take_consume_next_is_next() {
        const LEN: usize = 64;
        let mut data: Vec<usize> = (0..LEN).collect();
        let mut consumed = 0usize;
        let mut segm = SegmRef::new(
            data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        // 1st borrow: exactly 10 items, starting at the beginning.
        {
            let mut child = segm
                .take_segm_ref(&Demand::no_more_than(10))
                .expect("first take must succeed");
            assert_eq!(child.least_count(), 10);
            let slice = child.iter_slices().expect("child must not be empty");
            assert_eq!(slice.len(), 10);
            for (i, &v) in slice.iter().enumerate() {
                assert_eq!(v, i);
            }
            let mut dst = [MaybeUninit::<usize>::uninit(); 10];
            let n = move_all(&mut child, &mut dst);
            assert_eq!(n, 10);
            assert_eq!(child.least_count(), 0);
            assert_eq!(read_init(&dst), (0..10).collect::<Vec<_>>());
        }
        // The parent consumed exactly the first 10; nothing is reclaimed to the
        // outside until the parent itself drops (verified by the final `consumed`
        // total at the end of this test — it equals exactly the sum of the
        // consumed parts, so no early reclaim happened).
        assert_eq!(segm.least_count(), LEN - 10);
        let rest = segm.iter_slices().expect("non-empty");
        assert_eq!(rest[0], 10, "iter_slices must skip the consumed part");

        // 2nd borrow: the demand exceeds what remains, so the child is exactly
        // the rest — which is the next content to consume.
        {
            let mut child = segm
                .take_segm_ref(&Demand::no_more_than(LEN))
                .expect("second take must succeed");
            assert_eq!(child.least_count(), LEN - 10);
            let slice = child.iter_slices().expect("non-empty");
            for (i, &v) in slice.iter().enumerate() {
                assert_eq!(
                    v,
                    i + 10,
                    "next borrow must start right after the consumed part"
                );
            }
            let mut dst = [MaybeUninit::<usize>::uninit(); 20];
            let n = move_all(&mut child, &mut dst);
            assert_eq!(n, 20);
            assert_eq!(read_init(&dst), (10..30).collect::<Vec<_>>());
        }
        assert_eq!(segm.least_count(), LEN - 30);

        // 3rd borrow: only peek, do not consume.
        {
            let child = segm
                .take_segm_ref(&Demand::no_more_than(LEN))
                .expect("third take must succeed");
            assert_eq!(child.least_count(), LEN - 30);
            let slice = child.iter_slices().expect("non-empty");
            for (i, &v) in slice.iter().enumerate() {
                assert_eq!(v, i + 30);
            }
        }
        assert_eq!(segm.least_count(), LEN - 30);

        // Dropping the parent reports the whole consumed amount to the reclaimer.
        drop(segm);
        assert_eq!(consumed, 30);
    }

    #[test]
    fn segm_ref_first_segm_ref_consume_next_is_next() {
        const LEN: usize = 24;
        let mut data: Vec<u32> = (0..LEN as u32).collect();
        let mut consumed = 0usize;
        let mut segm = SegmRef::new(
            data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        // Round 1: first_segm_ref borrows everything that is left; consume 16.
        {
            let mut child = segm.first_segm_ref().unwrap();
            assert_eq!(child.least_count(), LEN);
            let mut dst = [MaybeUninit::<u32>::uninit(); 16];
            let n = move_all(&mut child, &mut dst);
            assert_eq!(n, 16);
            // The child itself still shows the remaining data as the next content.
            assert_eq!(child.least_count(), LEN - 16);
            let slice = child.iter_slices().expect("non-empty");
            for (i, &v) in slice.iter().enumerate() {
                assert_eq!(v, (i + 16) as u32);
            }
        }
        assert_eq!(segm.least_count(), LEN - 16);

        // Round 2: the rest.
        {
            let mut child = segm.first_segm_ref().unwrap();
            assert_eq!(child.least_count(), LEN - 16);
            let mut dst = [MaybeUninit::<u32>::uninit(); 16];
            let n = move_all(&mut child, &mut dst);
            assert_eq!(n, LEN - 16);
            assert_eq!(child.least_count(), 0);
        }
        assert_eq!(segm.least_count(), 0);
        assert!(segm.is_empty());
        assert!(
            segm.iter_slices().is_none(),
            "no unconsumed items -> no slices"
        );

        drop(segm);
        assert_eq!(consumed, LEN);
    }

    #[test]
    fn segm_ref_move_items_to_segm_transfers_in_order() {
        const LEN: usize = 40;
        let mut src_data: Vec<u64> = (0..LEN as u64).collect();
        let mut src_consumed = 0usize;
        let mut dst1_data = [MaybeUninit::<u64>::uninit(); 16];
        let mut dst1_consumed = 0usize;
        let mut dst2_data = [MaybeUninit::<u64>::uninit(); 16];
        let mut dst2_consumed = 0usize;

        let mut src = SegmRef::new(
            src_data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut src_consumed)),
        );

        // Move as much as the first destination can take: 16 of 40.
        let mut dst1 = SegmMut::new(
            &mut dst1_data[..],
            SegmReclaim::new(Pin::new(&mut dst1_consumed)),
        );
        {
            let mut src_child = src.first_segm_ref().unwrap();
            let mut dst_child = dst1.first_segm_mut().unwrap();
            let n = src_child.move_items_to_segm(&mut dst_child);
            assert_eq!(n, 16);
            assert_eq!(src_child.least_count(), LEN - 16);
            assert_eq!(dst_child.least_count(), 0);
        }
        assert_eq!(src.least_count(), LEN - 16);
        assert_eq!(dst1.least_count(), 0);

        // The next move picks up right after the first 16 items.
        let mut dst2 = SegmMut::new(
            &mut dst2_data[..],
            SegmReclaim::new(Pin::new(&mut dst2_consumed)),
        );
        {
            let mut src_child = src.first_segm_ref().unwrap();
            let mut dst_child = dst2.first_segm_mut().unwrap();
            let n = src_child.move_items_to_segm(&mut dst_child);
            assert_eq!(n, 16);
            assert_eq!(src_child.least_count(), LEN - 32);
        }
        assert_eq!(src.least_count(), LEN - 32);

        drop(src);
        drop(dst1);
        drop(dst2);
        assert_eq!(
            read_init(&dst1_data),
            (0..16).collect::<Vec<_>>(),
            "dst1 holds src[0..16]"
        );
        assert_eq!(
            read_init(&dst2_data),
            (16..32).collect::<Vec<_>>(),
            "dst2 holds src[16..32]"
        );
        assert_eq!(src_consumed, 32);
        assert_eq!(dst1_consumed, 16);
        assert_eq!(dst2_consumed, 16);
    }

    #[test]
    fn segm_ref_move_items_from_segm_into_mut() {
        let mut src_data = [7usize, 8, 9, 10];
        let mut src_consumed = 0usize;
        let mut dst_data = [MaybeUninit::<usize>::uninit(); 4];
        let mut dst_consumed = 0usize;

        let mut src = SegmRef::new(
            src_data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut src_consumed)),
        );
        let mut dst = SegmMut::new(
            &mut dst_data[..],
            SegmReclaim::new(Pin::new(&mut dst_consumed)),
        );

        {
            let mut src_child = src.first_segm_ref().unwrap();
            let mut dst_child = dst.first_segm_mut().unwrap();
            let n = dst_child.move_items_from_segm(&mut src_child);
            assert_eq!(n, 4);
            assert_eq!(src_child.least_count(), 0);
            assert_eq!(dst_child.least_count(), 0);
        }
        drop(src);
        drop(dst);
        assert_eq!(read_init(&dst_data), vec![7, 8, 9, 10]);
        assert_eq!(src_consumed, 4);
        assert_eq!(dst_consumed, 4);
    }

    #[test]
    fn segm_ref_clone_items_keeps_source_position() {
        const LEN: usize = 24;
        let mut src_data: Vec<usize> = (0..LEN).collect();
        let mut src_consumed = 0usize;
        let mut dst_data = [MaybeUninit::<usize>::uninit(); 12];
        let mut dst_consumed = 0usize;

        let mut src = SegmRef::new(
            src_data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut src_consumed)),
        );
        let mut dst = SegmMut::new(
            &mut dst_data[..],
            SegmReclaim::new(Pin::new(&mut dst_consumed)),
        );

        // Cloning does NOT advance the source; the first 8 items land in dst.
        {
            let src_child = src.first_segm_ref().unwrap();
            let mut dst_child = dst
                .take_segm_mut(&Demand::no_more_than(8))
                .expect("dst take must succeed");
            let n = src_child.clone_items_to_segm(&mut dst_child);
            assert_eq!(n, 8);
            assert_eq!(
                src_child.least_count(),
                LEN,
                "cloning must not consume the source"
            );
        }
        assert_eq!(src.least_count(), LEN);
        assert_eq!(dst.least_count(), 12 - 8);

        // Clone again: the same source content fills the remaining dst slots.
        {
            let src_child = src.first_segm_ref().unwrap();
            let mut dst_child = dst
                .take_segm_mut(&Demand::no_more_than(8))
                .expect("dst take must succeed");
            let n = src_child.clone_items_to_segm(&mut dst_child);
            assert_eq!(n, 4);
        }
        assert_eq!(src.least_count(), LEN);
        assert_eq!(dst.least_count(), 0);

        let mut expected: Vec<usize> = (0..8).collect();
        expected.extend(0..4);
        drop(src);
        drop(dst);
        assert_eq!(read_init(&dst_data), expected);
        assert_eq!(
            src_consumed, 0,
            "cloning must never reclaim from the source"
        );
        assert_eq!(dst_consumed, 12);
    }

    #[test]
    fn segm_ref_clone_items_to_buff() {
        let mut data = [10usize, 20, 30, 40];
        let mut consumed = 0usize;
        let segm = SegmRef::new(
            data.as_mut_slice(),
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        let mut dst = [MaybeUninit::<usize>::uninit(); 4];
        let n = unsafe { segm.clone_items_to_buff(&mut dst) };
        assert_eq!(n, 4);
        assert_eq!(segm.least_count(), 4, "clone leaves the source untouched");
        assert_eq!(read_init(&dst), vec![10, 20, 30, 40]);

        drop(segm);
        assert_eq!(consumed, 0);
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // SegmMut: borrow → write → the next borrow is exactly the next free part
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    #[test]
    fn segm_mut_take_write_next_is_next() {
        const LEN: usize = 32;
        let mut storage = [MaybeUninit::<u64>::uninit(); LEN];
        let mut consumed = 0usize;

        let mut segm = SegmMut::new(
            &mut storage[..],
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        // 1st borrow: 8 slots; receive 8 items.
        let src1: Vec<MaybeUninit<u64>> =
            (0..8).map(MaybeUninit::new).collect();
        {
            let mut child = segm
                .take_segm_mut(&Demand::no_more_than(8))
                .expect("first take must succeed");
            assert_eq!(child.least_count(), 8);
            let n = unsafe { child.move_items_from_buff(&src1) };
            assert_eq!(n, 8);
            assert_eq!(child.least_count(), 0);
        }
        assert_eq!(segm.least_count(), LEN - 8);

        // 2nd borrow: demand exceeds what is left → the child is exactly the
        // remaining free space, which starts right after the first 8 items.
        let src2: Vec<MaybeUninit<u64>> =
            (10..20).map(MaybeUninit::new).collect();
        {
            let mut child = segm
                .take_segm_mut(&Demand::no_more_than(LEN))
                .expect("second take must succeed");
            assert_eq!(child.least_count(), LEN - 8);
            let n = unsafe { child.move_items_from_buff(&src2) };
            assert_eq!(n, 10);
        }
        assert_eq!(segm.least_count(), LEN - 18);

        drop(segm);
        // The two borrows wrote into storage in order: [0..8) then [8..18).
        assert_eq!(read_init(&storage[..8]), (0..8).collect::<Vec<_>>());
        assert_eq!(read_init(&storage[8..18]), (10..20).collect::<Vec<_>>());
        assert_eq!(consumed, 18);
    }

    #[test]
    fn segm_mut_first_segm_mut_write_next_is_next() {
        const LEN: usize = 16;
        let mut storage = [MaybeUninit::<u8>::uninit(); LEN];
        let mut consumed = 0usize;

        let mut segm = SegmMut::new(
            &mut storage[..],
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        // Round 1: receive 6 items.
        let src1: Vec<MaybeUninit<u8>> =
            (1..=6).map(MaybeUninit::new).collect();
        {
            let mut child = segm.first_segm_mut().unwrap();
            let n = unsafe { child.move_items_from_buff(&src1) };
            assert_eq!(n, 6);
            // The child's own view now starts at slot 6.
            let slots = child.iter_slices_mut().expect("non-empty");
            assert_eq!(slots.len(), LEN - 6);
        }
        assert_eq!(segm.least_count(), LEN - 6);

        // Round 2: the rest.
        let src2: Vec<MaybeUninit<u8>> =
            (7..=16).map(MaybeUninit::new).collect();
        {
            let mut child = segm.first_segm_mut().unwrap();
            let n = unsafe { child.move_items_from_buff(&src2) };
            assert_eq!(n, 10);
            assert_eq!(child.least_count(), 0);
        }
        assert_eq!(segm.least_count(), 0);
        assert!(segm.is_empty());
        assert!(
            segm.iter_slices_mut().is_none(),
            "no free space -> no slices"
        );

        drop(segm);
        assert_eq!(read_init(&storage), (1..=16).collect::<Vec<_>>());
        assert_eq!(consumed, LEN);
    }

    #[test]
    fn segm_mut_clone_items_from_buff() {
        const LEN: usize = 16;
        let mut storage = [MaybeUninit::<usize>::uninit(); LEN];
        let mut consumed = 0usize;

        let mut segm = SegmMut::new(
            &mut storage[..],
            SegmReclaim::new(Pin::new(&mut consumed)),
        );

        {
            let mut child = segm
                .take_segm_mut(&Demand::no_more_than(8))
                .expect("take must succeed");
            let n = child.clone_items_from_buff(&[1usize, 2, 3, 4, 5]);
            assert_eq!(n, 5);
            assert_eq!(child.least_count(), 8 - 5);
        }
        assert_eq!(segm.least_count(), LEN - 5);

        drop(segm);
        assert_eq!(read_init(&storage[..5]), vec![1, 2, 3, 4, 5]);
        assert_eq!(consumed, 5);
    }

    /// 验证 `clone_items_from_buff` 对非 `Copy` 元素只初始化空闲槽位，不把旧槽位
    /// 当作已初始化的 `T` 读取或 drop。
    /// - 手段：把三个 `String` 克隆进四个 `MaybeUninit<String>` 槽位，再取出比较。
    /// - 判断：写入数量、消费计数与三个字符串内容都正确。
    ///
    /// Validate that `clone_items_from_buff` only initializes free slots for
    /// non-`Copy` elements instead of treating stale slots as initialized `T`.
    /// - Means: clone three `String` values into four `MaybeUninit<String>`
    ///   slots, then read the initialized prefix back.
    /// - Criteria: the written count, consumed count, and all three strings
    ///   match the source.
    #[test]
    fn segm_mut_clone_items_from_buff_non_copy() {
        let mut storage: [MaybeUninit<String>; 4] =
            [const { MaybeUninit::uninit() }; 4];
        let mut consumed = 0usize;
        let mut segm = SegmMut::new(
            &mut storage[..],
            SegmReclaim::new(Pin::new(&mut consumed)),
        );
        let source = vec![
            String::from("a"),
            String::from("bc"),
            String::from("def"),
        ];
        let n = segm.clone_items_from_buff(&source);
        assert_eq!(n, 3);
        drop(segm);
        assert_eq!(consumed, 3);
        let got: Vec<String> = storage[..3]
            .iter()
            .map(|slot| {
                // SAFETY: `clone_items_from_buff` 已把前三个槽位初始化为 String。
                unsafe { slot.assume_init_read() }
            })
            .collect();
        assert_eq!(got, source);
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Reclaim behavior
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    #[test]
    fn segm_reclaim_reports_amount_before_consumption() {
        let mut counter = 0usize;
        let mut r = SegmReclaim::new(Pin::new(&mut counter));
        assert_eq!(
            r.reclaim(3),
            0,
            "returns the amount before the consumption"
        );
        assert_eq!(r.reclaim(4), 3);
        assert_eq!(counter, 7);
    }

    #[test]
    fn segm_reclaim_reclaimed_only_on_drop() {
        let mut data = [1u8, 2, 3, 4];
        let mut consumed = 0usize;
        {
            let mut segm = SegmRef::new(
                data.as_mut_slice(),
                SegmReclaim::new(Pin::new(&mut consumed)),
            );
            {
                let mut child = segm
                    .take_segm_ref(&Demand::no_more_than(2))
                    .expect("take must succeed");
                let mut dst = [MaybeUninit::<u8>::uninit(); 2];
                let n = move_all(&mut child, &mut dst);
                assert_eq!(n, 2);
            }
            // The segment accounted for the consumption internally; the outside
            // counter only changes when the segment itself drops (checked after
            // the scope ends, via the exact final total).
            assert_eq!(segm.least_count(), 2);
        }
        assert_eq!(consumed, 2);
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // ManualCommitSegmRef / ManualCommitSegmMut
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// 以原子计数记录 `TrReclaim::reclaim` 的测试用回收器。
    ///
    /// 使用原子计数而不是 `SegmReclaim` + `&mut usize`，是为了在段仍然存活时
    /// 也能读取累计回收量，从而验证「`commit` 只推进进度、drop 时才回收」。
    ///
    /// A test reclaimer that records `TrReclaim::reclaim` into an atomic
    /// counter, so the total stays observable while the segment is alive.
    #[derive(Clone)]
    struct CountingReclaim_(Arc<AtomicUsize>);

    impl CountingReclaim_ {
        fn new_() -> Self {
            CountingReclaim_(Arc::new(AtomicUsize::new(0)))
        }

        fn total_(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    impl TrReclaim for CountingReclaim_ {
        fn reclaim(&mut self, amount: usize) -> usize {
            self.0.fetch_add(amount, Ordering::SeqCst)
        }
    }

    /// 断言 `commit` 成功并取出推进后的段。
    ///
    /// `commit` 的 `Ok` 与 `Err` 是不同类型，且包装没有实现 `Debug`，因此不能
    /// 使用 `expect` / `unwrap`；这里用 `match` 表达「必须成功」。
    ///
    /// Asserts that `commit` succeeds and returns the advanced segment.
    fn expect_commit_ok_<X, E>(res: Result<X, E>) -> X {
        match res {
            Result::Ok(x) => x,
            Result::Err(_) => panic!("commit should succeed"),
        }
    }

    /// 测试 `ManualCommitSegmRef` 暴露完整剩余切片，并只在 `commit` 时推进
    /// 消费位置、在段 drop 时才回写外部计数器。
    ///
    /// Tests that `ManualCommitSegmRef` exposes the whole remaining slice,
    /// advances the consumption position only on `commit`, and reports the
    /// total to the outside counter only when the segment is dropped.
    ///
    /// - 手段：构造 8 个 `u32` 的 `SegmRef`，转成手动提交包装后先 `Deref`
    ///   读取全部内容；`commit(3)` 后再转成包装读取剩余内容；最后提交剩余 5 个。
    /// - 判断：两次 `Deref` 的结果分别为 `[0..8)` 与 `[3..8)`；`least_count()`
    ///   依次为 8、5、0；第一次 `commit` 后原子回收计数仍为 0（尚未 drop），
    ///   最终 drop 后为 8。
    #[test]
    fn manual_commit_segm_ref_exposes_and_commits() {
        const LEN: usize = 8;
        let data: Vec<u32> = (0..LEN as u32).collect();
        let counter = CountingReclaim_::new_();
        let segm = SegmRef::new(&data[..], counter.clone());

        let manual = segm.into_manual_commit();
        assert_eq!(manual.len(), LEN);
        assert_eq!(&manual[..], &data[..]);

        let segm = expect_commit_ok_(manual.commit(3));
        assert_eq!(segm.least_count(), LEN - 3);
        assert_eq!(
            counter.total_(),
            0,
            "commit must not reclaim before the segment is dropped"
        );

        let manual = segm.into_manual_commit();
        assert_eq!(
            &manual[..],
            &data[3..],
            "the next view must start right after the committed part"
        );

        let segm = expect_commit_ok_(manual.commit(LEN - 3));
        assert_eq!(segm.least_count(), 0);
        assert!(segm.is_empty());

        drop(segm);
        assert_eq!(counter.total_(), LEN);
    }

    /// 测试 `ManualCommitSegmRef::commit` 拒绝超过剩余量的提交，且失败后段
    /// 保持原消费位置。
    ///
    /// Tests that `ManualCommitSegmRef::commit` rejects a length larger than
    /// the remaining count and keeps the segment position unchanged.
    ///
    /// - 手段：4 个元素的段转成包装后，直接 `commit(5)`。
    /// - 判断：返回 `Err`，其包装仍暴露完整的 4 个元素、`len() == 4`；drop 后
    ///   外部 `consumed == 0`（没有发生任何消费）。
    #[test]
    fn manual_commit_segm_ref_commit_beyond_remaining_is_rejected() {
        const LEN: usize = 4;
        let data = [1u8, 2, 3, 4];
        let mut consumed = 0usize;
        let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let manual = segm.into_manual_commit();
        let manual = match manual.commit(LEN + 1) {
            Result::Ok(_) => panic!("commit beyond the remaining count must fail"),
            Result::Err(this) => this,
        };
        assert_eq!(manual.len(), LEN);
        assert_eq!(&manual[..], &data[..]);

        drop(manual);
        assert_eq!(consumed, 0);
    }

    /// 测试 `ManualCommitSegmRef::commit(0)` 是空操作。
    ///
    /// Tests that `ManualCommitSegmRef::commit(0)` is a no-op.
    ///
    /// - 手段：4 个元素的段调用 `commit(0)`。
    /// - 判断：返回的段 `least_count() == 4`，`Deref` 内容不变；drop 后外部
    ///   `consumed == 0`。
    #[test]
    fn manual_commit_segm_ref_commit_zero_is_noop() {
        let data = [5u8, 6, 7, 8];
        let mut consumed = 0usize;
        let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let manual = segm.into_manual_commit();
        let segm = expect_commit_ok_(manual.commit(0));
        assert_eq!(segm.least_count(), data.len());
        assert_eq!(segm.iter_slices(), Some(&data[..]));

        drop(segm);
        assert_eq!(consumed, 0);
    }

    /// 测试直接使用 `ManualCommitSegmRef::new` 构造，以及提交完最后一个
    /// 元素后 `Deref` 返回空切片。
    ///
    /// Tests constructing through `ManualCommitSegmRef::new` directly and
    /// that `Deref` yields an empty slice once everything is committed.
    ///
    /// - 手段：`new` 包装一个 2 元素的 `SegmRef`，`commit(2)` 后再转成包装。
    /// - 判断：第一次 `Deref` 为 `[7, 8]`；提交完后再包装的 `len() == 0` 且
    ///   `Deref` 为空切片；drop 后 `consumed == 2`。
    #[test]
    fn manual_commit_segm_ref_new_and_empty_view() {
        let data = [7u8, 8];
        let mut consumed = 0usize;
        let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let manual = ManualCommitSegmRef::new(segm);
        assert_eq!(&manual[..], &[7u8, 8][..]);

        let segm = expect_commit_ok_(manual.commit(2));
        let manual = segm.into_manual_commit();
        assert_eq!(manual.len(), 0);
        assert_eq!(&manual[..], &[] as &[u8]);

        drop(manual);
        assert_eq!(consumed, 2);
    }

    /// 测试 `ManualCommitSegmMut` 可通过 `DerefMut` 直接写入连续空闲区，并用
    /// `commit_unchecked` 提交实际初始化的槽位数。
    ///
    /// Tests that `ManualCommitSegmMut` allows writing through `DerefMut` and
    /// commits the number of slots that were actually initialized.
    ///
    /// - 手段：6 个 `MaybeUninit<u32>` 槽位转成手动提交包装，写入前 4 个槽位，
    ///   然后在 `unsafe` 中调用 `commit_unchecked(4)`。
    /// - 判断：返回的 `SegmMut::least_count() == 2`；drop 后 `consumed == 4`，
    ///   且 `storage[..4]` 读出的值正是写入的 `11..=14`。
    #[test]
    fn manual_commit_segm_mut_writes_and_commits() {
        const LEN: usize = 6;
        let mut storage = [MaybeUninit::<u32>::uninit(); LEN];
        let mut consumed = 0usize;
        let segm = SegmMut::new(&mut storage[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let mut manual = segm.into_manual_commit();
        assert_eq!(manual.len(), LEN);
        manual[0].write(11);
        manual[1].write(12);
        manual[2].write(13);
        manual[3].write(14);

        // SAFETY: 前 4 个槽位已在上方初始化。
        let segm = expect_commit_ok_(unsafe { manual.commit_unchecked(4) });
        assert_eq!(segm.least_count(), LEN - 4);

        drop(segm);
        assert_eq!(consumed, 4);
        assert_eq!(read_init(&storage[..4]), vec![11, 12, 13, 14]);
    }

    /// 测试 `ManualCommitSegmMut::commit_unchecked` 拒绝超过空闲槽位数的提交，
    /// 且失败后已写入但未提交的数据不会被上报为已初始化。
    ///
    /// Tests that `ManualCommitSegmMut::commit_unchecked` rejects a length
    /// larger than the free slot count, and that the uncommitted writes are not
    /// reported.
    ///
    /// - 手段：4 个槽位的段转成包装，写入前 2 个槽位后，在 `unsafe` 中调用
    ///   `commit_unchecked(5)`。
    /// - 判断：返回 `Err`，其包装 `len() == 4`；drop 后外部 `consumed == 0`。
    #[test]
    fn manual_commit_segm_mut_commit_beyond_remaining_is_rejected() {
        const LEN: usize = 4;
        let mut storage = [MaybeUninit::<u8>::uninit(); LEN];
        let mut consumed = 0usize;
        let segm = SegmMut::new(&mut storage[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let mut manual = segm.into_manual_commit();
        manual[0].write(1);
        manual[1].write(2);

        // SAFETY: `LEN + 1` 超过空闲槽位数，函数保证返回 `Err` 且不读取
        // 任何槽位，因此这里无需初始化全部槽位。
        let manual = match unsafe { manual.commit_unchecked(LEN + 1) } {
            Result::Ok(_) => panic!("commit beyond the free slot count must fail"),
            Result::Err(this) => this,
        };
        assert_eq!(manual.len(), LEN);

        drop(manual);
        assert_eq!(consumed, 0);
    }

    /// 测试 `ManualCommitSegmMut` 部分提交后，下一次暴露的空闲区正好从已提交
    /// 部分之后开始。
    ///
    /// Tests that after a partial commit a `ManualCommitSegmMut` exposes the
    /// free area starting exactly after the committed slots.
    ///
    /// - 手段：6 个槽位先写入并提交 2 个，再转成包装确认剩余长度，再写入并提交
    ///   2 个，最后写入并提交剩余 2 个。
    /// - 判断：三次提交后 `least_count()` 分别为 4、2、0；最终 `consumed == 6`，
    ///   `storage` 依次为 `[11, 12, 21, 22, 31, 32]`（每批都接在已提交部分之后）。
    #[test]
    fn manual_commit_segm_mut_partial_commit_next_is_next() {
        const LEN: usize = 6;
        let mut storage = [MaybeUninit::<u8>::uninit(); LEN];
        let mut consumed = 0usize;
        let segm = SegmMut::new(&mut storage[..], SegmReclaim::new(Pin::new(&mut consumed)));

        let mut manual = segm.into_manual_commit();
        manual[0].write(11);
        manual[1].write(12);
        // SAFETY: 前 2 个槽位已在上方初始化。
        let segm = expect_commit_ok_(unsafe { manual.commit_unchecked(2) });
        assert_eq!(segm.least_count(), LEN - 2);

        let mut manual = segm.into_manual_commit();
        assert_eq!(manual.len(), LEN - 2);
        manual[0].write(21);
        manual[1].write(22);
        // SAFETY: 本批 2 个槽位已在上方初始化。
        let segm = expect_commit_ok_(unsafe { manual.commit_unchecked(2) });
        assert_eq!(segm.least_count(), LEN - 4);

        // 提交完剩余 2 个槽位后，段变为空。
        let mut manual = segm.into_manual_commit();
        assert_eq!(manual.len(), LEN - 4);
        manual[0].write(31);
        manual[1].write(32);
        // SAFETY: 剩余 2 个槽位已在上方初始化。
        let segm = expect_commit_ok_(unsafe { manual.commit_unchecked(2) });
        assert_eq!(segm.least_count(), 0);
        assert!(segm.is_empty());

        // 空段再包装后 `DerefMut` 暴露的是空切片。
        let manual = segm.into_manual_commit();
        assert_eq!(manual.len(), 0);

        drop(manual);
        assert_eq!(consumed, LEN);
        assert_eq!(read_init(&storage), vec![11, 12, 21, 22, 31, 32]);
    }

    /// 测试 [`TrSegmView`] 只观察不消费，而 `ManualCommitSegmRef` 只有
    /// `commit` 才推进消费位置；两者对空段的表示也不同。
    ///
    /// Tests that [`TrSegmView`] only observes without consuming, while
    /// `ManualCommitSegmRef` advances only on `commit`; the two also differ
    /// in how they represent an empty segment.
    ///
    /// - 手段：对同一 4 元素段交替使用 `TrSegmView::iter_slices` 与手动提交
    ///   包装的 `Deref` / `commit`，并用原子回收计数观察回收时机。
    /// - 判断：`iter_slices` 与未提交的 `Deref` 都不改变 `least_count()`；
    ///   `commit(1)` 后视图从第 2 个元素开始；全部提交后 `iter_slices` 返回
    ///   `None`，而 `Deref` 返回空切片；drop 前回收计数为 0，drop 后为 4。
    #[test]
    fn manual_commit_segm_ref_view_does_not_consume() {
        let data = [10u8, 20, 30, 40];
        let counter = CountingReclaim_::new_();
        let segm = SegmRef::new(&data[..], counter.clone());

        // `TrSegmView` 只读取，不推进。
        assert_eq!(
            TrSegmView::iter_slices(&segm),
            Some(&[10u8, 20, 30, 40][..])
        );
        assert_eq!(TrSegmView::least_count(&segm), 4);
        assert_eq!(counter.total_(), 0);

        // 转成手动提交包装后，`Deref` 同样先只读取。
        let manual = segm.into_manual_commit();
        assert_eq!(&manual[..], &[10u8, 20, 30, 40][..]);
        assert_eq!(manual.len(), 4);
        assert_eq!(counter.total_(), 0);

        // 只有 `commit` 才推进消费位置。
        let segm = expect_commit_ok_(manual.commit(1));
        assert_eq!(TrSegmView::least_count(&segm), 3);
        assert_eq!(TrSegmView::iter_slices(&segm), Some(&[20u8, 30, 40][..]));
        assert_eq!(
            counter.total_(),
            0,
            "commit only tracks progress, it does not reclaim"
        );

        let segm = expect_commit_ok_(segm.into_manual_commit().commit(3));
        assert_eq!(TrSegmView::least_count(&segm), 0);
        assert_eq!(
            TrSegmView::iter_slices(&segm),
            None,
            "the view reports None for an empty segment"
        );

        let manual = segm.into_manual_commit();
        assert_eq!(manual.len(), 0);
        assert_eq!(
            &manual[..],
            &[] as &[u8],
            "Deref reports an empty slice for an empty segment"
        );

        drop(manual);
        assert_eq!(counter.total_(), 4);
    }

    /// 测试从 `SegmRef::first_segm_ref` 得到的子段转成手动提交包装后，提交量在
    /// 子段 drop 时推进父段消费位置。
    ///
    /// Tests that manually committing on a child segment obtained from
    /// `SegmRef::first_segm_ref` advances the parent position when the child is
    /// dropped.
    ///
    /// - 手段：6 元素父段调用 `first_segm_ref` 得到子段，子段转成手动提交包装并
    ///   `commit(2)`。
    /// - 判断：子段存活时父段 `least_count() == 4`，原子回收计数仍为 0；
    ///   子段 drop 后父段 `least_count() == 4`（位置已推进），父段 drop 后
    ///   回收计数为 2。
    #[test]
    fn manual_commit_child_advances_parent() {
        const LEN: usize = 6;
        let data: Vec<u8> = (0..LEN as u8).collect();
        let counter = CountingReclaim_::new_();
        let mut segm = SegmRef::new(&data[..], counter.clone());

        {
            let child = segm.first_segm_ref().unwrap();
            let manual = child.into_manual_commit();
            assert_eq!(&manual[..], &data[..]);

            let child = expect_commit_ok_(manual.commit(2));
            assert_eq!(child.least_count(), LEN - 2);
        }

        assert_eq!(segm.least_count(), LEN - 2);
        assert_eq!(counter.total_(), 0, "the parent has not been dropped yet");

        drop(segm);
        assert_eq!(counter.total_(), 2);
    }
}
