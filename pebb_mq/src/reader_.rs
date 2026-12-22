//! PEBB reader：核心托管的读者槽位、独立页游标、try_clone、hot/冷页读取与
//! `TrBuffRead` 实现。

use core::{borrow::Borrow, marker::PhantomData, ptr::NonNull, sync::atomic::Ordering};

use alloc::alloc::Allocator;

use abs_buff::{
    Demand, TrBuffRead, TrBuffTryRead,
    buffer::TrConsumerState,
    gen_may_cancel_future,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::{SomeOf, some_of::SomeLR};

use super::{
    error_::PebbConsumerError,
    hib_::{TrHibernator, TrHibernatorRead},
    item_::PebbItem,
    page_::{
        AttachError, PageHandle, PageNo, READER_MASK, STATE_EVICTED, STATE_EVICTING, STATE_MASK,
        STATE_SEALED, STATE_WRITING,
    },
    park_::ParkAsync,
    reader_slot_::{ReaderHandle_, ReaderSlot_},
    segm_::PebbSegmRef,
    state_::{CoreState, PageClass, Pebb},
};

type ReaderMarker_<T, H, A> = PhantomData<fn() -> (T, H, A)>;

/// PEBB 读端。
///
/// 每个 reader 独立维护当前页与页内偏移；reader 从最旧 hot page 开始读。
/// 当前页被淘汰后，reader 在冷页时转向 hibernator；黑洞 hibernator 会把
/// 游标直接推进到仍可读的页首并返回一次
/// [`PebbConsumerError::Lost`]。
///
/// reader 的可变状态由 PEBB 核心的 reader 槽位托管；核心可以在页淘汰完成
/// 后强制摘除空闲 reader 的页引用，同时保留其 `(page, offset)` 游标。
///
/// # Examples
///
/// ```
/// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
///
/// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
/// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let (_writer, reader) = pebb.split().unwrap();
/// let _clone = reader.try_clone().unwrap();
/// ```
pub struct PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    shared_: S,
    handle_: ReaderHandle_,
    _marker_: ReaderMarker_<T, H, A>,
}

impl<S, T, H, A> PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    pub(crate) fn new_(shared: S) -> Result<Self, PebbConsumerError<H::Error>> {
        let pebb = shared.borrow();
        let slot = pebb
            .alloc_reader_slot_()
            .map_err(|_| PebbConsumerError::OutOfMemory)?;
        pebb.init_reader_slot_(slot);
        let result = pebb.with_core_(|s| {
            // SAFETY: `slot` 是本 PEBB 的元数据 allocator 刚申请并初始化的槽位；
            // 在核心锁内加入链表后，直到 reader 析构前都不会被归还。
            unsafe {
                let p = slot.as_ptr();
                (*p).page_ = s.next_page_;
                (*p).offset_ = 0;
            }
            s.reader_add_(slot);
            let mut handle = s.oldest_hot_handle_();
            loop {
                match handle {
                    Option::Some(h) => match s.reader_attach_page_(slot, h) {
                        Result::Ok(()) => {
                            s.recompute_retain_floor_();
                            break;
                        }
                        Result::Err(AttachError::Full) => {
                            s.reader_remove_(slot);
                            return Result::Err(PebbConsumerError::TooManyReaders {
                                page: h.page_,
                            });
                        }
                        Result::Err(AttachError::NotHot) => {
                            handle = s.oldest_hot_handle_();
                        }
                    },
                    Option::None => {
                        s.recompute_retain_floor_();
                        break;
                    }
                }
            }
            Result::Ok(())
        });
        if let Result::Err(err) = result {
            // SAFETY: 槽位已从核心 reader 链表中移除，且尚未交给 PebbReader。
            unsafe {
                pebb.dealloc_reader_slot_(slot);
            }
            return Result::Err(err);
        }
        pebb.publish_retain_();
        pebb.add_reader_();
        Result::Ok(PebbReader {
            shared_: shared,
            handle_: ReaderHandle_ { slot_: slot },
            _marker_: PhantomData,
        })
    }

    /// 从当前 reader 复制出一个独立游标；若当前页是 hot page，新 reader 也会
    /// 登记到该页。
    ///
    /// 登记会占用页头 30 位 reader 计数；达到上限时返回
    /// [`PebbConsumerError::TooManyReaders`]。如果原 reader 当前页是
    /// `EVICTING`/`EVICTED`（不再是 hot page），克隆仍成功，但新 reader 不会
    /// 登记到该页，首次读取时会走冷页路径。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8).unwrap();
    /// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
    /// let (_writer, reader) = pebb.split().unwrap();
    /// let cloned = reader.try_clone().expect("第一份克隆应成功");
    /// let _ = cloned;
    /// ```
    pub fn try_clone(&self) -> Result<Self, PebbConsumerError<H::Error>>
    where
        S: Clone,
    {
        let pebb = self.shared_.borrow();
        let slot = pebb
            .alloc_reader_slot_()
            .map_err(|_| PebbConsumerError::OutOfMemory)?;
        pebb.init_reader_slot_(slot);
        let source = self.handle_.slot_;
        let result = pebb.with_core_(|s| {
            // SAFETY: source 是当前仍存活 reader 的槽位；核心锁串行化槽位访问。
            let (page, offset) = unsafe {
                let p = source.as_ptr();
                ((*p).page_, (*p).offset_)
            };
            // SAFETY: 同 `new_`；新槽位已初始化并在核心锁内加入 reader 链表。
            unsafe {
                let p = slot.as_ptr();
                (*p).page_ = page;
                (*p).offset_ = offset;
            }
            s.reader_add_(slot);
            match s.classify_page_(page) {
                PageClass::Hot(h) => match s.reader_attach_page_(slot, h) {
                    Result::Ok(()) => {}
                    Result::Err(AttachError::Full) => {
                        s.reader_remove_(slot);
                        return Result::Err(PebbConsumerError::TooManyReaders { page: h.page_ });
                    }
                    Result::Err(AttachError::NotHot) => {}
                },
                PageClass::Evicting | PageClass::Cold | PageClass::Future => {}
            }
            s.recompute_retain_floor_();
            Result::Ok(())
        });
        if let Result::Err(err) = result {
            // SAFETY: 槽位已从核心 reader 链表中移除，且尚未交给新 PebbReader。
            unsafe {
                pebb.dealloc_reader_slot_(slot);
            }
            return Result::Err(err);
        }
        pebb.publish_retain_();
        pebb.add_reader_();
        Result::Ok(PebbReader {
            shared_: self.shared_.clone(),
            handle_: ReaderHandle_ { slot_: slot },
            _marker_: PhantomData,
        })
    }

    fn shared_ref_(&self) -> &Pebb<T, H, A> {
        self.shared_.borrow()
    }

    fn slot_cursor_(&self) -> (PageNo, usize) {
        let pebb = self.shared_ref_();
        let slot = self.handle_.slot_;
        pebb.with_core_(|_s| {
            // SAFETY: 槽位由本 reader 持有，核心锁串行化访问。
            unsafe {
                let p = slot.as_ptr();
                ((*p).page_, (*p).offset_)
            }
        })
    }

    #[cfg(test)]
    pub(crate) fn retain_floor_(&self) -> PageNo {
        self.shared_ref_().retain_floor_()
    }

    #[cfg(test)]
    pub(crate) fn debug_bypass_page_(&self) -> Option<PageNo> {
        self.shared_ref_().bypass_page_no_()
    }

    #[cfg(test)]
    pub(crate) fn debug_bypass_count_(&self) -> u64 {
        self.shared_ref_().bypass_count_()
    }

    #[cfg(test)]
    pub(crate) fn debug_eviction_count_(&self) -> u64 {
        self.shared_ref_().eviction_count_()
    }

    #[cfg(test)]
    pub(crate) fn debug_persisted_through_(&self) -> PageNo {
        self.shared_ref_().persisted_through_()
    }

    pub(crate) fn commit_read_cold_(&mut self, amount: usize) {
        let pebb = self.shared_ref_();
        let cap = pebb.items_per_page_();
        let slot = self.handle_.slot_;
        pebb.with_core_(|_s| {
            // SAFETY: 槽位由本 reader 持有；冷页读段不持有页内借用。
            unsafe {
                let p = slot.as_ptr();
                debug_assert!((*p).offset_ + amount <= cap);
                (*p).offset_ += amount;
            }
        });
    }

    pub(crate) fn commit_read_hot_(&mut self, amount: usize) {
        let pebb = self.shared_ref_();
        let cap = pebb.items_per_page_();
        let slot = self.handle_.slot_;
        let mut recycle = Option::None;
        pebb.with_core_(|s| {
            // SAFETY: 槽位由本 reader 持有；活跃读段计数保证页帧不会被提前回收。
            unsafe {
                let p = slot.as_ptr();
                debug_assert!((*p).offset_ + amount <= cap);
                (*p).offset_ += amount;
                debug_assert!((*p).active_segments_ > 0);
                (*p).active_segments_ -= 1;
                if let Option::Some(header) = (*p).page_header_
                    && (header.as_ref().gate_.load(Ordering::Acquire) & STATE_MASK) == STATE_EVICTED
                    && (*p).active_segments_ == 0
                    && let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                    && (new_gate & STATE_MASK) == STATE_EVICTED
                    && (new_gate & READER_MASK) == 0
                {
                    recycle = Option::Some(handle);
                }
            }
        });
        if let Option::Some(handle) = recycle {
            pebb.recycle_frame_(handle);
        }
    }

    fn skip_to_page_(&mut self, next_page: PageNo) {
        let pebb = self.shared_ref_();
        let slot = self.handle_.slot_;
        let mut recycle = Option::None;
        pebb.with_core_(|s| {
            if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                && (new_gate & STATE_MASK) == STATE_EVICTED
                && (new_gate & READER_MASK) == 0
            {
                recycle = Option::Some(handle);
            }
            // SAFETY: 槽位由本 reader 持有；核心锁串行化访问。
            unsafe {
                (*slot.as_ptr()).offset_ = 0;
            }
            s.reader_set_page_(slot, next_page);
            s.recompute_retain_floor_();
        });
        if let Option::Some(handle) = recycle {
            pebb.recycle_frame_(handle);
        } else {
            pebb.publish_retain_();
        }
    }

    fn read_decision_(&mut self, demand: &Demand<usize>) -> ReadDecision_<T, H::Error> {
        let pebb = self.shared_ref_();
        let slot = self.handle_.slot_;
        let cap = pebb.items_per_page_();
        let closed = pebb.is_producer_closed_();
        let (decision, recycle, retain_dirty) = pebb.with_core_(|s| {
            let out = read_decision_locked_(s, slot, demand, cap, closed);
            if out.retain_dirty_ {
                s.recompute_retain_floor_();
            }
            (out.decision_, out.recycle_, out.retain_dirty_)
        });
        if let Option::Some(handle) = recycle {
            pebb.recycle_frame_(handle);
        } else if retain_dirty {
            pebb.publish_retain_();
        }
        decision
    }

    fn try_read_<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<PebbSegmRef<'f, S, T, H, A>, PebbConsumerError<H::Error>> {
        match self.read_decision_(demand) {
            ReadDecision_::Hot {
                handle_,
                start_,
                take_,
            } => {
                // SAFETY: `handle_` 对应的页由本 reader 的活跃读段计数钉住；页内
                // 数据在页状态不超过 `EVICTING` 时保持不变，且 `start_+take_`
                // 在页容量内。当前 `&mut self` 借用保证页内切片只在本次段
                // 生命周期内使用。
                let slice = unsafe {
                    core::slice::from_raw_parts(handle_.data_.as_ptr().add(start_), take_)
                };
                SomeOf::new_left(PebbSegmRef::new_hot_(slice, self))
            }
            ReadDecision_::Cold { .. } | ReadDecision_::Wait(_) => {
                SomeOf::new_right(PebbConsumerError::Drained)
            }
            ReadDecision_::Error(err) => SomeOf::new_right(err),
        }
    }
}

impl<S, T, H, A> Drop for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        let pebb = self.shared_ref_();
        let slot = self.handle_.slot_;
        let mut recycle = Option::None;
        pebb.with_core_(|s| {
            if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                && (new_gate & STATE_MASK) == STATE_EVICTED
                && (new_gate & READER_MASK) == 0
            {
                recycle = Option::Some(handle);
            }
            s.reader_remove_(slot);
            s.recompute_retain_floor_();
        });
        if let Option::Some(handle) = recycle {
            pebb.recycle_frame_(handle);
        } else {
            pebb.publish_retain_();
        }
        // SAFETY: 槽位已从核心 reader 链表和页反向索引中移除，且本 reader
        // 的最后一个句柄正在析构。
        unsafe {
            pebb.dealloc_reader_slot_(slot);
        }
        pebb.remove_reader_();
    }
}

#[derive(Clone, Copy, Debug)]
enum ReadWait_ {
    Tail,
    Evicting,
    Future,
}

enum ReadDecision_<T, E> {
    Hot {
        handle_: PageHandle<T>,
        start_: usize,
        take_: usize,
    },
    Cold {
        page_: PageNo,
        offset_: usize,
    },
    Wait(ReadWait_),
    Error(PebbConsumerError<E>),
}

struct ReadDecisionOut_<T, E> {
    decision_: ReadDecision_<T, E>,
    recycle_: Option<PageHandle<T>>,
    retain_dirty_: bool,
}

fn read_decision_locked_<T, E>(
    s: &mut CoreState<T>,
    slot: NonNull<ReaderSlot_>,
    demand: &Demand<usize>,
    cap: usize,
    closed: bool,
) -> ReadDecisionOut_<T, E>
where
    T: PebbItem,
{
    let out = |decision_: ReadDecision_<T, E>,
               recycle_: Option<PageHandle<T>>,
               retain_dirty_: bool| ReadDecisionOut_ {
        decision_,
        recycle_,
        retain_dirty_,
    };
    if demand.is_empty() {
        return out(
            ReadDecision_::Error(PebbConsumerError::Drained),
            None,
            false,
        );
    }
    if demand.min().unwrap_or(0) > cap {
        return out(
            ReadDecision_::Error(PebbConsumerError::Unsatisfiable),
            None,
            false,
        );
    }

    let mut recycle = Option::None;
    let mut retain_dirty = false;
    let slot_ptr = slot.as_ptr();
    loop {
        // SAFETY: 槽位由本核心的 reader 持有，当前调用持有核心锁。
        let (page, offset, page_header) = unsafe {
            let p = slot_ptr;
            ((*p).page_, (*p).offset_, (*p).page_header_)
        };
        if let Option::Some(header) = page_header {
            // SAFETY: 页头由本槽位的 reader 登记钉住。
            let (gate, written) = unsafe {
                let h = header.as_ref();
                (
                    h.gate_.load(Ordering::Acquire),
                    h.written_.load(Ordering::Acquire) as usize,
                )
            };
            let page_state = gate & STATE_MASK;
            if offset >= cap {
                if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                    && (new_gate & STATE_MASK) == STATE_EVICTED
                    && (new_gate & READER_MASK) == 0
                {
                    recycle = Option::Some(handle);
                }
                // SAFETY: 槽位由本核心持有；这里只推进 reader 游标，不在页上
                // 保留任何已失效的读段引用。
                unsafe {
                    s.reader_set_page_(slot, page.wrapping_add(1));
                    (*slot_ptr).offset_ = 0;
                }
                retain_dirty = true;
                continue;
            }
            if page_state == STATE_EVICTED {
                if offset >= written {
                    if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                        && (new_gate & STATE_MASK) == STATE_EVICTED
                        && (new_gate & READER_MASK) == 0
                    {
                        recycle = Option::Some(handle);
                    }
                    // SAFETY: 同上游标推进。
                    unsafe {
                        s.reader_set_page_(slot, page.wrapping_add(1));
                        (*slot_ptr).offset_ = 0;
                    }
                    retain_dirty = true;
                    continue;
                }
                // 页已交给 hibernator：先摘掉页引用，再让当前页从冷页路径
                // 继续读取；游标保留在同一页的当前偏移。
                if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                    && (new_gate & STATE_MASK) == STATE_EVICTED
                    && (new_gate & READER_MASK) == 0
                {
                    recycle = Option::Some(handle);
                }
                retain_dirty = true;
                return out(
                    ReadDecision_::Cold {
                        page_: page,
                        offset_: offset,
                    },
                    recycle,
                    retain_dirty,
                );
            }
            if matches!(page_state, STATE_SEALED | STATE_EVICTING) && offset >= written {
                if let Option::Some((handle, new_gate)) = s.reader_detach_page_(slot)
                    && (new_gate & STATE_MASK) == STATE_EVICTED
                    && (new_gate & READER_MASK) == 0
                {
                    recycle = Option::Some(handle);
                }
                // SAFETY: 同上游标推进。
                unsafe {
                    s.reader_set_page_(slot, page.wrapping_add(1));
                    (*slot_ptr).offset_ = 0;
                }
                retain_dirty = true;
                continue;
            }
            let avail = written.saturating_sub(offset);
            if avail > 0 {
                let min = demand.min().unwrap_or(0);
                if page_state == STATE_WRITING && avail < min {
                    return out(ReadDecision_::Wait(ReadWait_::Tail), recycle, retain_dirty);
                }
                let max = demand.max().unwrap_or(usize::MAX);
                let take = core::cmp::min(avail, max);
                if take == 0 {
                    return out(
                        ReadDecision_::Error(PebbConsumerError::Drained),
                        recycle,
                        retain_dirty,
                    );
                }
                // SAFETY: 返回读段前登记活跃段，核心在活跃段 Drop 前不会回收该页。
                unsafe {
                    (*slot_ptr).active_segments_ += 1;
                }
                let handle = s.page_handle_from_header_(header, page);
                return out(
                    ReadDecision_::Hot {
                        handle_: handle,
                        start_: offset,
                        take_: take,
                    },
                    recycle,
                    retain_dirty,
                );
            }
            // WRITING 空尾；SEALED/EVICTING 的空剩余已在上面推进。
            return out(ReadDecision_::Wait(ReadWait_::Tail), recycle, retain_dirty);
        }

        if offset >= cap {
            // SAFETY: 无页引用时只推进 reader 游标。
            unsafe {
                s.reader_set_page_(slot, page.wrapping_add(1));
                (*slot_ptr).offset_ = 0;
            }
            retain_dirty = true;
            continue;
        }
        let class = s.classify_page_(page);
        match class {
            PageClass::Hot(h) => match s.reader_attach_page_(slot, h) {
                Result::Ok(()) => {
                    retain_dirty = true;
                    continue;
                }
                Result::Err(AttachError::Full) => {
                    return out(
                        ReadDecision_::Error(PebbConsumerError::TooManyReaders { page: h.page_ }),
                        recycle,
                        retain_dirty,
                    );
                }
                Result::Err(AttachError::NotHot) => {
                    continue;
                }
            },
            PageClass::Evicting => {
                return out(
                    ReadDecision_::Wait(ReadWait_::Evicting),
                    recycle,
                    retain_dirty,
                );
            }
            PageClass::Cold => {
                return out(
                    ReadDecision_::Cold {
                        page_: page,
                        offset_: offset,
                    },
                    recycle,
                    retain_dirty,
                );
            }
            PageClass::Future => {
                if closed {
                    return out(
                        ReadDecision_::Error(PebbConsumerError::Closing),
                        recycle,
                        retain_dirty,
                    );
                }
                return out(
                    ReadDecision_::Wait(ReadWait_::Future),
                    recycle,
                    retain_dirty,
                );
            }
        }
    }
}

fn byte_demand_(demand: &Demand<usize>, item_size: usize) -> Demand<usize> {
    let min = demand.min().unwrap_or(0).saturating_mul(item_size);
    match demand.max() {
        Option::Some(max) => Demand::between(min, max.saturating_mul(item_size)),
        Option::None => Demand::at_least(min),
    }
}

#[gen_may_cancel_future(PebbRead, pub, new(pub(super)))]
async fn pebb_read_async<'f, S, T, H, A, K>(
    reader: &'f mut PebbReader<S, T, H, A>,
    demand: &'f Demand<usize>,
    cancel: K,
) -> SomeOf<PebbSegmRef<'f, S, T, H, A>, PebbConsumerError<H::Error>>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return SomeOf::new_right(PebbConsumerError::Cancelled);
        }
        let epoch = reader.shared_ref_().read_epoch_();
        match reader.read_decision_(demand) {
            ReadDecision_::Hot {
                handle_,
                start_,
                take_,
            } => {
                // SAFETY: 同 `try_read_`。
                let slice = unsafe {
                    core::slice::from_raw_parts(handle_.data_.as_ptr().add(start_), take_)
                };
                return SomeOf::new_left(PebbSegmRef::new_hot_(slice, reader));
            }
            ReadDecision_::Cold { page_, offset_ } => {
                let item_size = core::mem::size_of::<T>();
                debug_assert!(item_size > 0, "PEBB rejects zero-sized item types");
                let offset_bytes = offset_.saturating_mul(item_size);
                let byte_demand = byte_demand_(demand, item_size);
                let out = {
                    let pebb = reader.shared_ref_();
                    pebb.hib_reader_()
                        .read_page_async(page_, offset_bytes, &byte_demand)
                        .may_cancel_with(cancel.child_token())
                        .await
                };
                if cancel.is_cancelled() {
                    return SomeOf::new_right(PebbConsumerError::Cancelled);
                }
                let outcome = match out.into_inner() {
                    SomeLR::Left(page_data) | SomeLR::Both(page_data, _) => Ok(page_data),
                    SomeLR::Right(err) => Err(err),
                };
                match outcome {
                    Ok(page_data) => {
                        let pebb = reader.shared_ref_();
                        let cap = pebb.items_per_page_();
                        let remaining = cap.saturating_sub(offset_);
                        let max = demand.max().unwrap_or(usize::MAX);
                        let available = page_data.as_ref().len() / item_size;
                        let take = core::cmp::min(core::cmp::min(available, remaining), max);
                        if take == 0 {
                            return SomeOf::new_right(PebbConsumerError::Drained);
                        }
                        return SomeOf::new_left(PebbSegmRef::new_cold_(page_data, take, reader));
                    }
                    Err(PebbConsumerError::Lost { next_page }) => {
                        let next = next_page.max(page_.wrapping_add(1));
                        reader.skip_to_page_(next);
                        return SomeOf::new_right(PebbConsumerError::Lost { next_page: next });
                    }
                    Err(other) => {
                        return SomeOf::new_right(other);
                    }
                }
            }
            ReadDecision_::Wait(reason) => {
                let pebb = reader.shared_ref_();
                let waits = match reason {
                    ReadWait_::Tail => pebb.read_tail_waits_(),
                    ReadWait_::Evicting => pebb.read_evict_waits_(),
                    ReadWait_::Future => pebb.read_future_waits_(),
                };
                let (page, offset) = reader.slot_cursor_();
                let key = match reason {
                    ReadWait_::Tail => {
                        let min = demand.min().unwrap_or(0).max(1) as u64;
                        (offset as u64).saturating_add(min)
                    }
                    ReadWait_::Evicting | ReadWait_::Future => page,
                };
                let cancelled = ParkAsync::new_(pebb.read_epoch_ref_(), waits, epoch, key)
                    .may_cancel_with(cancel.child_token())
                    .await;
                if cancelled {
                    return SomeOf::new_right(PebbConsumerError::Cancelled);
                }
            }
            ReadDecision_::Error(err) => {
                return SomeOf::new_right(err);
            }
        }
    }
}

impl<S, T, H, A> TrConsumerState for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    /// 返回从当前 reader 游标到已生产末尾的逻辑剩余元素数，以及生产端是否关闭。
    fn consumer_state(&self) -> Option<(usize, bool)> {
        let pebb = self.shared_ref_();
        let (page, offset) = self.slot_cursor_();
        Option::Some(pebb.consumer_state_snapshot_(page, offset))
    }
}

impl<S, T, H, A> TrBuffTryRead<T> for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type SegmRef<'f>
        = PebbSegmRef<'f, S, T, H, A>
    where
        Self: 'f;

    type Err = PebbConsumerError<H::Error>;

    fn try_read<'f>(&'f mut self, demand: &Demand<usize>) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        self.try_read_(demand)
    }
}

impl<S, T, H, A> TrBuffRead<T> for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type ReadAsync<'f>
        = PebbReadAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn read_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadAsync<'f> {
        PebbReadAsync::new(self, demand)
    }
}
