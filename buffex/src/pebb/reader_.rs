//! PEBB reader：独立页游标、try_clone、hot/缺页读取与 `TrBuffRead` 实现。

use core::{borrow::Borrow, marker::PhantomData};

use alloc::alloc::Allocator;

use abs_buff::{
    Demand, TrBuffRead, TrBuffTryRead, gen_may_cancel_future,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::{SomeOf, some_of::SomeLR};

use super::{
    error_::PebbConsumerError,
    hib_::TrHibernator,
    page_::{
        AttachError, PageHandle, PageNo, READER_MASK, STATE_EVICTED, STATE_EVICTING, STATE_MASK,
        STATE_SEALED, STATE_WRITING,
    },
    park_::ParkAsync,
    segm_::PebbSegmRef,
    state_::{PageClass, Pebb},
};

/// Reader 的本地状态：它只保存自己的页号、页内偏移、当前登记到的页句柄和
/// 在核心 reader 注册表里的槽位。
struct ReaderState_<T> {
    page_: PageNo,
    offset_: usize,
    page_ref_: Option<PageHandle<T>>,
    slot_: usize,
}

type ReaderMarker_<T, H, A> = PhantomData<fn() -> (T, H, A)>;

/// PEBB 读端。
///
/// 每个 reader 独立维护当前页与页内偏移；reader 从最旧 hot page 开始读。
/// 当前页被淘汰后，reader 在缺页时转向 hibernator；黑洞 hibernator 会把
/// 游标直接推进到仍可读的页首并返回一次
/// [`PebbConsumerError::Lost`]。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
///
/// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 4).unwrap();
/// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let (_writer, reader) = pebb.split().unwrap();
/// let _clone = reader.try_clone().unwrap();
/// ```
pub struct PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    shared_: S,
    state_: ReaderState_<T>,
    _marker_: ReaderMarker_<T, H, A>,
}

impl<S, T, H, A> PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    pub(crate) fn new_(shared: S) -> Result<Self, PebbConsumerError<H::Error>> {
        let pebb = shared.borrow();
        let (page, page_ref, slot) = pebb.with_core_(|s| {
            let mut handle = s.oldest_hot_handle_();
            loop {
                match handle {
                    Option::Some(h) => match h.try_attach_reader_() {
                        Result::Ok(()) => {
                            let page = h.page_;
                            let slot = s.alloc_reader_slot_(page);
                            s.recompute_retain_floor_();
                            return Result::Ok((page, Option::Some(h), slot));
                        }
                        Result::Err(AttachError::Full) => {
                            return Result::Err(PebbConsumerError::TooManyReaders {
                                page: h.page_,
                            });
                        }
                        Result::Err(AttachError::NotHot) => {
                            handle = s.oldest_hot_handle_();
                        }
                    },
                    Option::None => {
                        let page = s.next_page_;
                        let slot = s.alloc_reader_slot_(page);
                        s.recompute_retain_floor_();
                        return Result::Ok((page, Option::None, slot));
                    }
                }
            }
        })?;
        pebb.publish_retain_();
        Ok(PebbReader {
            shared_: shared,
            state_: ReaderState_ {
                page_: page,
                offset_: 0,
                page_ref_: page_ref,
                slot_: slot,
            },
            _marker_: PhantomData,
        })
    }

    /// 从当前 reader 复制出一个独立游标；若当前页是 hot page，新 reader 也会
    /// 登记到该页。
    ///
    /// 登记会占用页头 30 位 reader 计数；达到上限时返回
    /// [`PebbConsumerError::TooManyReaders`]。如果原 reader 当前页是
    /// `EVICTING`/`EVICTED`（不再是 hot page），克隆仍成功，但新 reader 不会
    /// 登记到该页，首次读取时会走缺页路径。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8).unwrap();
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
        let (page, offset, page_ref, slot) = pebb.with_core_(|s| {
            let page_ref = match s.classify_page_(self.state_.page_) {
                PageClass::Hot(h) => match h.try_attach_reader_() {
                    Result::Ok(()) => Option::Some(h),
                    Result::Err(AttachError::Full) => {
                        return Result::Err(PebbConsumerError::TooManyReaders { page: h.page_ });
                    }
                    Result::Err(AttachError::NotHot) => Option::None,
                },
                PageClass::Evicting | PageClass::Cold | PageClass::Future => Option::None,
            };
            let slot = s.alloc_reader_slot_(self.state_.page_);
            s.recompute_retain_floor_();
            Result::Ok((self.state_.page_, self.state_.offset_, page_ref, slot))
        })?;
        pebb.publish_retain_();
        Ok(PebbReader {
            shared_: self.shared_.clone(),
            state_: ReaderState_ {
                page_: page,
                offset_: offset,
                page_ref_: page_ref,
                slot_: slot,
            },
            _marker_: PhantomData,
        })
    }

    fn shared_ref_(&self) -> &Pebb<T, H, A> {
        self.shared_.borrow()
    }

    pub(crate) fn commit_read_(&mut self, amount: usize) {
        debug_assert!(self.state_.offset_ + amount <= self.shared_ref_().capacity_());
        self.state_.offset_ += amount;
    }

    fn advance_page_to_(&mut self, next_page: PageNo) {
        // 释放对旧页的登记由调用方负责；这里只把本地游标和注册表同步到
        // 新页页首。
        let slot = self.state_.slot_;
        self.state_.page_ = next_page;
        self.state_.offset_ = 0;
        let pebb = self.shared_.borrow();
        pebb.with_core_(|s| s.set_reader_page_(slot, next_page));
        pebb.publish_retain_();
    }

    fn release_page_ref_(&mut self) {
        if let Option::Some(handle) = self.state_.page_ref_.take() {
            let new_gate = handle.detach_reader_();
            if (new_gate & STATE_MASK) == STATE_EVICTED && (new_gate & READER_MASK) == 0 {
                self.shared_ref_().recycle_frame_(handle);
            }
        }
    }

    fn read_decision_(&mut self, demand: &Demand<usize>) -> ReadDecision_<T, H::Error> {
        let pebb = self.shared_.borrow();
        read_decision_inner_(pebb, &mut self.state_, demand)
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
                // SAFETY: `handle_` 对应的页由本 reader 的登记计数钉住；页内
                // 数据在页状态不超过 `EVICTING` 时保持不变，且 `start_+take_`
                // 在页容量内。当前 `&mut self` 借用保证页内切片只在本次段
                // 生命周期内使用。
                let slice = unsafe {
                    core::slice::from_raw_parts(handle_.data_.as_ptr().add(start_), take_)
                };
                SomeOf::new_left(PebbSegmRef::new_hot_(slice, self))
            }
            ReadDecision_::Cold { .. } | ReadDecision_::Wait => {
                SomeOf::new_right(PebbConsumerError::Drained)
            }
            ReadDecision_::Error(err) => SomeOf::new_right(err),
        }
    }
}

impl<S, T, H, A> Drop for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    fn drop(&mut self) {
        self.release_page_ref_();
        let slot = self.state_.slot_;
        let pebb = self.shared_.borrow();
        pebb.with_core_(|s| s.free_reader_slot_(slot));
        pebb.with_core_(|s| s.recompute_retain_floor_());
        pebb.publish_retain_();
    }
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
    Wait,
    Error(PebbConsumerError<E>),
}

fn release_page_ref_<T, H, A>(pebb: &Pebb<T, H, A>, state: &mut ReaderState_<T>)
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    if let Option::Some(handle) = state.page_ref_.take() {
        let new_gate = handle.detach_reader_();
        if (new_gate & STATE_MASK) == STATE_EVICTED && (new_gate & READER_MASK) == 0 {
            pebb.recycle_frame_(handle);
        }
    }
}

fn advance_page_<T, H, A>(pebb: &Pebb<T, H, A>, state: &mut ReaderState_<T>, next_page: PageNo)
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    state.page_ = next_page;
    state.offset_ = 0;
    pebb.with_core_(|s| s.set_reader_page_(state.slot_, next_page));
    pebb.publish_retain_();
}

fn read_decision_inner_<T, H, A>(
    pebb: &Pebb<T, H, A>,
    state: &mut ReaderState_<T>,
    demand: &Demand<usize>,
) -> ReadDecision_<T, H::Error>
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    let cap = pebb.capacity_();
    if demand.is_empty() {
        return ReadDecision_::Error(PebbConsumerError::Drained);
    }
    if demand.min().unwrap_or(0) > cap {
        return ReadDecision_::Error(PebbConsumerError::Unsatisfiable);
    }

    loop {
        // 先把已经离开的页释放，或把游标推进到下一页；这些操作都要求没有
        // 活着的段借用（调用发生在 read 入口，段已 drop）。
        if state.page_ref_.is_some() {
            let handle = state.page_ref_.expect("checked above");
            let gate = handle.gate_();
            let page_state = gate & STATE_MASK;
            if page_state == STATE_EVICTED {
                release_page_ref_(pebb, state);
                continue;
            }
            if state.offset_ >= cap {
                release_page_ref_(pebb, state);
                advance_page_(pebb, state, state.page_.wrapping_add(1));
                continue;
            }
            let written = handle.written_();
            if matches!(page_state, STATE_SEALED | STATE_EVICTING) && state.offset_ >= written {
                release_page_ref_(pebb, state);
                advance_page_(pebb, state, state.page_.wrapping_add(1));
                continue;
            }
            break;
        } else {
            if state.offset_ >= cap {
                advance_page_(pebb, state, state.page_.wrapping_add(1));
                continue;
            }
            break;
        }
    }

    if let Option::Some(handle) = state.page_ref_ {
        let gate = handle.gate_();
        let page_state = gate & STATE_MASK;
        // 上面循环已处理 EVICTED；这里再防御一次并发状态迁移。
        if page_state == STATE_EVICTED {
            release_page_ref_(pebb, state);
            return read_decision_inner_(pebb, state, demand);
        }
        let written = handle.written_();
        let avail = written.saturating_sub(state.offset_);
        if avail > 0 {
            let min = demand.min().unwrap_or(0);
            if page_state == STATE_WRITING && avail < min {
                return ReadDecision_::Wait;
            }
            let max = demand.max().unwrap_or(usize::MAX);
            let take = core::cmp::min(avail, max);
            if take == 0 {
                return ReadDecision_::Error(PebbConsumerError::Drained);
            }
            return ReadDecision_::Hot {
                handle_: handle,
                start_: state.offset_,
                take_: take,
            };
        }
        if page_state == STATE_WRITING {
            return ReadDecision_::Wait;
        }
        // SEALED / EVICTING 的空剩余在上面已经推进过；走到这里只能说明
        // 状态在读取期间又变化了，交给调用方重试。
        return ReadDecision_::Wait;
    }

    let class = pebb.with_core_(|s| s.classify_page_(state.page_));
    match class {
        PageClass::Hot(h) => match h.try_attach_reader_() {
            Result::Ok(()) => {
                state.page_ref_ = Option::Some(h);
                read_decision_inner_(pebb, state, demand)
            }
            Result::Err(AttachError::Full) => {
                ReadDecision_::Error(PebbConsumerError::TooManyReaders { page: h.page_ })
            }
            Result::Err(AttachError::NotHot) => {
                // 状态在 classify 与 attach 之间迁移了，重新分类。
                read_decision_inner_(pebb, state, demand)
            }
        },
        PageClass::Evicting => ReadDecision_::Wait,
        PageClass::Cold => ReadDecision_::Cold {
            page_: state.page_,
            offset_: state.offset_,
        },
        PageClass::Future => {
            if pebb.is_closed_() {
                ReadDecision_::Error(PebbConsumerError::Closing)
            } else {
                ReadDecision_::Wait
            }
        }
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
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return SomeOf::new_right(PebbConsumerError::Cancelled);
        }
        let epoch = reader.shared_ref_().epoch_();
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
                let out = {
                    let pebb = reader.shared_ref_();
                    pebb.hibernator_()
                        .fault_page_async(page_, offset_, demand)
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
                        let cap = pebb.capacity_();
                        let remaining = cap.saturating_sub(offset_);
                        let max = demand.max().unwrap_or(usize::MAX);
                        let take = core::cmp::min(
                            core::cmp::min(page_data.as_ref().len(), remaining),
                            max,
                        );
                        if take == 0 {
                            return SomeOf::new_right(PebbConsumerError::Drained);
                        }
                        return SomeOf::new_left(PebbSegmRef::new_cold_(page_data, take, reader));
                    }
                    Err(PebbConsumerError::Lost { next_page }) => {
                        let next = next_page.max(page_.wrapping_add(1));
                        reader.advance_page_to_(next);
                        return SomeOf::new_right(PebbConsumerError::Lost { next_page: next });
                    }
                    Err(other) => {
                        return SomeOf::new_right(other);
                    }
                }
            }
            ReadDecision_::Wait => {
                let pebb = reader.shared_ref_();
                let cancelled = ParkAsync::new_(pebb.epoch_ref_(), pebb.waits_ref_(), epoch)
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

impl<S, T, H, A> TrBuffTryRead<T> for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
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
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    type ReadAsync<'f>
        = PebbReadAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn read_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadAsync<'f> {
        PebbReadAsync::new(self, demand)
    }
}
