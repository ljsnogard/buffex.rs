//! PEBB reader：独立页游标、try_clone、hot/冷页读取与 `TrBuffRead` 实现。

use core::{borrow::Borrow, marker::PhantomData};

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
    page_::{
        AttachError, PageHandle, PageNo, READER_MASK, STATE_EVICTED, STATE_EVICTING, STATE_MASK,
        STATE_SEALED, STATE_WRITING,
    },
    park_::ParkAsync,
    segm_::PebbSegmRef,
    state_::{PageClass, Pebb},
};

/// Reader 的本地状态：页号、页内偏移，以及当前登记到的页句柄（若页仍在
/// 页帧中）。reader 自己管理每页读取进度，核心不再维护 reader 槽位数组。
struct ReaderState_<T> {
    page_: PageNo,
    offset_: usize,
    page_ref_: Option<PageHandle<T>>,
}

type ReaderMarker_<T, H, A> = PhantomData<fn() -> (T, H, A)>;

/// PEBB 读端。
///
/// 每个 reader 独立维护当前页与页内偏移；reader 从最旧 hot page 开始读。
/// 当前页被淘汰后，reader 在冷页时转向 hibernator；黑洞 hibernator 会把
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
    A: Allocator,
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
    A: Allocator,
{
    pub(crate) fn new_(shared: S) -> Result<Self, PebbConsumerError<H::Error>> {
        let pebb = shared.borrow();
        let (page, page_ref) = pebb.with_core_(|s| {
            let mut handle = s.oldest_hot_handle_();
            loop {
                match handle {
                    Option::Some(h) => match h.try_attach_reader_() {
                        Result::Ok(()) => {
                            let page = h.page_;
                            s.recompute_retain_floor_();
                            return Result::Ok((page, Option::Some(h)));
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
                        return Result::Ok((s.next_page_, Option::None));
                    }
                }
            }
        })?;
        if page_ref.is_some() {
            pebb.publish_retain_();
        }
        pebb.add_reader_();
        Ok(PebbReader {
            shared_: shared,
            state_: ReaderState_ {
                page_: page,
                offset_: 0,
                page_ref_: page_ref,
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
    /// 登记到该页，首次读取时会走冷页路径。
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
        let (page, offset, page_ref) = pebb.with_core_(|s| {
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
            if page_ref.is_some() {
                s.recompute_retain_floor_();
            }
            Result::Ok((self.state_.page_, self.state_.offset_, page_ref))
        })?;
        if page_ref.is_some() {
            pebb.publish_retain_();
        }
        pebb.add_reader_();
        Ok(PebbReader {
            shared_: self.shared_.clone(),
            state_: ReaderState_ {
                page_: page,
                offset_: offset,
                page_ref_: page_ref,
            },
            _marker_: PhantomData,
        })
    }

    fn shared_ref_(&self) -> &Pebb<T, H, A> {
        self.shared_.borrow()
    }

    pub(crate) fn commit_read_(&mut self, amount: usize) {
        debug_assert!(self.state_.offset_ + amount <= self.shared_ref_().items_per_page_());
        self.state_.offset_ += amount;
    }

    fn skip_to_page_(&mut self, next_page: PageNo) {
        self.release_page_ref_();
        self.state_.page_ = next_page;
        self.state_.offset_ = 0;
    }

    fn release_page_ref_(&mut self) {
        if let Option::Some(handle) = self.state_.page_ref_.take() {
            let new_gate = handle.detach_reader_();
            if (new_gate & STATE_MASK) == STATE_EVICTED && (new_gate & READER_MASK) == 0 {
                self.shared_ref_().recycle_frame_(handle);
            } else {
                self.shared_ref_().refresh_retain_();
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
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator,
{
    fn drop(&mut self) {
        self.release_page_ref_();
        self.shared_ref_().remove_reader_();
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

fn release_page_ref_<T, H, A>(pebb: &Pebb<T, H, A>, state: &mut ReaderState_<T>)
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator,
{
    if let Option::Some(handle) = state.page_ref_.take() {
        let new_gate = handle.detach_reader_();
        if (new_gate & STATE_MASK) == STATE_EVICTED && (new_gate & READER_MASK) == 0 {
            pebb.recycle_frame_(handle);
        } else {
            pebb.refresh_retain_();
        }
    }
}

fn read_decision_inner_<T, H, A>(
    pebb: &Pebb<T, H, A>,
    state: &mut ReaderState_<T>,
    demand: &Demand<usize>,
) -> ReadDecision_<T, H::Error>
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator,
{
    let cap = pebb.items_per_page_();
    if demand.is_empty() {
        return ReadDecision_::Error(PebbConsumerError::Drained);
    }
    if demand.min().unwrap_or(0) > cap {
        return ReadDecision_::Error(PebbConsumerError::Unsatisfiable);
    }

    loop {
        // 先把已经离开的页释放，或把游标推进到下一页；这些操作都要求没有
        // 活着的段借用（调用发生在 read 入口，段已 drop）。
        if let Option::Some(handle) = state.page_ref_ {
            let gate = handle.gate_();
            let page_state = gate & STATE_MASK;
            let written = handle.written_();
            if state.offset_ >= cap {
                release_page_ref_(pebb, state);
                state.page_ = state.page_.wrapping_add(1);
                state.offset_ = 0;
                continue;
            }
            if page_state == STATE_EVICTED {
                if state.offset_ >= written {
                    release_page_ref_(pebb, state);
                    state.page_ = state.page_.wrapping_add(1);
                    state.offset_ = 0;
                    continue;
                }
                // 已淘汰但仍保留页帧的页：继续保留 reader 登记，异步冷页
                // 读取该页；读完后再释放登记并前进。
                break;
            }
            if matches!(page_state, STATE_SEALED | STATE_EVICTING) && state.offset_ >= written {
                release_page_ref_(pebb, state);
                state.page_ = state.page_.wrapping_add(1);
                state.offset_ = 0;
                continue;
            }
            break;
        } else {
            if state.offset_ >= cap {
                state.page_ = state.page_.wrapping_add(1);
                state.offset_ = 0;
                continue;
            }
            break;
        }
    }

    if let Option::Some(handle) = state.page_ref_ {
        let gate = handle.gate_();
        let page_state = gate & STATE_MASK;
        if page_state == STATE_EVICTED {
            // 页已交给 hibernator；保留页登记作为 reader 进度锚点，直到本页
            // 读完（offset 达到 written）再从冷页路径取下一段。
            return ReadDecision_::Cold {
                page_: state.page_,
                offset_: state.offset_,
            };
        }
        let written = handle.written_();
        let avail = written.saturating_sub(state.offset_);
        if avail > 0 {
            let min = demand.min().unwrap_or(0);
            if page_state == STATE_WRITING && avail < min {
                return ReadDecision_::Wait(ReadWait_::Tail);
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
            return ReadDecision_::Wait(ReadWait_::Tail);
        }
        // SEALED / EVICTING 的空剩余在上面已经推进过；走到这里只能说明
        // 状态在读取期间又变化了，交给调用方重试。
        return ReadDecision_::Wait(ReadWait_::Tail);
    }

    let class = pebb.with_core_(|s| s.classify_page_(state.page_));
    match class {
        PageClass::Hot(h) => match h.try_attach_reader_() {
            Result::Ok(()) => {
                state.page_ref_ = Option::Some(h);
                pebb.refresh_retain_();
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
        PageClass::Evicting => ReadDecision_::Wait(ReadWait_::Evicting),
        PageClass::Cold => ReadDecision_::Cold {
            page_: state.page_,
            offset_: state.offset_,
        },
        PageClass::Future => {
            if pebb.is_producer_closed_() {
                ReadDecision_::Error(PebbConsumerError::Closing)
            } else {
                ReadDecision_::Wait(ReadWait_::Future)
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
    A: Allocator,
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
                let out = {
                    let pebb = reader.shared_ref_();
                    pebb.hib_reader_()
                        .read_page_async(page_, offset_, demand)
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
                let key = match reason {
                    ReadWait_::Tail => {
                        let min = demand.min().unwrap_or(0).max(1) as u64;
                        (reader.state_.offset_ as u64).saturating_add(min)
                    }
                    ReadWait_::Evicting | ReadWait_::Future => reader.state_.page_,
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
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator,
{
    /// 返回从当前 reader 游标到已生产末尾的逻辑剩余元素数，以及生产端是否关闭。
    fn consumer_state(&self) -> Option<(usize, bool)> {
        let pebb = self.shared_ref_();
        Option::Some(pebb.consumer_state_snapshot_(self.state_.page_, self.state_.offset_))
    }
}

impl<S, T, H, A> TrBuffTryRead<T> for PebbReader<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator,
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
    A: Allocator,
{
    type ReadAsync<'f>
        = PebbReadAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn read_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadAsync<'f> {
        PebbReadAsync::new(self, demand)
    }
}
