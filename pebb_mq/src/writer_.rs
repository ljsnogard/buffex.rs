//! PEBB writer：写段、满页淘汰、水位背压、flush/close。

use core::{borrow::Borrow, marker::PhantomData, mem::MaybeUninit, slice};

use alloc::alloc::Allocator;

use abs_buff::{
    Demand, TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite,
    buffer::TrProducerState,
    gen_may_cancel_future,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;

use super::{
    error_::PebbProducerError,
    hib_::{TrHibernator, TrHibernatorWrite},
    item_::PebbItem,
    page_::{PageHandle, PageNo, STATE_SEALED, STATE_WRITING},
    park_::ParkAsync,
    segm_::PebbSegmMut,
    state_::Pebb,
};

type WriterMarker_<T, H, A> = PhantomData<fn() -> (T, H, A)>;

/// PEBB 写端。
///
/// writer 的 `write_async` 会在需要时推进淘汰（把满页写入 hibernator），或根据
/// reader 游标分布把新页直接写穿（绕过），并在页帧不足时挂起等待；同步
/// `try_write` 不驱动异步淘汰或绕过分配，必要时返回
/// [`PebbProducerError::Stuffed`]。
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
/// let mut seg = writer
///     .try_write(&Demand::no_more_than(1))
///     .pick_left()
///     .unwrap();
/// let _ = seg.move_items_from(&[1u8][..]);
/// ```
pub struct PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    shared_: S,
    _marker_: WriterMarker_<T, H, A>,
}

impl<S, T, H, A> PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    pub(crate) fn new_(shared: S) -> Self {
        PebbWriter {
            shared_: shared,
            _marker_: PhantomData,
        }
    }

    fn shared_ref_(&self) -> &Pebb<T, H, A> {
        self.shared_.borrow()
    }

    pub(crate) fn commit_write_(&mut self, page: PageHandle<T>, amount: usize) {
        debug_assert!(amount <= self.shared_ref_().items_per_page_());
        let written = page
            .header_()
            .written_
            .fetch_add(amount as u32, core::sync::atomic::Ordering::Release)
            as usize
            + amount;
        self.shared_ref_().notify_read_tail_commit_(written);
    }

    fn write_decision_(
        &mut self,
        demand: &Demand<usize>,
        allow_start_evict: bool,
    ) -> WriteDecision_<T, H::Error> {
        let pebb = self.shared_ref_();
        let cap = pebb.items_per_page_();
        if demand.is_empty() {
            return WriteDecision_::Error(PebbProducerError::Unsatisfiable);
        }
        if demand.min().unwrap_or(0) > cap {
            return WriteDecision_::Error(PebbProducerError::Unsatisfiable);
        }
        let max = demand.max().unwrap_or(usize::MAX);
        if max == 0 {
            return WriteDecision_::Error(PebbProducerError::Stuffed);
        }
        let mut retain_changed = false;
        let mut tail_changed = false;
        let mut future_changed = false;
        let mut future_next_page = 0u64;
        let mut bypass_new = false;

        let step = pebb.with_core_(|s| {
            if pebb.is_producer_closed_() {
                return WriteStep_::Done(WriteDecision_::Error(PebbProducerError::Closing));
            }
            if let Option::Some(handle) = s.evicting_ {
                return WriteStep_::Done(WriteDecision_::DriveEviction(handle));
            }

            let mut sealed_bypass: Option<PageHandle<T>> = Option::None;
            if let Option::Some(tail) = s.tail_ {
                if tail.state_() == STATE_WRITING && tail.written_() >= cap {
                    match tail.try_transition_(STATE_WRITING, STATE_SEALED) {
                        Result::Ok(_) => {
                            s.tail_ = Option::None;
                            retain_changed = true;
                            tail_changed = true;
                            if s.bypass_page_
                                .is_some_and(|bypass| bypass.page_ == tail.page_)
                            {
                                sealed_bypass = Option::Some(tail);
                            }
                        }
                        Result::Err(_) => {
                            return WriteStep_::Done(WriteDecision_::Wait);
                        }
                    }
                } else if tail.state_() != STATE_WRITING {
                    s.tail_ = Option::None;
                }
            }
            if let Option::Some(bypass) = sealed_bypass {
                // 绕过页写满后立即交给 hibernator，不长期占用 hot 配额。
                if let Option::Some(handle) = s.begin_eviction_(bypass, cap) {
                    retain_changed = true;
                    return WriteStep_::Done(WriteDecision_::DriveEviction(handle));
                }
                return WriteStep_::Done(WriteDecision_::Wait);
            }

            if let Option::Some(tail) = s.tail_ {
                let written = tail.written_();
                if written < cap {
                    let avail = cap - written;
                    let take = core::cmp::min(avail, max);
                    if take == 0 {
                        return WriteStep_::Done(WriteDecision_::Error(PebbProducerError::Stuffed));
                    }
                    return WriteStep_::Done(WriteDecision_::Hot {
                        handle_: tail,
                        start_: written,
                        take_: take,
                    });
                }
                return WriteStep_::Done(WriteDecision_::Wait);
            }

            if s.hot_len_() >= s.high_water_ {
                if allow_start_evict {
                    if let Option::Some(victim) = s.eviction_victim_(cap) {
                        if s.should_bypass_new_page_(victim) && s.available_frame_slots_() > 0 {
                            bypass_new = true;
                        } else if let Option::Some(handle) = s.begin_eviction_(victim, cap) {
                            retain_changed = true;
                            return WriteStep_::Done(WriteDecision_::DriveEviction(handle));
                        }
                    }
                } else {
                    return WriteStep_::Done(WriteDecision_::Wait);
                }
            }

            let page = s.next_page_;
            if let Option::Some(handle) = s.take_free_frame_(page) {
                if bypass_new {
                    s.bypass_page_ = Option::Some(handle);
                    s.note_bypass_();
                }
                retain_changed = true;
                tail_changed = true;
                future_changed = true;
                future_next_page = page.wrapping_add(1);
                let take = core::cmp::min(cap, max);
                if take == 0 {
                    return WriteStep_::Done(WriteDecision_::Error(PebbProducerError::Stuffed));
                }
                return WriteStep_::Done(WriteDecision_::Hot {
                    handle_: handle,
                    start_: 0,
                    take_: take,
                });
            }

            if s.reserve_new_frame_() {
                return WriteStep_::NeedPage {
                    page_: page,
                    bypass_: bypass_new,
                };
            }

            WriteStep_::Done(WriteDecision_::Wait)
        });

        match step {
            WriteStep_::Done(decision) => {
                if retain_changed {
                    pebb.publish_retain_();
                }
                if tail_changed {
                    pebb.notify_read_tail_();
                }
                if future_changed {
                    pebb.notify_read_future_(future_next_page);
                }
                decision
            }
            WriteStep_::NeedPage {
                page_: page,
                bypass_: bypass,
            } => {
                let header = match pebb.alloc_page_() {
                    Result::Ok(header) => header,
                    Result::Err(()) => {
                        pebb.with_core_(|s| s.cancel_frame_reservation_());
                        if retain_changed {
                            pebb.publish_retain_();
                        }
                        if tail_changed {
                            pebb.notify_read_tail_();
                        }
                        if future_changed {
                            pebb.notify_read_future_(future_next_page);
                        }
                        return WriteDecision_::Error(PebbProducerError::OutOfMemory);
                    }
                };
                let decision = pebb.with_core_(|s| {
                    let handle = s.install_new_frame_(page, header);
                    if bypass {
                        s.bypass_page_ = Option::Some(handle);
                        s.note_bypass_();
                    }
                    let take = core::cmp::min(cap, max);
                    if take == 0 {
                        return WriteDecision_::Error(PebbProducerError::Stuffed);
                    }
                    WriteDecision_::Hot {
                        handle_: handle,
                        start_: 0,
                        take_: take,
                    }
                });
                pebb.publish_retain_();
                pebb.notify_read_tail_();
                pebb.notify_read_future_(page.wrapping_add(1));
                decision
            }
        }
    }

    fn try_write_<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<PebbSegmMut<'f, S, T, H, A>, PebbProducerError<H::Error>> {
        match self.write_decision_(demand, false) {
            WriteDecision_::Hot {
                handle_,
                start_,
                take_,
            } => {
                // SAFETY: 页面由 writer 的尾页所有权钉住，`start_+take_`
                // 不超过该页容量；返回的写段只在本次 `&mut self` 借用期间
                // 有效。
                let slice = unsafe {
                    let ptr = handle_.data_.as_ptr().add(start_).cast::<MaybeUninit<T>>();
                    slice::from_raw_parts_mut(ptr, take_)
                };
                SomeOf::new_left(PebbSegmMut::new_(slice, handle_, self))
            }
            WriteDecision_::DriveEviction(_) | WriteDecision_::Wait => {
                SomeOf::new_right(PebbProducerError::Stuffed)
            }
            WriteDecision_::Error(err) => SomeOf::new_right(err),
        }
    }

    fn pending_evict_(&self) -> Option<PageHandle<T>> {
        self.shared_ref_().with_core_(|s| s.evicting_)
    }
}

impl<S, T, H, A> Drop for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        // writer 句柄本身不持有核心状态；它在退出时保留尾页与待淘汰状态，
        // 以便重新 split 出的 writer 或被取消的异步调用继续推进。
    }
}

enum WriteStep_<T, E> {
    Done(WriteDecision_<T, E>),
    NeedPage { page_: PageNo, bypass_: bool },
}

enum WriteDecision_<T, E> {
    Hot {
        handle_: PageHandle<T>,
        start_: usize,
        take_: usize,
    },
    DriveEviction(PageHandle<T>),
    Wait,
    Error(PebbProducerError<E>),
}

/// 推进当前待淘汰页：先按页号顺序预写更旧的 hot 页，再写目标页并完成淘汰。
///
/// hibernator 当前要求页号连续提交；绕过页可能比仍留在 hot cache 的旧页更
/// 早进入淘汰，因此这里在真正写目标页前，把 `persisted_through_` 到目标页
/// 之间的完整 `SEALED` 页按序写入但保持其 hot 状态。取消或失败时持久化上界
/// 不越过未完成页，后续重试仍从同一页开始。
async fn drive_eviction_async<S, T, H, A, K>(
    writer: &mut PebbWriter<S, T, H, A>,
    handle: PageHandle<T>,
    cancel: &K,
) -> Result<(), PebbProducerError<H::Error>>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
    K: TrCancellationToken,
{
    let cap = writer.shared_ref_().items_per_page_();
    let page_bytes = cap.saturating_mul(core::mem::size_of::<T>());
    loop {
        if cancel.is_cancelled() {
            return Result::Err(PebbProducerError::Cancelled);
        }
        let next_page = writer.shared_ref_().persisted_through_();
        if next_page >= handle.page_ {
            break;
        }
        let Some(page_handle) = writer
            .shared_ref_()
            .with_core_(|s| s.persist_handle_(next_page, cap))
        else {
            debug_assert!(
                false,
                "missing sealed hot page {next_page} while persisting before {}",
                handle.page_
            );
            return Result::Err(PebbProducerError::Stuffed);
        };
        // SAFETY: 完整 SEALED 页内容不可变，且仍由页帧持有；写端唯一。
        let data =
            unsafe { slice::from_raw_parts(page_handle.data_.as_ptr().cast::<u8>(), page_bytes) };
        let out = {
            let pebb = writer.shared_ref_();
            // SAFETY: `PebbWriter` 是唯一写者句柄，当前调用持有 `&mut self`。
            let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
            hib.write_page_async(page_handle.page_, data)
                .may_cancel_with(cancel.child_token())
                .await
        };
        match out {
            Result::Ok(()) => {
                writer
                    .shared_ref_()
                    .with_core_(|s| s.mark_persisted_(page_handle.page_));
                if cancel.is_cancelled() {
                    return Result::Err(PebbProducerError::Cancelled);
                }
            }
            Result::Err(err) => {
                if cancel.is_cancelled() {
                    return Result::Err(PebbProducerError::Cancelled);
                }
                return Result::Err(PebbProducerError::Hibernator(err));
            }
        }
    }

    if handle.page_ >= writer.shared_ref_().persisted_through_() {
        // SAFETY: EVICTING 页已写满且内容不可变；该页由 producer 的淘汰
        // 状态钉住，直到写入成功后才可能进入回收流程。
        let data = unsafe { slice::from_raw_parts(handle.data_.as_ptr().cast::<u8>(), page_bytes) };
        let out = {
            let pebb = writer.shared_ref_();
            // SAFETY: `PebbWriter` 是唯一写者句柄，当前调用持有 `&mut self`。
            let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
            hib.write_page_async(handle.page_, data)
                .may_cancel_with(cancel.child_token())
                .await
        };
        match out {
            Result::Ok(()) => {
                writer
                    .shared_ref_()
                    .with_core_(|s| s.mark_persisted_(handle.page_));
                writer.shared_ref_().finish_eviction_(handle);
                if cancel.is_cancelled() {
                    return Result::Err(PebbProducerError::Cancelled);
                }
            }
            Result::Err(err) => {
                if cancel.is_cancelled() {
                    return Result::Err(PebbProducerError::Cancelled);
                }
                return Result::Err(PebbProducerError::Hibernator(err));
            }
        }
    } else {
        writer.shared_ref_().finish_eviction_(handle);
        if cancel.is_cancelled() {
            return Result::Err(PebbProducerError::Cancelled);
        }
    }
    Result::Ok(())
}

#[gen_may_cancel_future(PebbWrite, pub, new(pub(super)))]
async fn pebb_write_async<'f, S, T, H, A, K>(
    writer: &'f mut PebbWriter<S, T, H, A>,
    demand: &'f Demand<usize>,
    cancel: K,
) -> SomeOf<PebbSegmMut<'f, S, T, H, A>, PebbProducerError<H::Error>>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return SomeOf::new_right(PebbProducerError::Cancelled);
        }
        let pebb = writer.shared_ref_();
        let epoch = pebb.write_epoch_();
        match writer.write_decision_(demand, true) {
            WriteDecision_::Hot {
                handle_,
                start_,
                take_,
            } => {
                // SAFETY: 同 `try_write_`。
                let slice = unsafe {
                    let ptr = handle_.data_.as_ptr().add(start_).cast::<MaybeUninit<T>>();
                    slice::from_raw_parts_mut(ptr, take_)
                };
                return SomeOf::new_left(PebbSegmMut::new_(slice, handle_, writer));
            }
            WriteDecision_::DriveEviction(handle) => {
                if let Result::Err(err) = drive_eviction_async(writer, handle, &cancel).await {
                    return SomeOf::new_right(err);
                }
            }
            WriteDecision_::Wait => {
                let pebb = writer.shared_ref_();
                let cancelled =
                    ParkAsync::new_(pebb.write_epoch_ref_(), pebb.write_waits_(), epoch, 0)
                        .may_cancel_with(cancel.child_token())
                        .await;
                if cancelled {
                    return SomeOf::new_right(PebbProducerError::Cancelled);
                }
            }
            WriteDecision_::Error(err) => {
                return SomeOf::new_right(err);
            }
        }
    }
}

// 宏需要显式的生命周期名来生成 future 类型；这里只有一个引用参数，clippy 会建议省略。
#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(PebbFlush, pub, new(pub(super)))]
async fn pebb_flush_async<'f, S, T, H, A, K>(
    writer: &'f mut PebbWriter<S, T, H, A>,
    cancel: K,
) -> Result<(), PebbProducerError<H::Error>>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return Result::Err(PebbProducerError::Cancelled);
        }
        let Some(handle) = writer.pending_evict_() else {
            break;
        };
        drive_eviction_async(writer, handle, &cancel).await?;
    }
    let out = {
        let pebb = writer.shared_ref_();
        // SAFETY: 写端由唯一 writer 句柄独占。
        let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
        hib.flush_async()
            .may_cancel_with(cancel.child_token())
            .await
    };
    match out {
        Result::Ok(()) => Result::Ok(()),
        Result::Err(err) => {
            if cancel.is_cancelled() {
                Result::Err(PebbProducerError::Cancelled)
            } else {
                Result::Err(PebbProducerError::Hibernator(err))
            }
        }
    }
}

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(PebbClose, pub, new(pub(super)))]
async fn pebb_close_async<'f, S, T, H, A, K>(
    writer: &'f mut PebbWriter<S, T, H, A>,
    cancel: K,
) -> Result<(), PebbProducerError<H::Error>>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return Result::Err(PebbProducerError::Cancelled);
        }
        let Some(handle) = writer.pending_evict_() else {
            break;
        };
        drive_eviction_async(writer, handle, &cancel).await?;
    }
    let out = {
        let pebb = writer.shared_ref_();
        // SAFETY: 写端由唯一 writer 句柄独占。
        let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
        hib.close_async()
            .may_cancel_with(cancel.child_token())
            .await
    };
    match out {
        Result::Ok(()) => {
            writer.shared_ref_().close_producer_sync_();
            Result::Ok(())
        }
        Result::Err(err) => {
            if cancel.is_cancelled() {
                Result::Err(PebbProducerError::Cancelled)
            } else {
                Result::Err(PebbProducerError::Hibernator(err))
            }
        }
    }
}

impl<S, T, H, A> TrBuffTryWrite<T> for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type SegmMut<'f>
        = PebbSegmMut<'f, S, T, H, A>
    where
        Self: 'f;

    type Err = PebbProducerError<H::Error>;

    fn try_write<'f>(&'f mut self, demand: &Demand<usize>) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        self.try_write_(demand)
    }
}

impl<S, T, H, A> TrBuffWrite<T> for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type WriteAsync<'f>
        = PebbWriteAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn write_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::WriteAsync<'f> {
        PebbWriteAsync::new(self, demand)
    }
}

impl<S, T, H, A> TrProducerState for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    /// 返回当前无需等待即可继续写入的容量提示，以及是否所有 reader 已关闭。
    fn producer_state(&self) -> Option<(usize, bool)> {
        let pebb = self.shared_ref_();
        Option::Some((pebb.producer_free_items_(), pebb.readers_closed_()))
    }
}

impl<S, T, H, A> TrBuffTryFlush<T> for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn try_flush(&mut self) -> Result<(), Self::Err> {
        if self.pending_evict_().is_some() {
            return Result::Err(PebbProducerError::Stuffed);
        }
        let pebb = self.shared_ref_();
        // SAFETY: `try_flush` 接收 `&mut self`，写端由唯一 writer 句柄独占。
        let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
        hib.try_flush().map_err(PebbProducerError::Hibernator)
    }

    fn close(&mut self) -> Result<(), Self::Err> {
        if self.pending_evict_().is_some() {
            return Result::Err(PebbProducerError::Stuffed);
        }
        let pebb = self.shared_ref_();
        // SAFETY: `close` 接收 `&mut self`，写端由唯一 writer 句柄独占。
        let hib = unsafe { &mut *pebb.hib_writer_ptr_() };
        hib.close().map_err(PebbProducerError::Hibernator)?;
        self.shared_ref_().close_producer_sync_();
        Result::Ok(())
    }
}

impl<S, T, H, A> TrBuffFlush<T> for PebbWriter<S, T, H, A>
where
    S: Borrow<Pebb<T, H, A>>,
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    type FlushAsync<'f>
        = PebbFlushAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        PebbFlushAsync::new(self)
    }

    type CloseAsync<'f>
        = PebbCloseAsync<'f, 'f, S, T, H, A>
    where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        PebbCloseAsync::new(self)
    }
}
