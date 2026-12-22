//! 线程间共享的控制页、内存页缓存、请求节点与等待原语。
//!
//! 这里刻意不使用 `Arc`、`Vec`、`VecDeque` 或任何小块分配：控制状态放在一页
//! 标准大小的控制页里，内存页用页头串成侵入式链表，读写请求节点内嵌在调用方的
//! future 中。所有共享结构都由控制页里的互斥锁保护。

use core::{
    future::Future,
    marker::PhantomPinned,
    mem::{align_of, size_of},
    pin::Pin,
    ptr::NonNull,
    task::{Context, Poll, Waker},
};
use std::sync::{Condvar, Mutex, MutexGuard};

use pebb_mq::{PageLayout, PageNo, PebbConsumerError};

use crate::{
    error_::HibernatorError,
    format_::FileFormat_,
    frame_::{FrameHeader_, frame_align_for_align_, frame_data_offset_for_align_},
};

/// 从共享控制页取得的互斥锁；锁中毒时取回内部状态。
pub(crate) fn lock_shared_(shared: &SharedPage_) -> MutexGuard<'_, Inner_> {
    match shared.inner_.lock() {
        Result::Ok(guard) => guard,
        Result::Err(poisoned) => poisoned.into_inner(),
    }
}

/// 条件变量等待；锁中毒时同样取回内部状态。
pub(crate) fn wait_cond_<'a, T>(cond: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    match cond.wait(guard) {
        Result::Ok(guard) => guard,
        Result::Err(poisoned) => poisoned.into_inner(),
    }
}

/// 让调度线程重新检查队列/页缓存。
pub(crate) fn notify_worker_(inner: &mut Inner_, cond: &Condvar) {
    inner.epoch_ = inner.epoch_.wrapping_add(1);
    cond.notify_all();
}

/// 一个已经从内存页窗口借出的只读视图。
///
/// 视图持有共享控制页的一个外部引用，并在对应内存页的页头上登记一个 pin。
/// Drop 时在锁内同时归还 pin 与外部引用，因此它可以把“读者释放页”送回调度
/// 线程，同时保证内存页与控制页不会早于 `Page` 释放。
pub(crate) struct PageView_ {
    pub(crate) frame_: NonNull<FrameHeader_>,
    pub(crate) shared_: NonNull<SharedPage_>,
    /// 帧数据区起点相对帧页首的字节偏移。
    pub(crate) data_offset_: usize,
    /// 视图在数据区内的元素偏移。
    pub(crate) item_offset_: usize,
    /// 视图元素长度。
    pub(crate) item_count_: usize,
}

impl PageView_ {
    pub(crate) unsafe fn new_unchecked_(
        frame: NonNull<FrameHeader_>,
        shared: NonNull<SharedPage_>,
        data_offset: usize,
        item_offset: usize,
        item_count: usize,
    ) -> Self {
        PageView_ {
            frame_: frame,
            shared_: shared,
            data_offset_: data_offset,
            item_offset_: item_offset,
            item_count_: item_count,
        }
    }
}

impl Drop for PageView_ {
    fn drop(&mut self) {
        // SAFETY: 视图持有共享控制页引用，控制页在最后一个外部引用释放前不会
        // 被调度线程释放；页帧由该视图的 pin 保护。
        unsafe {
            let shared = self.shared_.as_ref();
            let mut inner = lock_shared_(shared);
            let frame = self.frame_.as_ptr();
            (*frame).pins_ = (*frame).pins_.saturating_sub(1);
            inner.external_refs_ = inner.external_refs_.saturating_sub(1);
            notify_worker_(&mut inner, &shared.cond_);
        }
    }
}

// SAFETY: 视图中的指针指向受 pin 保护的页帧和由外部引用保护的控制页；跨线程
// 访问页帧元数据与释放都会先取得控制页互斥锁，数据在 pin 期间只读。
unsafe impl Send for PageView_ {}
unsafe impl Sync for PageView_ {}

/// 一个挂起在共享读队列里的冷页请求。
///
/// 节点内嵌在调用方的 future 中，地址在第一次注册后不再移动（结构里放
/// `PhantomPinned`）。Drop 时在共享锁内从队列摘除；调度线程从不会在锁外保留
/// 节点指针，因此正常取消不会产生悬垂链接。
pub(crate) struct ReadNode_ {
    pub(crate) shared_: NonNull<SharedPage_>,
    pub(crate) prev_: *mut ReadNode_,
    pub(crate) next_: *mut ReadNode_,
    pub(crate) queued_: bool,
    pub(crate) page_: PageNo,
    pub(crate) offset_items_: usize,
    pub(crate) required_items_: usize,
    pub(crate) remaining_items_: usize,
    pub(crate) max_items_: usize,
    pub(crate) result_: Option<Result<PageView_, PebbConsumerError<HibernatorError>>>,
    pub(crate) waker_: Option<Waker>,
    pub(crate) _pinned_: PhantomPinned,
}

impl ReadNode_ {
    pub(crate) fn new_(
        shared: NonNull<SharedPage_>,
        page: PageNo,
        offset_items: usize,
        required_items: usize,
        remaining_items: usize,
        max_items: usize,
    ) -> Self {
        ReadNode_ {
            shared_: shared,
            prev_: core::ptr::null_mut(),
            next_: core::ptr::null_mut(),
            queued_: false,
            page_: page,
            offset_items_: offset_items,
            required_items_: required_items,
            remaining_items_: remaining_items,
            max_items_: max_items,
            result_: None,
            waker_: None,
            _pinned_: PhantomPinned,
        }
    }
}

impl Drop for ReadNode_ {
    fn drop(&mut self) {
        // SAFETY: 节点位于借用了读写句柄的 future 中；句柄在该 future 存活期间
        // 不会释放控制页。
        unsafe {
            let shared = self.shared_.as_ref();
            let mut inner = lock_shared_(shared);
            if self.queued_ {
                unlink_read_(&mut inner, self as *mut ReadNode_);
            }
        }
        // `result_` 中的 `PageView_` 在此后自动 drop，并自行归还 pin 与引用。
    }
}

// SAFETY: 节点由 future 独占；它在 future 被 pin 后不再移动。调度线程和 future
// 的 poll/Drop 都只在控制页互斥锁内访问节点字段，跨线程移动的是整个 future 的
// 所有权而不是并发访问节点本身。
unsafe impl Send for ReadNode_ {}

/// 一个挂起在共享写队列里的写块请求。
pub(crate) struct WriteNode_ {
    pub(crate) shared_: NonNull<SharedPage_>,
    pub(crate) prev_: *mut WriteNode_,
    pub(crate) next_: *mut WriteNode_,
    pub(crate) queued_: bool,
    pub(crate) in_flight_: bool,
    pub(crate) reserves_frame_: bool,
    pub(crate) id_: u64,
    pub(crate) disk_offset_: u64,
    pub(crate) byte_len_: usize,
    pub(crate) result_: Option<Result<(), HibernatorError>>,
    pub(crate) waker_: Option<Waker>,
    pub(crate) _pinned_: PhantomPinned,
}

impl WriteNode_ {
    pub(crate) fn new_(
        shared: NonNull<SharedPage_>,
        id: u64,
        disk_offset: u64,
        byte_len: usize,
    ) -> Self {
        WriteNode_ {
            shared_: shared,
            prev_: core::ptr::null_mut(),
            next_: core::ptr::null_mut(),
            queued_: false,
            in_flight_: false,
            reserves_frame_: false,
            id_: id,
            disk_offset_: disk_offset,
            byte_len_: byte_len,
            result_: None,
            waker_: None,
            _pinned_: PhantomPinned,
        }
    }
}

impl Drop for WriteNode_ {
    fn drop(&mut self) {
        let mut wake_writer: Option<Waker> = None;
        // SAFETY: 节点位于借用了读写句柄的 future 中；句柄在该 future 存活期间
        // 不会释放控制页。
        unsafe {
            let shared = self.shared_.as_ref();
            let mut inner = lock_shared_(shared);
            if self.queued_ {
                unlink_write_(&mut inner, self as *mut WriteNode_);
            }
            if self.reserves_frame_ {
                self.reserves_frame_ = false;
                inner.writer_busy_ = false;
                wake_writer = inner.writer_waker_.take();
            }
        }
        if let Some(waker) = wake_writer {
            waker.wake();
        }
    }
}

// SAFETY: 同 `ReadNode_`；写节点的帧保留标记和结果同样只在控制页互斥锁内修改。
unsafe impl Send for WriteNode_ {}

/// 控制页内的全部共享状态。
///
/// 这个结构只被 [`SharedPage_`] 中的互斥锁保护。链表字段全部是裸指针，只在
/// 持锁时解引用；内存页本身由本结构在创建时通过 `A` 申请，并在调度线程退出时
/// 统一释放。
pub(crate) struct Inner_ {
    pub(crate) external_refs_: usize,
    pub(crate) epoch_: u64,
    pub(crate) page_bytes_: usize,
    pub(crate) frame_align_: usize,
    pub(crate) frame_data_offset_: usize,
    pub(crate) frame_bytes_: usize,
    pub(crate) layout_: PageLayout,
    pub(crate) upstream_items_per_page_: Option<usize>,
    pub(crate) read_capacity_items_: usize,
    pub(crate) format_: FileFormat_,
    pub(crate) slice_count_: u64,

    pub(crate) all_frames_: *mut FrameHeader_,
    pub(crate) free_frames_: *mut FrameHeader_,
    pub(crate) cache_head_: *mut FrameHeader_,
    pub(crate) cache_tail_: *mut FrameHeader_,
    pub(crate) writer_frame_: *mut FrameHeader_,
    pub(crate) writer_busy_: bool,
    pub(crate) writer_waker_: Option<Waker>,

    pub(crate) read_head_: *mut ReadNode_,
    pub(crate) read_tail_: *mut ReadNode_,
    pub(crate) write_head_: *mut WriteNode_,
    pub(crate) write_tail_: *mut WriteNode_,
    pub(crate) write_in_flight_: bool,
    pub(crate) next_write_id_: u64,

    pub(crate) committed_pages_: PageNo,
    pub(crate) closed_: bool,
    pub(crate) retain_floor_: PageNo,
    pub(crate) clock_: u64,

    pub(crate) read_ios_: u64,
    pub(crate) write_ios_: u64,
    pub(crate) read_hits_: u64,
}

// SAFETY: `Inner_` 只被 `Mutex` 保护；其中的裸指针指向 pinned 节点和预先分配、
// 在控制页存活期间有效的页帧，所有解引用都在持锁时进行。
unsafe impl Send for Inner_ {}

/// 一页标准大小的控制页。
///
/// 申请时整个对象连同它的页头之外的内容一起放在一页里；页外没有 `Arc` 控制块。
pub(crate) struct SharedPage_ {
    pub(crate) inner_: Mutex<Inner_>,
    pub(crate) cond_: Condvar,
}

/// 某个 `Page`/句柄对控制页的引用。`Drop` 时归还引用；最后一个外部引用归还
/// 后，调度线程会看到 `external_refs_ == 0` 并释放所有页。
pub(crate) struct PagePtr_ {
    ptr_: NonNull<SharedPage_>,
}

impl PagePtr_ {
    /// 接管一个已经存在的引用（创建流程初始化为 1）。
    ///
    /// # Safety
    ///
    /// 调用方必须确实持有一个外部引用。
    pub(crate) unsafe fn from_existing_(ptr: NonNull<SharedPage_>) -> Self {
        PagePtr_ { ptr_: ptr }
    }

    pub(crate) fn ptr_(&self) -> NonNull<SharedPage_> {
        self.ptr_
    }

    /// 新增一个外部引用。
    pub(crate) fn clone_ref_(&self) -> Self {
        // SAFETY: 当前对象持有引用，控制页在至少一个引用存在时有效。
        unsafe {
            let shared = self.ptr_.as_ref();
            let mut inner = lock_shared_(shared);
            inner.external_refs_ = inner.external_refs_.saturating_add(1);
        }
        PagePtr_ { ptr_: self.ptr_ }
    }
}

impl Drop for PagePtr_ {
    fn drop(&mut self) {
        // SAFETY: 本对象持有一个外部引用，控制页在最后一个引用释放前有效。
        unsafe {
            let shared = self.ptr_.as_ref();
            let mut inner = lock_shared_(shared);
            inner.external_refs_ = inner.external_refs_.saturating_sub(1);
            notify_worker_(&mut inner, &shared.cond_);
        }
    }
}

// SAFETY: `SharedPtr_` 持有一个外部引用，因此控制页在它存活期间不会释放；
// 引用计数和所有共享数据都通过控制页互斥锁访问。
unsafe impl Send for PagePtr_ {}
unsafe impl Sync for PagePtr_ {}

/// 控制页的非拥有访问指针，供跨 `await` 的 future 状态持有。
///
/// 它不持有外部引用；调用方必须保证同一访问路径上至少有一个 [`SharedPtr_`]
/// 或 `PageView_` 保持着控制页。future 借用读写句柄时满足这个条件。
#[derive(Clone, Copy)]
pub(crate) struct SharedAccess_ {
    ptr_: NonNull<SharedPage_>,
}

impl SharedAccess_ {
    pub(crate) fn new_(ptr: NonNull<SharedPage_>) -> Self {
        SharedAccess_ { ptr_: ptr }
    }

    pub(crate) fn get_(&self) -> NonNull<SharedPage_> {
        self.ptr_
    }

    /// # Safety
    ///
    /// 调用方必须保证控制页的外部引用仍被持有。
    pub(crate) unsafe fn as_ref_(&self) -> &SharedPage_ {
        // SAFETY: 由调用方保证。
        unsafe { self.ptr_.as_ref() }
    }
}

// SAFETY: 访问指针本身不提供生命周期延长；控制页的有效性由句柄/页面引用计数
// 保证，内部共享状态都由控制页互斥锁保护。
unsafe impl Send for SharedAccess_ {}
unsafe impl Sync for SharedAccess_ {}

#[cfg(test)]
impl PagePtr_ {
    pub(crate) fn stats_(&self) -> (u64, u64, u64) {
        // SAFETY: 本对象持有引用，控制页有效。
        let shared = unsafe { self.ptr_.as_ref() };
        let inner = lock_shared_(shared);
        (inner.read_ios_, inner.write_ios_, inner.read_hits_)
    }
}

/// 把一个裸指针送入工作线程的薄包装。
pub(crate) struct SendPtr_<T: ?Sized> {
    ptr_: *mut T,
}

impl<T: ?Sized> SendPtr_<T> {
    pub(crate) fn new_(ptr: *mut T) -> Self {
        SendPtr_ { ptr_: ptr }
    }

    pub(crate) fn get_(self) -> *mut T {
        self.ptr_
    }
}

// SAFETY: 这个包装只用于创建/关闭握手和初始化参数的传递，调用方保证被指向的
// 对象（路径参数、栈上初始化信号或控制页槽位）在约定窗口内有效；包装本身不解
// 引用指针，也不提供任何生命周期延长。
unsafe impl<T: ?Sized> Send for SendPtr_<T> {}

/// 创建流程使用的同步握手：工作线程报告文件是否打开成功。
pub(crate) struct InitSignal_ {
    state_: Mutex<Option<Result<(), HibernatorError>>>,
    cond_: Condvar,
}

impl InitSignal_ {
    pub(crate) fn new_() -> Self {
        InitSignal_ {
            state_: Mutex::new(None),
            cond_: Condvar::new(),
        }
    }

    pub(crate) fn wait_(&self) -> Result<(), HibernatorError> {
        let mut guard = match self.state_.lock() {
            Result::Ok(guard) => guard,
            Result::Err(poisoned) => poisoned.into_inner(),
        };
        while guard.is_none() {
            guard = wait_cond_(&self.cond_, guard);
        }
        match guard.take() {
            Some(result) => result,
            None => Result::Err(HibernatorError::Internal),
        }
    }
}

/// 工作线程完成初始化后向调用方报告结果。
///
/// # Safety
///
/// `ptr` 必须指向调用方仍在等待的 [`InitSignal_`]；调用方在收到结果前不会
/// 离开等待点。本函数完成通知后不再访问该地址。
pub(crate) unsafe fn signal_init_(ptr: NonNull<InitSignal_>, result: Result<(), HibernatorError>) {
    // SAFETY: 调用方保证指针在握手期间有效。
    let signal = unsafe { ptr.as_ref() };
    let mut guard = match signal.state_.lock() {
        Result::Ok(guard) => guard,
        Result::Err(poisoned) => poisoned.into_inner(),
    };
    *guard = Some(result);
    signal.cond_.notify_all();
}

// ---------------------------------------------------------------------------
// 队列与页链表操作（调用方必须持有共享锁）
// ---------------------------------------------------------------------------

pub(crate) unsafe fn enqueue_read_(inner: &mut Inner_, node: *mut ReadNode_) {
    // SAFETY: 调用方持有共享锁，节点在 future 中保持稳定。
    unsafe {
        (*node).prev_ = inner.read_tail_;
        (*node).next_ = core::ptr::null_mut();
        if inner.read_tail_.is_null() {
            inner.read_head_ = node;
        } else {
            (*inner.read_tail_).next_ = node;
        }
        inner.read_tail_ = node;
        (*node).queued_ = true;
    }
}

pub(crate) unsafe fn unlink_read_(inner: &mut Inner_, node: *mut ReadNode_) {
    // SAFETY: 调用方持有共享锁；节点必须仍在队列中。
    unsafe {
        let prev = (*node).prev_;
        let next = (*node).next_;
        if prev.is_null() {
            inner.read_head_ = next;
        } else {
            (*prev).next_ = next;
        }
        if next.is_null() {
            inner.read_tail_ = prev;
        } else {
            (*next).prev_ = prev;
        }
        (*node).prev_ = core::ptr::null_mut();
        (*node).next_ = core::ptr::null_mut();
        (*node).queued_ = false;
    }
}

pub(crate) unsafe fn enqueue_write_(inner: &mut Inner_, node: *mut WriteNode_) {
    // SAFETY: 调用方持有共享锁，节点在 future 中保持稳定。
    unsafe {
        (*node).prev_ = inner.write_tail_;
        (*node).next_ = core::ptr::null_mut();
        if inner.write_tail_.is_null() {
            inner.write_head_ = node;
        } else {
            (*inner.write_tail_).next_ = node;
        }
        inner.write_tail_ = node;
        (*node).queued_ = true;
    }
}

pub(crate) unsafe fn unlink_write_(inner: &mut Inner_, node: *mut WriteNode_) {
    // SAFETY: 调用方持有共享锁；节点必须仍在队列中。
    unsafe {
        let prev = (*node).prev_;
        let next = (*node).next_;
        if prev.is_null() {
            inner.write_head_ = next;
        } else {
            (*prev).next_ = next;
        }
        if next.is_null() {
            inner.write_tail_ = prev;
        } else {
            (*next).prev_ = prev;
        }
        (*node).prev_ = core::ptr::null_mut();
        (*node).next_ = core::ptr::null_mut();
        (*node).queued_ = false;
    }
}

pub(crate) unsafe fn frame_cache_remove_(inner: &mut Inner_, frame: *mut FrameHeader_) {
    // SAFETY: 调用方持有共享锁；frame 必须在缓存链表中。
    unsafe {
        let prev = (*frame).lru_prev_;
        let next = (*frame).lru_next_;
        if prev.is_null() {
            inner.cache_head_ = next;
        } else {
            (*prev).lru_next_ = next;
        }
        if next.is_null() {
            inner.cache_tail_ = prev;
        } else {
            (*next).lru_prev_ = prev;
        }
        (*frame).lru_prev_ = core::ptr::null_mut();
        (*frame).lru_next_ = core::ptr::null_mut();
    }
}

pub(crate) unsafe fn frame_cache_push_tail_(inner: &mut Inner_, frame: *mut FrameHeader_) {
    // SAFETY: 调用方持有共享锁；frame 必须不在缓存链表中。
    unsafe {
        (*frame).lru_prev_ = inner.cache_tail_;
        (*frame).lru_next_ = core::ptr::null_mut();
        if inner.cache_tail_.is_null() {
            inner.cache_head_ = frame;
        } else {
            (*inner.cache_tail_).lru_next_ = frame;
        }
        inner.cache_tail_ = frame;
    }
}

pub(crate) unsafe fn frame_cache_move_tail_(inner: &mut Inner_, frame: *mut FrameHeader_) {
    // SAFETY: 调用方持有共享锁；frame 在缓存链表中。
    unsafe {
        frame_cache_remove_(inner, frame);
        frame_cache_push_tail_(inner, frame);
    }
}

/// 取出一页可写内存页：空闲页优先，否则淘汰最旧的未借出缓存页。
pub(crate) unsafe fn acquire_frame_(inner: &mut Inner_) -> *mut FrameHeader_ {
    // SAFETY: 调用方持有共享锁。
    unsafe {
        let free = inner.free_frames_;
        if !free.is_null() {
            inner.free_frames_ = (*free).free_next_;
            (*free).free_next_ = core::ptr::null_mut();
            return free;
        }
        let mut current = inner.cache_head_;
        while !current.is_null() {
            if (*current).pins_ == 0 {
                frame_cache_remove_(inner, current);
                return current;
            }
            current = (*current).lru_next_;
        }
        core::ptr::null_mut()
    }
}

pub(crate) unsafe fn free_push_(inner: &mut Inner_, frame: *mut FrameHeader_) {
    // SAFETY: 调用方持有共享锁；frame 不在任何链表中。
    unsafe {
        (*frame).free_next_ = inner.free_frames_;
        inner.free_frames_ = frame;
    }
}

pub(crate) unsafe fn find_cover_(
    inner: &Inner_,
    page: PageNo,
    offset_items: usize,
    required_items: usize,
) -> *mut FrameHeader_ {
    // SAFETY: 调用方持有共享锁，缓存链表中的页都有效。
    unsafe {
        let required_end = offset_items.saturating_add(required_items);
        let mut current = inner.cache_head_;
        while !current.is_null() {
            if (*current).page_ == page
                && (*current).item_offset_ <= offset_items
                && required_end
                    <= (*current)
                        .item_offset_
                        .saturating_add((*current).item_count_)
            {
                return current;
            }
            current = (*current).lru_next_;
        }
        core::ptr::null_mut()
    }
}

/// 把一次失败的读窗口错误交付给其中一个受影响的等待者。
///
/// 每次只摘除一个节点；调度线程在锁外唤醒它后再次调用，直到没有受影响的节点。
/// 这样调度线程不需要在锁外持有任何节点指针，也不需要临时数组保存多个 waker。
pub(crate) unsafe fn fail_read_plan_(
    inner: &mut Inner_,
    page: PageNo,
    start_items: usize,
    item_count: usize,
    err: HibernatorError,
) -> Option<Waker> {
    let end = start_items.saturating_add(item_count);
    // SAFETY: 调用方持有共享锁，队列节点有效。
    unsafe {
        let mut node = inner.read_head_;
        while !node.is_null() {
            if (*node).page_ == page
                && (*node).offset_items_ >= start_items
                && (*node)
                    .offset_items_
                    .saturating_add((*node).required_items_)
                    <= end
            {
                (*node).result_ = Some(Result::Err(PebbConsumerError::Hibernator(err)));
                unlink_read_(inner, node);
                return (*node).waker_.take();
            }
            node = (*node).next_;
        }
        None
    }
}

/// 在控制页的等待条件上阻塞，直到有新的外部事件。
///
/// 这是刻意只在专用 I/O 线程上使用的阻塞式 future：它不使用跨线程 `Waker`，
/// 因而不会要求 compio 的 thread-local executor 被其他线程唤醒。
pub(crate) struct WaitWork_ {
    shared_: *mut SharedPage_,
    seen_: u64,
}

impl WaitWork_ {
    pub(crate) fn new_(shared: NonNull<SharedPage_>, seen: u64) -> Self {
        WaitWork_ {
            shared_: shared.as_ptr(),
            seen_: seen,
        }
    }
}

impl Future for WaitWork_ {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        // SAFETY: 工作线程持有控制页的所有权，直到本 future 结束；指针在本
        // future 存活期间始终有效。
        let shared = unsafe { &*this.shared_ };
        let mut guard = lock_shared_(shared);
        while guard.external_refs_ != 0 && guard.epoch_ == this.seen_ {
            guard = wait_cond_(&shared.cond_, guard);
        }
        Poll::Ready(())
    }
}

/// 设置上游 PEBB 页布局。返回是否与构造时布局一致。
pub(crate) fn set_upstream_layout_<T>(inner: &mut Inner_, layout: PageLayout) -> bool {
    let item_size = size_of::<T>();
    if layout.bytes() == 0
        || item_size == 0
        || !layout.bytes().is_multiple_of(item_size)
        || layout != inner.layout_
    {
        inner.upstream_items_per_page_ = None;
        return false;
    }
    inner.upstream_items_per_page_ = Some(layout.bytes() / item_size);
    true
}

/// 计算 hibernator 自有内存页的帧对齐、数据偏移与字节容量。
///
/// 数据帧在创建时按上游布局对齐分配；若一页放不下页头与至少一个数据字节，
/// 返回 `None`。
pub(crate) fn frame_layout_for_<T>(
    page_size: usize,
    layout: PageLayout,
) -> Option<(usize, usize, usize)> {
    if layout.align() == 0 || !layout.align().is_power_of_two() {
        return None;
    }
    let align = frame_align_for_align_(layout.align().max(align_of::<T>()));
    let offset = frame_data_offset_for_align_(align);
    if offset >= page_size || page_size - offset < size_of::<T>() {
        return None;
    }
    Some((align, offset, page_size - offset))
}
