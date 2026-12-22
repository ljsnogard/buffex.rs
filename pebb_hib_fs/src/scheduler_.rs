//! 专用 I/O 工作线程、compio 运行期与单任务调度。
//!
//! 所有 compio 文件操作都发生在这个线程里；`Hibernator` 的读写句柄可以在其他
//! 线程上使用，它们只通过控制页中的互斥锁登记需求并等待 `Waker`。

use core::{mem::MaybeUninit, ptr::NonNull, slice, task::Waker};
use std::{
    alloc::{Allocator, Layout},
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    ptr,
};

use compio::{
    BufResult,
    buf::{IoBuf, IoBufMut, SetLen},
    fs::{File, OpenOptions},
    io::{AsyncReadAtExt, AsyncWriteAtExt},
    runtime::Runtime,
};

use crate::{
    error_::HibernatorError,
    frame_::FrameHeader_,
    state_::{
        InitSignal_, Inner_, PageView_, SendPtr_, SharedPage_, WaitWork_, acquire_frame_,
        fail_read_plan_, find_cover_, frame_cache_move_tail_, frame_cache_push_tail_, free_push_,
        lock_shared_, signal_init_, unlink_read_, unlink_write_,
    },
};

/// 传给工作线程的初始化参数；全部是可复制的指针/标记，不携带任何小块分配。
pub(crate) struct WorkerArgs_<A> {
    pub(crate) control_: SendPtr_<SharedPage_>,
    pub(crate) alloc_: SendPtr_<A>,
    pub(crate) path_: PathBuf,
    pub(crate) init_: SendPtr_<InitSignal_>,
    pub(crate) retain_file_: bool,
}

/// 对一页内存页数据区做定位读写的缓冲视图。
///
/// compio 的 `IoBuf` 要求 `'static` 的按值缓冲，而页内存由 hibernator 的固定
/// 页帧持有；这个视图只携带页内指针与本次 I/O 的长度，把页帧的所有权留在调度
/// 任务里。调度任务在 I/O 期间不会把该页交给任何 `Page`，也不会释放它。
struct FrameBuf_ {
    ptr_: *mut u8,
    cap_: usize,
    len_: usize,
}

impl FrameBuf_ {
    fn new_read_(frame: NonNull<FrameHeader_>, data_offset: usize, cap: usize) -> Self {
        // SAFETY: 调用方已把该页从空闲/缓存链表取出，I/O 期间独占它。
        let ptr = unsafe { frame.as_ptr().cast::<u8>().add(data_offset) };
        FrameBuf_ {
            ptr_: ptr,
            cap_: cap,
            len_: 0,
        }
    }

    fn new_write_(frame: NonNull<FrameHeader_>, data_offset: usize, len: usize) -> Self {
        // SAFETY: 调用方已把该页从空闲/缓存链表取出，I/O 期间独占它。
        let ptr = unsafe { frame.as_ptr().cast::<u8>().add(data_offset) };
        FrameBuf_ {
            ptr_: ptr,
            cap_: len,
            len_: len,
        }
    }
}

impl IoBuf for FrameBuf_ {
    fn as_init(&self) -> &[u8] {
        // SAFETY: `len_` 之前的字节在写入前由调用方初始化，读入后由 compio 初始化。
        unsafe { slice::from_raw_parts(self.ptr_, self.len_) }
    }
}

impl IoBufMut for FrameBuf_ {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        // SAFETY: 页数据区容量足够容纳 `cap_` 字节。
        unsafe { slice::from_raw_parts_mut(self.ptr_.cast::<MaybeUninit<u8>>(), self.cap_) }
    }
}

impl SetLen for FrameBuf_ {
    unsafe fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.cap_);
        self.len_ = len;
    }
}

struct ReadPlan_ {
    frame_: NonNull<FrameHeader_>,
    page_: u64,
    start_bytes_: usize,
    disk_offset_: u64,
    byte_len_: usize,
    data_offset_: usize,
}

struct WritePlan_ {
    frame_: NonNull<FrameHeader_>,
    id_: u64,
    disk_offset_: u64,
    byte_len_: usize,
    data_offset_: usize,
}

enum Action_ {
    Exit,
    Wait(u64),
    Wake(Option<Waker>),
    Read(ReadPlan_),
    Write(WritePlan_),
}

fn next_clock_(inner: &mut Inner_) -> u64 {
    inner.clock_ = inner.clock_.wrapping_add(1);
    inner.clock_
}

/// 在页缓存中满足一个等待中的读请求；不保留任何节点指针到锁外。
fn satisfy_one_read_(inner: &mut Inner_, shared: NonNull<SharedPage_>) -> Option<Option<Waker>> {
    // SAFETY: 调用方持有共享锁；队列中的节点是仍由 future 持有的 pinned 节点。
    unsafe {
        let mut node = inner.read_head_;
        while !node.is_null() {
            let offset = (*node).offset_bytes_;
            let required = (*node).required_bytes_;
            let frame = find_cover_(inner, (*node).page_, offset, required);
            if !frame.is_null() {
                let window_end = (*frame).byte_offset_.saturating_add((*frame).byte_len_);
                let available = window_end.saturating_sub(offset);
                let len = available
                    .min((*node).max_bytes_)
                    .min((*node).remaining_bytes_);
                if len >= required {
                    let now = next_clock_(inner);
                    (*frame).last_used_ = now;
                    frame_cache_move_tail_(inner, frame);
                    (*frame).pins_ = (*frame).pins_.saturating_add(1);
                    inner.external_refs_ = inner.external_refs_.saturating_add(1);
                    let rel = offset - (*frame).byte_offset_;
                    let view = PageView_::new_unchecked_(
                        NonNull::new_unchecked(frame),
                        shared,
                        inner.frame_data_offset_,
                        rel,
                        len,
                    );
                    (*node).result_ = Some(Result::Ok(view));
                    unlink_read_(inner, node);
                    let waker = (*node).waker_.take();
                    inner.read_hits_ = inner.read_hits_.saturating_add(1);
                    return Some(waker);
                }
            }
            node = (*node).next_;
        }
        None
    }
}

/// 从读队列中选择等待者最多的页，并为该页准备一个内存页窗口。
fn prepare_read_(inner: &mut Inner_) -> Option<ReadPlan_> {
    if inner.read_head_.is_null() {
        return None;
    }
    let page_bytes = inner.upstream_page_bytes_?;
    let mut best_page = 0u64;
    let mut best_count = 0usize;
    let mut best_start = 0usize;
    let mut have = false;
    // SAFETY: 调用方持有共享锁，队列节点有效。
    unsafe {
        let mut node = inner.read_head_;
        while !node.is_null() {
            let page = (*node).page_;
            let mut count = 0usize;
            let mut min_offset = usize::MAX;
            let mut scan = inner.read_head_;
            while !scan.is_null() {
                if (*scan).page_ == page {
                    count = count.saturating_add(1);
                    min_offset = min_offset.min((*scan).offset_bytes_);
                }
                scan = (*scan).next_;
            }
            if !have || count > best_count || (count == best_count && page < best_page) {
                have = true;
                best_page = page;
                best_count = count;
                best_start = min_offset;
            }
            node = (*node).next_;
        }
    }
    if !have {
        return None;
    }
    let remaining = page_bytes.checked_sub(best_start)?;
    if remaining == 0 {
        return None;
    }
    let byte_len = inner.frame_bytes_.min(remaining);
    if byte_len == 0 {
        return None;
    }
    let page_bytes_u64 = u64::try_from(page_bytes).ok()?;
    let start_u64 = u64::try_from(best_start).ok()?;
    let disk_offset = best_page
        .checked_mul(page_bytes_u64)?
        .checked_add(start_u64)?;
    // SAFETY: 调用方持有共享锁。
    let frame = unsafe { acquire_frame_(inner) };
    if frame.is_null() {
        return None;
    }
    Some(ReadPlan_ {
        frame_: NonNull::new(frame)?,
        page_: best_page,
        start_bytes_: best_start,
        disk_offset_: disk_offset,
        byte_len_: byte_len,
        data_offset_: inner.frame_data_offset_,
    })
}

/// 取出一个等待中的写块请求，并把写暂存页的所有权交给 I/O 操作。
fn prepare_write_(inner: &mut Inner_) -> Option<WritePlan_> {
    if inner.write_in_flight_ || !inner.writer_busy_ {
        return None;
    }
    // SAFETY: 调用方持有共享锁。
    let node = inner.write_head_;
    if node.is_null() {
        return None;
    }
    // SAFETY: 节点有效且持锁。
    unsafe {
        if (*node).in_flight_ || !(*node).queued_ {
            return None;
        }
        if inner.writer_frame_.is_null() {
            return None;
        }
        (*node).in_flight_ = true;
        (*node).reserves_frame_ = false;
        inner.write_in_flight_ = true;
        Some(WritePlan_ {
            frame_: NonNull::new_unchecked(inner.writer_frame_),
            id_: (*node).id_,
            disk_offset_: (*node).disk_offset_,
            byte_len_: (*node).byte_len_,
            data_offset_: inner.frame_data_offset_,
        })
    }
}

/// 把刚写完的页安装进缓存链表。
fn install_read_(
    inner: &mut Inner_,
    frame: NonNull<FrameHeader_>,
    page: u64,
    start_bytes: usize,
    byte_len: usize,
) {
    // SAFETY: 调用方持有共享锁，frame 当前不在任何链表中。
    unsafe {
        let frame = frame.as_ptr();
        (*frame).page_ = page;
        (*frame).byte_offset_ = start_bytes;
        (*frame).byte_len_ = byte_len;
        (*frame).pins_ = 0;
        (*frame).last_used_ = next_clock_(inner);
        frame_cache_push_tail_(inner, frame);
    }
}

/// 完成一次写块：归还暂存页并唤醒等待该请求的 future。
fn complete_write_(
    inner: &mut Inner_,
    id: u64,
    result: Result<(), HibernatorError>,
) -> (Option<Waker>, Option<Waker>) {
    inner.write_in_flight_ = false;
    inner.writer_busy_ = false;
    let writer_waker = inner.writer_waker_.take();
    let mut node_waker = None;
    // SAFETY: 调用方持有共享锁。
    unsafe {
        let mut node = inner.write_head_;
        while !node.is_null() {
            if (*node).id_ == id {
                unlink_write_(inner, node);
                (*node).in_flight_ = false;
                (*node).reserves_frame_ = false;
                (*node).result_ = Some(result);
                node_waker = (*node).waker_.take();
                break;
            }
            node = (*node).next_;
        }
    }
    (writer_waker, node_waker)
}

async fn run_scheduler_(mut file: File, control: NonNull<SharedPage_>) {
    // SAFETY: 工作线程持有控制页的内存，直到本函数结束。
    let shared = unsafe { control.as_ref() };
    loop {
        let action = {
            let mut inner = lock_shared_(shared);
            if inner.external_refs_ == 0 {
                Action_::Exit
            } else if let Some(plan) = prepare_write_(&mut inner) {
                Action_::Write(plan)
            } else if let Some(waker) = satisfy_one_read_(&mut inner, control) {
                Action_::Wake(waker)
            } else if let Some(plan) = prepare_read_(&mut inner) {
                Action_::Read(plan)
            } else {
                Action_::Wait(inner.epoch_)
            }
        };

        match action {
            Action_::Exit => break,
            Action_::Wait(seen) => WaitWork_::new_(control, seen).await,
            Action_::Wake(waker) => {
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
            Action_::Write(plan) => {
                let buf = FrameBuf_::new_write_(plan.frame_, plan.data_offset_, plan.byte_len_);
                {
                    let mut inner = lock_shared_(shared);
                    inner.write_ios_ = inner.write_ios_.saturating_add(1);
                }
                let BufResult(res, _) = file.write_all_at(buf, plan.disk_offset_).await;
                let result = res.map_err(HibernatorError::from);
                let (writer_waker, node_waker) = {
                    let mut inner = lock_shared_(shared);
                    complete_write_(&mut inner, plan.id_, result)
                };
                if let Some(waker) = writer_waker {
                    waker.wake();
                }
                if let Some(waker) = node_waker {
                    waker.wake();
                }
            }
            Action_::Read(plan) => {
                let buf = FrameBuf_::new_read_(plan.frame_, plan.data_offset_, plan.byte_len_);
                {
                    let mut inner = lock_shared_(shared);
                    inner.read_ios_ = inner.read_ios_.saturating_add(1);
                }
                let BufResult(res, _) = file.read_exact_at(buf, plan.disk_offset_).await;
                match res {
                    Result::Ok(()) => {
                        let mut inner = lock_shared_(shared);
                        install_read_(
                            &mut inner,
                            plan.frame_,
                            plan.page_,
                            plan.start_bytes_,
                            plan.byte_len_,
                        );
                    }
                    Result::Err(err) => {
                        let err = HibernatorError::from(err);
                        {
                            let mut inner = lock_shared_(shared);
                            // SAFETY: 刚分配出来的页不在任何链表中。
                            unsafe { free_push_(&mut inner, plan.frame_.as_ptr()) };
                        }
                        loop {
                            let waker = {
                                let mut inner = lock_shared_(shared);
                                unsafe {
                                    fail_read_plan_(
                                        &mut inner,
                                        plan.page_,
                                        plan.start_bytes_,
                                        plan.byte_len_,
                                        err.clone(),
                                    )
                                }
                            };
                            match waker {
                                Some(waker) => waker.wake(),
                                None => break,
                            }
                        }
                    }
                }
            }
        }
    }
}

/// 调度线程退出后，释放控制页、所有内存页和分配器。
///
/// # Safety
///
/// 调用时不能有其它线程仍能访问 `control` 指向的控制页；它只能在工作线程正常
/// 退出（外部引用已归零）或初始化失败后、没有返回任何句柄时调用。
pub(crate) unsafe fn cleanup_pages_<A: Allocator + Send + 'static>(
    control: NonNull<SharedPage_>,
    alloc: A,
) {
    // SAFETY: 调用方保证控制页有效。
    let shared = unsafe { control.as_ref() };
    let (all_frames, page_bytes, frame_align) = {
        let inner = lock_shared_(shared);
        (inner.all_frames_, inner.page_bytes_, inner.frame_align_)
    };
    let control_align = core::mem::align_of::<SharedPage_>().max(core::mem::align_of::<A>());
    // SAFETY: 调用方保证没有其它线程访问控制页；先析构其中的 `Mutex`/`Condvar`。
    unsafe {
        ptr::drop_in_place(control.as_ptr());
    }
    let frame_layout = unsafe { Layout::from_size_align_unchecked(page_bytes, frame_align) };
    let mut current = all_frames;
    while !current.is_null() {
        // SAFETY: 页帧链表有效，先读出 next 再释放当前页。
        unsafe {
            let next = (*current).all_next_;
            let ptr = NonNull::new_unchecked(current.cast::<u8>());
            alloc.deallocate(ptr, frame_layout);
            current = next;
        }
    }
    let control_layout = unsafe { Layout::from_size_align_unchecked(page_bytes, control_align) };
    // SAFETY: 控制页由同一个分配器按相同布局分配，且现在不再使用。
    unsafe {
        let ptr = NonNull::new_unchecked(control.as_ptr().cast::<u8>());
        alloc.deallocate(ptr, control_layout);
    }
}

/// 工作线程入口。
///
/// 文件打开（compio 调用）只发生在这里；打开成功后通过 [`InitSignal_`] 告知
/// 调用方，随后进入调度循环。所有 compio 调用都留在这个线程。
pub(crate) fn worker_main_<A: Allocator + Send + 'static>(args: WorkerArgs_<A>) {
    let WorkerArgs_ {
        control_: control,
        alloc_: alloc_ptr,
        path_: path,
        init_: init,
        retain_file_,
    } = args;
    // SAFETY: 创建流程在把参数交给工作线程后不会再使用这些地址；控制页与分配器
    // 槽位在初始化信号前一直有效。
    let control = unsafe { NonNull::new_unchecked(control.get_()) };
    let alloc_ptr = unsafe { NonNull::new_unchecked(alloc_ptr.get_()) };
    let init = unsafe { NonNull::new_unchecked(init.get_()) };
    // SAFETY: `alloc_` 指向控制页中由创建流程放入的 `A`，且本函数只取一次。
    let alloc: A = unsafe { ptr::read(alloc_ptr.as_ptr()) };

    let opened = catch_unwind(AssertUnwindSafe(
        || -> Result<(Runtime, File), HibernatorError> {
            let runtime = Runtime::new().map_err(HibernatorError::from)?;
            let file = runtime
                .block_on(async {
                    OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open(&path)
                        .await
                })
                .map_err(HibernatorError::from)?;
            Result::Ok((runtime, file))
        },
    ));

    match opened {
        Result::Ok(Result::Ok((runtime, file))) => {
            // SAFETY: 调用方仍在 InitSignal_::wait_ 内等待，通知后本线程不再访问它。
            unsafe { signal_init_(init, Result::Ok(())) };
            runtime.block_on(run_scheduler_(file, control));
            drop(runtime);
            if !retain_file_ {
                // 文件句柄已随 `run_scheduler_` 结束释放；删除失败不影响线程退出。
                let _ = std::fs::remove_file(&path);
            }
            // SAFETY: 调度循环只在外部引用归零时退出，所有句柄与 Page 都已释放。
            unsafe { cleanup_pages_(control, alloc) };
        }
        Result::Ok(Result::Err(err)) => {
            // SAFETY: 调用方仍在等待初始化结果。
            unsafe { signal_init_(init, Result::Err(err)) };
            // SAFETY: 初始化失败，没有句柄或 Page 被交给调用方。
            unsafe { cleanup_pages_(control, alloc) };
        }
        Result::Err(_) => {
            // SAFETY: 调用方仍在等待初始化结果。
            unsafe { signal_init_(init, Result::Err(HibernatorError::WorkerPanicked)) };
            // SAFETY: 初始化失败，没有句柄或 Page 被交给调用方。
            unsafe { cleanup_pages_(control, alloc) };
        }
    }
}
