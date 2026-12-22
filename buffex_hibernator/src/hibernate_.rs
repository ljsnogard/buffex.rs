//! Hibernator 总入口、读写句柄与 `TrHibernator*` 实现。

use core::{
    future::poll_fn,
    marker::PhantomData,
    mem::{align_of, size_of},
    pin::pin,
    ptr::{self, NonNull},
    task::Poll,
};
use std::{
    alloc::{Allocator, Global, Layout},
    path::Path,
    sync::{Condvar, Mutex},
    thread,
};

use abs_buff::Demand;
use abs_cancel::TrCancellationToken;
use anylr::SomeOf;
use gen_mcf2::gen_may_cancel_future;

use pebb_mq::{
    PageNo, PageSpec, PebbConsumerError,
    TrHibernator, TrHibernatorRead, TrHibernatorWrite,
};

use buffex::x_deps::{abs_buff, abs_cancel, anylr, gen_mcf2};

use crate::{
    config_::HibernatorConfig,
    error_::HibernatorError,
    frame_::{FrameHeader_, align_up_, frame_data_offset_, init_frame_},
    page_::HibernatorPage,
    scheduler_::{WorkerArgs_, cleanup_pages_, worker_main_},
    state_::{
        InitSignal_, Inner_, ReadNode_, SendPtr_, SharedAccess_, SharedPage_, PagePtr_,
        WriteNode_, enqueue_read_, enqueue_write_, frame_layout_for_, lock_shared_, notify_worker_,
        set_upstream_layout_,
    },
};

/// PEBB 的 compio 文件系统 hibernator。
///
/// 一个 `Hibernator` 只服务一个 PEBB。它创建并独占一个专用 I/O 线程，该线程
/// 拥有自己的 compio runtime 与文件句柄；**所有 compio API 调用都只发生在这
/// 个线程里**。`Hibernator` 的读写句柄、返回的 `Page` 以及 `Pebb` 本身都可以
/// 在其它线程使用：请求通过控制页里的锁和侵入式队列交给 I/O 线程，完成后再
/// 用标准 `Waker` 唤醒调用方。
///
/// 第一版实现有以下边界：
///
/// * 一个 hibernator 创建时申请 `memory_pages` 页 hibernator 自有页大小的内存：
///   1 页控制页、1 页写端暂存页、其余为读端缓存页；不会产生小块分配，也不使用
///   `Arc`/`Vec` 等小块容器；
/// * `T` 的页面内容被当作原始字节保存，不解释元素语义；
/// * 文件按上游 PEBB 页号顺序追加，已提交页在 hibernator 存续期间保留；
///   `set_retain_floor` 目前只记录提示，不用于删除外存数据；
/// * 线程/compio runtime 与分配器等 OS 资源的内部开销不在页分配纪律之内。
///
/// # Examples
///
/// ```no_run
/// use pebb_mq::{PageSize, PageSpec, TrHibernator};
/// use buffex_hibernator::{Hibernator, HibernatorConfig};
///
/// let hib = Hibernator::<u8>::create(
///     std::env::temp_dir().join("buffex-hibernator-doc-example"),
///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
/// )
/// .unwrap();
/// let (_writer, _reader) = hib.split(PageSpec::new(64));
/// ```
pub struct Hibernator<T, A = Global>
where
    T: Clone,
    A: Allocator + Send,
{
    shared_: PagePtr_,
    _use_t_: PhantomData<T>,
    _use_a_: PhantomData<fn() -> A>,
}

impl<T> Hibernator<T, Global>
where
    T: Clone,
{
    /// 使用全局分配器创建 hibernator。
    ///
    /// 本函数会启动一个专用 I/O 线程并在该线程内用 compio 打开文件；它阻塞到
    /// 文件打开成功或失败为止，因此不要求调用线程处于 compio runtime 内。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use pebb_mq::PageSize;
    /// use buffex_hibernator::{Hibernator, HibernatorConfig};
    ///
    /// let _hib = Hibernator::<u8>::create(
    ///     std::env::temp_dir().join("buffex-hibernator-create-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    /// )
    /// .unwrap();
    /// ```
    pub fn create(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
    ) -> Result<Self, HibernatorError> {
        Self::create_in(path, config, Global)
    }
}

impl<T, A> Hibernator<T, A>
where
    T: Clone,
    A: Allocator + Send,
{
    /// 使用指定分配器创建 hibernator。
    ///
    /// 页内存只通过 `alloc` 申请，且每次申请的大小恰好是
    /// [`HibernatorConfig::page_size`] 指定的一页；控制页、读写请求节点和链表都
    /// 不产生额外的小块分配。所有页在工作线程退出时统一归还给 `alloc`。
    ///
    /// `alloc` 会被移交给专用 I/O 工作线程，因此要求 `Send + 'static`；句柄本身
    /// 不保存它，也不要求它实现 `Clone`。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// extern crate alloc;
    /// use pebb_mq::PageSize;
    /// use buffex_hibernator::{Hibernator, HibernatorConfig};
    ///
    /// let _hib = Hibernator::<u8, std::alloc::Global>::create_in(
    ///     std::env::temp_dir().join("buffex-hibernator-create-in-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    ///     std::alloc::Global,
    /// )
    /// .unwrap();
    /// ```
    pub fn create_in(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
        alloc: A,
    ) -> Result<Self, HibernatorError> {
        let item_size = size_of::<T>();
        if item_size == 0 {
            return Result::Err(HibernatorError::ZeroSizedItem);
        }
        let page_bytes = config.page_size().bytes();
        let (frame_align, frame_offset, frame_items) =
            frame_layout_for_::<T>(page_bytes).ok_or(HibernatorError::PageTooSmall {
                page_size: page_bytes,
                needed: frame_data_offset_::<T>().saturating_add(item_size),
            })?;
        let control_align = align_of::<SharedPage_>().max(align_of::<A>());
        let a_offset = align_up_(size_of::<SharedPage_>(), align_of::<A>());
        let control_needed = a_offset.saturating_add(size_of::<A>());
        if control_needed > page_bytes {
            return Result::Err(HibernatorError::PageTooSmall {
                page_size: page_bytes,
                needed: control_needed,
            });
        }
        let control_layout = Layout::from_size_align(page_bytes, control_align)
            .map_err(|_| HibernatorError::AllocationFailed)?;
        let frame_layout = Layout::from_size_align(page_bytes, frame_align)
            .map_err(|_| HibernatorError::AllocationFailed)?;

        let control_allocation = alloc
            .allocate(control_layout)
            .map_err(|_| HibernatorError::AllocationFailed)?;
        let control_u8 = control_allocation.as_ptr().cast::<u8>();
        let control_ptr = unsafe { NonNull::new_unchecked(control_u8.cast::<SharedPage_>()) };

        let data_frames = config.memory_pages().saturating_sub(1);
        let mut all_frames: *mut FrameHeader_ = ptr::null_mut();
        let mut free_frames: *mut FrameHeader_ = ptr::null_mut();
        let mut writer_frame: *mut FrameHeader_ = ptr::null_mut();
        for index in 0..data_frames {
            let allocation = match alloc.allocate(frame_layout) {
                Result::Ok(allocation) => allocation,
                Result::Err(_) => {
                    // SAFETY: 已经分配的页都还在 all_frames 链表中，控制页也已分配。
                    unsafe {
                        free_allocated_frames_(&alloc, all_frames, frame_layout);
                        let control_ptr = NonNull::new_unchecked(control_u8);
                        alloc.deallocate(control_ptr, control_layout);
                    }
                    return Result::Err(HibernatorError::AllocationFailed);
                }
            };
            let frame = allocation.as_ptr().cast::<FrameHeader_>();
            // SAFETY: 刚申请的整页内存尚未初始化；先初始化页头。
            unsafe {
                init_frame_(frame, all_frames, ptr::null_mut());
            }
            all_frames = frame;
            if index == 0 {
                writer_frame = frame;
            } else {
                // SAFETY: frame 是刚初始化的页头，在此挂入空闲链表。
                unsafe {
                    (*frame).free_next_ = free_frames;
                }
                free_frames = frame;
            }
        }

        let inner = Inner_ {
            external_refs_: 1,
            epoch_: 0,
            page_bytes_: page_bytes,
            frame_align_: frame_align,
            frame_data_offset_: frame_offset,
            frame_items_: frame_items,
            item_size_: item_size,
            upstream_items_per_page_: None,
            upstream_page_bytes_: None,
            all_frames_: all_frames,
            free_frames_: free_frames,
            cache_head_: ptr::null_mut(),
            cache_tail_: ptr::null_mut(),
            writer_frame_: writer_frame,
            writer_busy_: false,
            writer_waker_: None,
            read_head_: ptr::null_mut(),
            read_tail_: ptr::null_mut(),
            write_head_: ptr::null_mut(),
            write_tail_: ptr::null_mut(),
            write_in_flight_: false,
            next_write_id_: 1,
            committed_pages_: 0,
            closed_: false,
            retain_floor_: 0,
            clock_: 0,
            read_ios_: 0,
            write_ios_: 0,
            read_hits_: 0,
        };
        let shared_page = SharedPage_ {
            inner_: Mutex::new(inner),
            cond_: Condvar::new(),
        };
        // SAFETY: 控制页刚分配，尚未初始化；写入共享状态和分配器。
        unsafe {
            ptr::write(control_ptr.as_ptr(), shared_page);
            let alloc_ptr = control_u8.add(a_offset).cast::<A>();
            ptr::write(alloc_ptr, alloc);
        }
        let alloc_ptr = unsafe { NonNull::new_unchecked(control_u8.add(a_offset).cast::<A>()) };

        let init = InitSignal_::new_();
        let init_ptr = NonNull::from(&init);
        let path_ref = path.as_ref();
        let path_ptr = SendPtr_::new_(path_ref as *const Path as *mut Path);
        let args = WorkerArgs_::<A> {
            control_: SendPtr_::new_(control_ptr.as_ptr()),
            alloc_: SendPtr_::new_(alloc_ptr.as_ptr()),
            path_: path_ptr,
            init_: SendPtr_::new_(init_ptr.as_ptr()),
        };
        let spawned = thread::Builder::new().spawn(move || worker_main_(args));
        match spawned {
            Result::Err(err) => {
                // SAFETY: 工作线程从未启动；控制页里仍保存着 `A`，句柄尚未返回。
                unsafe {
                    let alloc = ptr::read(alloc_ptr.as_ptr());
                    cleanup_pages_(control_ptr, alloc);
                }
                Result::Err(HibernatorError::from(err))
            }
            Result::Ok(handle) => {
                drop(handle);
                match init.wait_() {
                    Result::Ok(()) => {
                        // SAFETY: 创建流程把初始外部引用计数设为 1，这里接管它。
                        let shared = unsafe { PagePtr_::from_existing_(control_ptr) };
                        Result::Ok(Hibernator {
                            shared_: shared,
                            _use_t_: PhantomData,
                            _use_a_: PhantomData,
                        })
                    }
                    Result::Err(err) => Result::Err(err),
                }
            }
        }
    }
}

unsafe fn free_allocated_frames_<A: Allocator>(
    alloc: &A,
    mut head: *mut FrameHeader_,
    layout: Layout,
) {
    while !head.is_null() {
        // SAFETY: 先读取 next，再归还当前页。
        unsafe {
            let next = (*head).all_next_;
            let ptr = NonNull::new_unchecked(head.cast::<u8>());
            alloc.deallocate(ptr, layout);
            head = next;
        }
    }
}

impl<T: Clone, A> TrHibernator<T> for Hibernator<T, A> {
    type Error = HibernatorError;
    type Page = HibernatorPage<T>;
    type Writer = HibernatorWriter<T>;
    type Reader = HibernatorReader<T>;

    fn split(self, spec: PageSpec) -> (Self::Writer, Self::Reader) {
        // SAFETY: 当前句柄持有一个外部引用，控制页有效。
        unsafe {
            let shared = self.shared_.ptr_().as_ref();
            let mut inner = lock_shared_(shared);
            set_upstream_layout_(&mut inner, spec);
        }
        let writer = HibernatorWriter {
            shared_: self.shared_.clone_ref_(),
            _marker_: PhantomData,
        };
        let reader = HibernatorReader {
            shared_: self.shared_.clone_ref_(),
            _marker_: PhantomData,
        };
        // `self` 随后 drop，归还它持有的那一初始引用。
        (writer, reader)
    }
}

/// Hibernator 唯一写端。
///
/// 写端由 PEBB 唯一持有，可以在线程之间移动。每次写 future 只通过共享队列向
/// I/O 线程提交一个标准页大小的写块；页数据先复制到固定暂存页，因此 future
/// 被取消后，已经提交给 I/O 线程的缓冲仍会被归还。
///
/// # Examples
///
/// ```no_run
/// use buffex_hibernator::HibernatorWriter;
///
/// fn accepts_writer(_writer: HibernatorWriter<u8>) {}
/// ```
pub struct HibernatorWriter<T> {
    shared_: PagePtr_,
    _marker_: PhantomData<T>,
}

/// Hibernator 共享读端。
///
/// 读端可以由多个线程/多个 reader 同时调用。每个读 future 把自己的节点内嵌在
/// 自己的状态里并登记到共享读队列；I/O 线程合并当前在途需求，从固定数量的
/// 标准页缓存里满足它们。返回的 `Page` 仍占着一页，直到读者释放。
///
/// # Examples
///
/// ```no_run
/// use buffex_hibernator::HibernatorReader;
///
/// fn accepts_reader(_reader: HibernatorReader<u8>) {}
/// ```
pub struct HibernatorReader<T> {
    shared_: PagePtr_,
    _marker_: PhantomData<T>,
}

#[cfg(test)]
impl<T> HibernatorReader<T> {
    pub(crate) fn shared_(&self) -> &PagePtr_ {
        &self.shared_
    }
}

// ---------------------------------------------------------------------------
// 写端
// ---------------------------------------------------------------------------

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorWritePage, pub, new(pub(crate)))]
async fn write_page_impl_<'f, T, K>(
    writer: &'f mut HibernatorWriter<T>,
    page: PageNo,
    data: &'f [T],
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone,
    K: TrCancellationToken,
{
    let shared_access = SharedAccess_::new_(writer.shared_.ptr_());
    // SAFETY: writer 持有控制页引用。
    let shared = unsafe { shared_access.as_ref_() };
    let (items_per_page, item_size, page_bytes, frame_items, frame_offset) = {
        let inner = lock_shared_(shared);
        (
            inner
                .upstream_items_per_page_
                .ok_or(HibernatorError::InvalidLayout)?,
            inner.item_size_,
            inner
                .upstream_page_bytes_
                .ok_or(HibernatorError::InvalidLayout)?,
            inner.frame_items_,
            inner.frame_data_offset_,
        )
    };
    if data.len() != items_per_page {
        return Result::Err(HibernatorError::InvalidPageLength {
            expected: items_per_page,
            got: data.len(),
        });
    }
    {
        let inner = lock_shared_(shared);
        if inner.closed_ {
            return Result::Err(HibernatorError::Closed);
        }
        let committed = inner.committed_pages_;
        if page < committed {
            // 同一页已经完整提交；内容不可变，幂等成功。
            return Result::Ok(());
        }
        if page > committed {
            return Result::Err(HibernatorError::UnexpectedPage {
                expected: committed,
                got: page,
            });
        }
    }

    let mut cancel_fut = pin!(cancel.cancellation());
    let mut chunk_start = 0usize;
    while chunk_start < data.len() {
        let count = frame_items.min(data.len() - chunk_start);
        if count == 0 {
            return Result::Err(HibernatorError::Internal);
        }
        let byte_len = count
            .checked_mul(item_size)
            .ok_or(HibernatorError::OffsetOverflow)?;
        let page_bytes_u64 =
            u64::try_from(page_bytes).map_err(|_| HibernatorError::OffsetOverflow)?;
        let item_size_u64 =
            u64::try_from(item_size).map_err(|_| HibernatorError::OffsetOverflow)?;
        let chunk_u64 = u64::try_from(chunk_start).map_err(|_| HibernatorError::OffsetOverflow)?;
        let disk_offset = page
            .checked_mul(page_bytes_u64)
            .and_then(|base| base.checked_add(chunk_u64.checked_mul(item_size_u64)?))
            .ok_or(HibernatorError::OffsetOverflow)?;

        // 等写暂存页空闲并占用它。
        let frame = poll_fn(|cx| {
            if cancel_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            let waker = cx.waker().clone();
            let mut inner = lock_shared_(shared);
            if !inner.writer_busy_ {
                inner.writer_busy_ = true;
                inner.writer_waker_ = None;
                return Poll::Ready(Some(inner.writer_frame_));
            }
            inner.writer_waker_ = Some(waker);
            Poll::Pending
        })
        .await;
        let Some(frame) = frame else {
            return Result::Err(HibernatorError::Cancelled);
        };
        if frame.is_null() {
            return Result::Err(HibernatorError::Internal);
        }

        // SAFETY: 写暂存页已由本 future 独占；`chunk_start + count <= data.len()`。
        unsafe {
            let src =
                core::slice::from_raw_parts(data.as_ptr().add(chunk_start).cast::<u8>(), byte_len);
            let dst = frame.cast::<u8>().add(frame_offset);
            ptr::copy_nonoverlapping(src.as_ptr(), dst, byte_len);
        }

        let id = {
            let mut inner = lock_shared_(shared);
            let id = inner.next_write_id_;
            inner.next_write_id_ = id.wrapping_add(1);
            id
        };
        let mut node = WriteNode_::new_(shared_access.get_(), id, disk_offset, byte_len);
        {
            let mut inner = lock_shared_(shared);
            node.reserves_frame_ = true;
            // SAFETY: node 是本次 future 中固定的局部节点。
            unsafe {
                enqueue_write_(&mut inner, &mut node as *mut WriteNode_);
            }
            notify_worker_(&mut inner, &shared.cond_);
        }
        let result = poll_fn(|cx| {
            let ready = {
                let _inner = lock_shared_(shared);
                node.result_.take()
            };
            if let Some(result) = ready {
                return Poll::Ready(Some(result));
            }
            if cancel_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            let waker = cx.waker().clone();
            let _inner = lock_shared_(shared);
            if let Some(result) = node.result_.take() {
                return Poll::Ready(Some(result));
            }
            node.waker_ = Some(waker);
            Poll::Pending
        })
        .await;
        match result {
            Some(Result::Ok(())) => {}
            Some(Result::Err(err)) => return Result::Err(err),
            None => return Result::Err(HibernatorError::Cancelled),
        }
        chunk_start += count;
    }

    {
        let mut inner = lock_shared_(shared);
        debug_assert_eq!(inner.committed_pages_, page);
        inner.committed_pages_ = page.checked_add(1).ok_or(HibernatorError::OffsetOverflow)?;
    }
    Result::Ok(())
}

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorFlush, pub, new(pub(crate)))]
async fn flush_impl_<'f, T, K>(
    _writer: &'f mut HibernatorWriter<T>,
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone,
    K: TrCancellationToken,
{
    if cancel.is_cancelled() {
        return Result::Err(HibernatorError::Cancelled);
    }
    // 每个写块在 `write_page_async` 返回前已经完成，flush 不改变可见性。
    Result::Ok(())
}

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorClose, pub, new(pub(crate)))]
async fn close_impl_<'f, T, K>(
    writer: &'f mut HibernatorWriter<T>,
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone,
    K: TrCancellationToken,
{
    if cancel.is_cancelled() {
        return Result::Err(HibernatorError::Cancelled);
    }
    // SAFETY: writer 持有控制页引用。
    let shared = unsafe { writer.shared_.ptr_().as_ref() };
    let mut inner = lock_shared_(shared);
    inner.closed_ = true;
    Result::Ok(())
}

impl<T: Clone> TrHibernatorWrite<T> for HibernatorWriter<T> {
    type Error = HibernatorError;

    type WritePageAsync<'f>
        = HibernatorWritePageAsync<'f, 'f, T>
    where
        Self: 'f,
        T: 'f;

    fn write_page_async<'f>(&'f mut self, page: PageNo, data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f,
    {
        HibernatorWritePageAsync::new(self, page, data)
    }

    fn try_flush(&mut self) -> Result<(), Self::Error> {
        Result::Ok(())
    }

    type FlushAsync<'f>
        = HibernatorFlushAsync<'f, 'f, T>
    where
        Self: 'f,
        T: 'f;

    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f,
    {
        HibernatorFlushAsync::new(self)
    }

    fn close(&mut self) -> Result<(), Self::Error> {
        // SAFETY: writer 持有控制页引用。
        let shared = unsafe { self.shared_.ptr_().as_ref() };
        let mut inner = lock_shared_(shared);
        inner.closed_ = true;
        Result::Ok(())
    }

    type CloseAsync<'f>
        = HibernatorCloseAsync<'f, 'f, T>
    where
        Self: 'f,
        T: 'f;

    fn close_async<'f>(&'f mut self) -> Self::CloseAsync<'f>
    where
        Self: 'f,
    {
        HibernatorCloseAsync::new(self)
    }
}

// ---------------------------------------------------------------------------
// 读端
// ---------------------------------------------------------------------------

struct ReadRequest_ {
    required_: usize,
    remaining_: usize,
    max_items_: usize,
}

fn validate_read_(
    shared: &SharedPage_,
    page: PageNo,
    offset: usize,
    demand: &Demand<usize>,
) -> Result<ReadRequest_, PebbConsumerError<HibernatorError>> {
    let inner = lock_shared_(shared);
    let items_per_page = inner
        .upstream_items_per_page_
        .ok_or(PebbConsumerError::Hibernator(
            HibernatorError::InvalidLayout,
        ))?;
    let page_bytes = inner
        .upstream_page_bytes_
        .ok_or(PebbConsumerError::Hibernator(
            HibernatorError::InvalidLayout,
        ))?;
    if page >= inner.committed_pages_ {
        return Result::Err(if inner.closed_ {
            PebbConsumerError::Closing
        } else {
            PebbConsumerError::Drained
        });
    }
    if offset >= items_per_page {
        return Result::Err(PebbConsumerError::Drained);
    }
    if demand.is_empty() {
        return Result::Err(PebbConsumerError::Drained);
    }
    let remaining = items_per_page - offset;
    let min = demand.min().unwrap_or(0);
    if min > items_per_page {
        return Result::Err(PebbConsumerError::Unsatisfiable);
    }
    let max = demand.max().unwrap_or(usize::MAX);
    if max == 0 {
        return Result::Err(PebbConsumerError::Drained);
    }
    let max_items = max.min(remaining);
    let required = if min > remaining {
        remaining
    } else {
        min.max(1)
    };
    if required == 0 || max_items == 0 {
        return Result::Err(PebbConsumerError::Drained);
    }
    if required > max_items {
        return Result::Err(PebbConsumerError::Unsatisfiable);
    }
    if required > inner.frame_items_ {
        return Result::Err(PebbConsumerError::Hibernator(
            HibernatorError::DemandTooLarge {
                required,
                capacity: inner.frame_items_,
            },
        ));
    }
    let page_bytes_u64 = u64::try_from(page_bytes)
        .map_err(|_| PebbConsumerError::Hibernator(HibernatorError::OffsetOverflow))?;
    let item_size_u64 = u64::try_from(inner.item_size_)
        .map_err(|_| PebbConsumerError::Hibernator(HibernatorError::OffsetOverflow))?;
    let offset_u64 = u64::try_from(offset)
        .map_err(|_| PebbConsumerError::Hibernator(HibernatorError::OffsetOverflow))?;
    if page
        .checked_mul(page_bytes_u64)
        .and_then(|base| {
            offset_u64
                .checked_mul(item_size_u64)
                .and_then(|delta| base.checked_add(delta))
        })
        .is_none()
    {
        return Result::Err(PebbConsumerError::Hibernator(
            HibernatorError::OffsetOverflow,
        ));
    }
    Result::Ok(ReadRequest_ {
        required_: required,
        remaining_: remaining,
        max_items_: max_items,
    })
}

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorReadPage, pub, new(pub(crate)))]
async fn read_page_impl_<'f, T, K>(
    reader: &'f HibernatorReader<T>,
    page: PageNo,
    offset: usize,
    demand: &'f Demand<usize>,
    cancel: K,
) -> SomeOf<HibernatorPage<T>, PebbConsumerError<HibernatorError>>
where
    T: Clone,
    K: TrCancellationToken,
{
    let shared_access = SharedAccess_::new_(reader.shared_.ptr_());
    // SAFETY: reader 持有控制页引用。
    let shared = unsafe { shared_access.as_ref_() };
    let request = match validate_read_(shared, page, offset, demand) {
        Result::Ok(request) => request,
        Result::Err(err) => return SomeOf::new_right(err),
    };
    let mut node = ReadNode_::new_(
        shared_access.get_(),
        page,
        offset,
        request.required_,
        request.remaining_,
        request.max_items_,
    );
    let mut cancel_fut = pin!(cancel.cancellation());
    let waited = poll_fn(|cx| {
        let ready = {
            let _inner = lock_shared_(shared);
            node.result_.take()
        };
        if let Some(result) = ready {
            return Poll::Ready(Some(result));
        }
        if cancel_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        let waker = cx.waker().clone();
        let mut inner = lock_shared_(shared);
        if let Some(result) = node.result_.take() {
            return Poll::Ready(Some(result));
        }
        node.waker_ = Some(waker);
        if !node.queued_ {
            // SAFETY: node 是本 future 状态中的固定局部节点。
            unsafe {
                enqueue_read_(&mut inner, &mut node as *mut ReadNode_);
            }
            notify_worker_(&mut inner, &shared.cond_);
        }
        Poll::Pending
    })
    .await;
    match waited {
        Some(Result::Ok(view)) => SomeOf::new_left(HibernatorPage::new_(view)),
        Some(Result::Err(err)) => SomeOf::new_right(err),
        None => SomeOf::new_right(PebbConsumerError::Cancelled),
    }
}

impl<T: Clone> TrHibernatorRead<T> for HibernatorReader<T> {
    type Error = HibernatorError;
    type Page = HibernatorPage<T>;

    type ReadPageAsync<'f>
        = HibernatorReadPageAsync<'f, 'f, T>
    where
        Self: 'f,
        T: 'f;

    fn read_page_async<'f>(
        &'f self,
        page: PageNo,
        offset: usize,
        demand: &'f Demand<usize>,
    ) -> Self::ReadPageAsync<'f>
    where
        Self: 'f,
    {
        HibernatorReadPageAsync::new(self, page, offset, demand)
    }

    fn set_retain_floor(&self, floor: PageNo) {
        // SAFETY: reader 持有控制页引用。
        let shared = unsafe { self.shared_.ptr_().as_ref() };
        let mut inner = lock_shared_(shared);
        inner.retain_floor_ = floor;
    }
}
