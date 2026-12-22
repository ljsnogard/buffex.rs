//! Hibernator 总入口、读写句柄与 `TrHibernator*` 实现。

use core::{
    future::{Future, poll_fn},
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

use buffex::x_deps::{
    abs_buff::{
        Demand, IncompleteError, SliceBuffError, SliceBuffWrite, buffer::TrProducerState,
        error::WriteErrTag,
    },
    abs_cancel,
    abs_cancel::TrCancellationToken,
    anylr::SomeOf,
    gen_mcf2::gen_may_cancel_future,
};
use pebb_mq::{
    MemoryDecoder, MemoryEncoder, PageLayout, PageNo, PebbConsumerError, TrHibernator,
    TrHibernatorDecoder, TrHibernatorEncoder, TrHibernatorRead, TrHibernatorWrite,
};

use crate::{
    config_::HibernatorConfig,
    error_::HibernatorError,
    format_::{FILE_HEADER_BYTES_, FileFormat_, SLICE_HEADER_BYTES_, SliceHeader_},
    frame_::{
        FrameHeader_, align_up_, frame_align_for_align_, frame_data_offset_for_align_, init_frame_,
    },
    page_::HibernatorPage,
    scheduler_::{WorkerArgs_, cleanup_pages_, worker_main_},
    state_::{
        InitSignal_, Inner_, PagePtr_, ReadNode_, SendPtr_, SharedAccess_, SharedPage_, WriteNode_,
        enqueue_read_, enqueue_write_, frame_layout_for_, lock_shared_, notify_worker_,
        set_upstream_layout_,
    },
};

/// PEBB 的 compio 文件系统 hibernator。
///
/// 一个 `Hibernator` 只服务一个 PEBB。它创建并独占一个专用 I/O 线程，该线程
/// 拥有自己的 compio runtime 与文件设备适配器；**所有 compio API 调用都只发生
/// 在这个线程里**。`Hibernator` 的读写句柄、返回的 `Page` 以及 `Pebb` 本身
/// 都可以在其它线程使用：请求通过控制页里的锁和侵入式队列交给 I/O 线程，完成
/// 后再用标准 `Waker` 唤醒调用方。
///
/// 内存页数量由 [`HibernatorConfig`] 固定：1 页控制页、1 页写端暂存页、其余
/// 用于读端缓存。读缓存页保存的是 decoder 已经恢复出的 `T`；写端暂存页在写
/// 数据与读解码时被互斥借用。默认 encoder/decoder 是 [`MemoryEncoder`] 与
/// [`MemoryDecoder`]，要求 `T: PebbItem`；也可以使用
/// [`create_with_codecs`](Self::create_with_codecs) 接入自定义 codec，从而支持
/// 非 POD 的 `T`（只要 `T: Clone + Sync`）。
///
/// # Examples
///
/// ```no_run
/// use pebb_mq::{PageLayout, PageSize, TrHibernator};
/// use pebb_hib_fs::{Hibernator, HibernatorConfig};
///
/// let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).unwrap();
/// let hib = Hibernator::<u8>::create(
///     std::env::temp_dir().join("pebb-hib-doc-example"),
///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
///     layout,
/// )
/// .unwrap();
/// let (_writer, _reader) = hib.split(layout);
/// ```
pub struct Hibernator<T = u8, A = Global, E = MemoryEncoder<T>, D = MemoryDecoder<T>>
where
    T: Clone,
    A: Allocator + Send,
{
    shared_: PagePtr_,
    encoder_: E,
    _use_t_: PhantomData<fn() -> T>,
    _use_a_: PhantomData<fn() -> A>,
    _use_d_: PhantomData<fn() -> D>,
}

impl<T, A, E, D> Hibernator<T, A, E, D>
where
    T: Clone + Sync,
    A: Allocator + Send + 'static,
    E: TrHibernatorEncoder<T>,
    D: TrHibernatorDecoder<T> + Send + 'static,
    HibernatorError: From<E::Error> + From<D::Error>,
{
    /// 使用指定 codec 与分配器创建 hibernator。
    ///
    /// `encoder` 会随写端句柄移动，在调用线程对 `&[T]` 编码；`decoder` 会移交给
    /// 专用 I/O 线程，在读缓存页中恢复 `T`。`T: Sync` 是读缓存页可以被调用线程
    /// 共享读取的前提；`D: Send` 是 decoder 跨线程移动的前提。
    ///
    /// `path` 是调用方选定的完整文件路径：父目录必须已存在；文件不存在时创建，
    /// 已存在时截断。相对路径在创建时按进程当前工作目录转换为绝对路径。默认在
    /// 最后一个 hibernator 句柄及所有借出页释放、I/O 线程退出后删除该文件；使用
    /// [`HibernatorConfig::with_retain_file`] 设为 `true` 可保留文件。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// extern crate alloc;
    /// use pebb_mq::{MemoryDecoder, MemoryEncoder, PageLayout, PageSize};
    /// use pebb_hib_fs::{Hibernator, HibernatorConfig};
    ///
    /// let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).unwrap();
    /// let _hib = Hibernator::<u8, std::alloc::Global, MemoryEncoder<u8>, MemoryDecoder<u8>>::create_in_with_codecs(
    ///     std::env::temp_dir().join("pebb-hib-codec-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    ///     layout,
    ///     MemoryEncoder::new(),
    ///     MemoryDecoder::new(),
    ///     std::alloc::Global,
    /// )
    /// .unwrap();
    /// ```
    pub fn create_in_with_codecs(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
        layout: PageLayout,
        encoder: E,
        decoder: D,
        alloc: A,
    ) -> Result<Self, HibernatorError> {
        let item_size = size_of::<T>();
        if item_size == 0 {
            return Result::Err(HibernatorError::ZeroSizedItem);
        }
        if layout.bytes() == 0
            || layout.align() == 0
            || !layout.align().is_power_of_two()
            || !layout.bytes().is_multiple_of(item_size)
        {
            return Result::Err(HibernatorError::InvalidLayout);
        }
        let items_per_page = layout.bytes() / item_size;
        if items_per_page == 0 {
            return Result::Err(HibernatorError::InvalidLayout);
        }
        let path = {
            let path = path.as_ref();
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                std::env::current_dir()
                    .map_err(HibernatorError::from)?
                    .join(path)
            }
        };
        let page_bytes = config.page_size().bytes();
        let (frame_align, frame_offset, frame_bytes) = frame_layout_for_::<T>(page_bytes, layout)
            .ok_or_else(|| {
            let needed = frame_data_offset_for_align_(frame_align_for_align_(
                layout.align().max(align_of::<T>()),
            ))
            .saturating_add(item_size);
            HibernatorError::PageTooSmall {
                page_size: page_bytes,
                needed,
            }
        })?;
        let frame_items = frame_bytes / item_size;
        if frame_items == 0 {
            return Result::Err(HibernatorError::PageTooSmall {
                page_size: page_bytes,
                needed: frame_offset.saturating_add(item_size),
            });
        }
        let (format, read_capacity_items) = match encoder.fixed_stride() {
            Option::Some(stride) => {
                if stride == 0 {
                    return Result::Err(HibernatorError::InvalidLayout);
                }
                let page_data_bytes = items_per_page
                    .checked_mul(stride)
                    .ok_or(HibernatorError::OffsetOverflow)?;
                let capacity = frame_items.min(frame_bytes / stride);
                if capacity == 0 {
                    return Result::Err(HibernatorError::EncodedItemTooLarge {
                        capacity: frame_bytes,
                    });
                }
                (
                    FileFormat_::Fixed {
                        stride_: stride,
                        page_bytes_: page_data_bytes,
                    },
                    capacity,
                )
            }
            Option::None => (
                FileFormat_::Variable {
                    slice_payload_bytes_: frame_bytes,
                    slice_header_bytes_: SLICE_HEADER_BYTES_,
                },
                frame_items,
            ),
        };
        let header = format.encode_header_(items_per_page, item_size)?;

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
            // SAFETY: 刚申请的整页内存尚未初始化；先初始化页头，再把数据区清零，
            // 使写端编码和文件暂存阶段可以安全地按 `u8` 切片访问整块数据区。
            unsafe {
                init_frame_(frame, all_frames, ptr::null_mut());
                ptr::write_bytes(frame.cast::<u8>().add(frame_offset), 0, frame_bytes);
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
            frame_bytes_: frame_bytes,
            layout_: layout,
            upstream_items_per_page_: Option::None,
            read_capacity_items_: read_capacity_items,
            format_: format,
            slice_count_: 0,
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
        let args = WorkerArgs_::<A, D> {
            control_: SendPtr_::new_(control_ptr.as_ptr()),
            alloc_: SendPtr_::new_(alloc_ptr.as_ptr()),
            path_: path,
            init_: SendPtr_::new_(init_ptr.as_ptr()),
            retain_file_: config.retain_file(),
            header_: header,
            decoder_: decoder,
        };
        let spawned = thread::Builder::new().spawn(move || worker_main_::<T, D, A>(args));
        match spawned {
            Result::Err(err) => {
                // SAFETY: 工作线程从未启动；控制页里仍保存着 `A`，句柄尚未返回。
                unsafe {
                    let alloc = ptr::read(alloc_ptr.as_ptr());
                    cleanup_pages_::<T, A>(control_ptr, alloc);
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
                            encoder_: encoder,
                            _use_t_: PhantomData,
                            _use_a_: PhantomData,
                            _use_d_: PhantomData,
                        })
                    }
                    Result::Err(err) => Result::Err(err),
                }
            }
        }
    }
}

impl<T, E, D> Hibernator<T, Global, E, D>
where
    T: Clone + Sync,
    E: TrHibernatorEncoder<T>,
    D: TrHibernatorDecoder<T> + Send + 'static,
    HibernatorError: From<E::Error> + From<D::Error>,
{
    /// 使用指定 codec 与全局分配器创建 hibernator。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use pebb_mq::{MemoryDecoder, MemoryEncoder, PageLayout, PageSize};
    /// use pebb_hib_fs::{Hibernator, HibernatorConfig};
    ///
    /// let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).unwrap();
    /// let _hib = Hibernator::<u8, std::alloc::Global, MemoryEncoder<u8>, MemoryDecoder<u8>>::create_with_codecs(
    ///     std::env::temp_dir().join("pebb-hib-codec-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    ///     layout,
    ///     MemoryEncoder::new(),
    ///     MemoryDecoder::new(),
    /// )
    /// .unwrap();
    /// ```
    pub fn create_with_codecs(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
        layout: PageLayout,
        encoder: E,
        decoder: D,
    ) -> Result<Self, HibernatorError> {
        Self::create_in_with_codecs(path, config, layout, encoder, decoder, Global)
    }
}

impl<T, E, D> Hibernator<T, Global, E, D>
where
    T: Clone + Sync,
    E: TrHibernatorEncoder<T> + Default,
    D: TrHibernatorDecoder<T> + Default + Send + 'static,
    HibernatorError: From<E::Error> + From<D::Error>,
{
    /// 使用默认 codec 构造与全局分配器创建 hibernator。
    ///
    /// 本函数会启动一个专用 I/O 线程并在该线程内用 compio 打开文件；它阻塞到
    /// 文件打开成功或失败为止，因此不要求调用线程处于 compio runtime 内。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use pebb_mq::{PageLayout, PageSize};
    /// use pebb_hib_fs::{Hibernator, HibernatorConfig};
    ///
    /// let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).unwrap();
    /// let _hib = Hibernator::<u8>::create(
    ///     std::env::temp_dir().join("pebb-hib-create-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    ///     layout,
    /// )
    /// .unwrap();
    /// ```
    pub fn create(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
        layout: PageLayout,
    ) -> Result<Self, HibernatorError> {
        Self::create_with_codecs(path, config, layout, E::default(), D::default())
    }
}

impl<T, A, E, D> Hibernator<T, A, E, D>
where
    T: Clone + Sync,
    A: Allocator + Send + 'static,
    E: TrHibernatorEncoder<T> + Default,
    D: TrHibernatorDecoder<T> + Default + Send + 'static,
    HibernatorError: From<E::Error> + From<D::Error>,
{
    /// 使用默认 codec 与指定分配器创建 hibernator。
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use pebb_mq::{PageLayout, PageSize};
    /// use pebb_hib_fs::{Hibernator, HibernatorConfig};
    ///
    /// let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).unwrap();
    /// let _hib = Hibernator::<u8, std::alloc::Global, pebb_mq::MemoryEncoder<u8>, pebb_mq::MemoryDecoder<u8>>::create_in(
    ///     std::env::temp_dir().join("pebb-hib-create-in-example"),
    ///     HibernatorConfig::new(PageSize::Z4KB, 8).unwrap(),
    ///     layout,
    ///     std::alloc::Global,
    /// )
    /// .unwrap();
    /// ```
    pub fn create_in(
        path: impl AsRef<Path>,
        config: HibernatorConfig,
        layout: PageLayout,
        alloc: A,
    ) -> Result<Self, HibernatorError> {
        Self::create_in_with_codecs(path, config, layout, E::default(), D::default(), alloc)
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

impl<T, A, E, D> TrHibernator<T> for Hibernator<T, A, E, D>
where
    T: Clone,
    A: Allocator + Send,
    E: TrHibernatorEncoder<T>,
    D: TrHibernatorDecoder<T>,
    HibernatorError: From<E::Error> + From<D::Error>,
{
    type Error = HibernatorError;
    type Page = HibernatorPage<T>;
    type Encoder = E;
    type Decoder = D;
    type Writer = HibernatorWriter<T, E>;
    type Reader = HibernatorReader<T>;

    fn split(self, layout: PageLayout) -> (Self::Writer, Self::Reader) {
        // SAFETY: 当前句柄持有一个外部引用，控制页有效。
        unsafe {
            let shared = self.shared_.ptr_().as_ref();
            let mut inner = lock_shared_(shared);
            let _ = set_upstream_layout_::<T>(&mut inner, layout);
        }
        let Hibernator {
            shared_, encoder_, ..
        } = self;
        let writer = HibernatorWriter {
            shared_: shared_.clone_ref_(),
            encoder_,
            _use_t_: PhantomData,
        };
        let reader = HibernatorReader {
            shared_: shared_.clone_ref_(),
            _use_t_: PhantomData,
        };
        // `shared_` 随后 drop，归还它持有的那一初始引用。
        (writer, reader)
    }
}

/// Hibernator 唯一写端。
///
/// 写端由 PEBB 唯一持有，可以在线程之间移动。写 future 使用自己持有的 encoder
/// 把 `&[T]` 编码到固定暂存页，再交给 I/O 线程按页号顺序写入文件。
///
/// # Examples
///
/// ```no_run
/// use pebb_hib_fs::HibernatorWriter;
///
/// fn accepts_writer<T, E>(_writer: HibernatorWriter<T, E>) {}
/// ```
pub struct HibernatorWriter<T = u8, E = MemoryEncoder<T>> {
    shared_: PagePtr_,
    encoder_: E,
    _use_t_: PhantomData<fn() -> T>,
}

/// Hibernator 共享读端。
///
/// 读端可以由多个线程/多个 reader 同时调用。每个读 future 把自己的节点内嵌在
/// 自己的状态里并登记到共享读队列；I/O 线程合并当前在途需求，从固定数量的
/// 读缓存页里返回解码后的 `T`。
///
/// # Examples
///
/// ```no_run
/// use pebb_hib_fs::HibernatorReader;
///
/// fn accepts_reader<T>(_reader: HibernatorReader<T>) {}
/// ```
pub struct HibernatorReader<T = u8> {
    shared_: PagePtr_,
    _use_t_: PhantomData<fn() -> T>,
}

#[cfg(test)]
impl<T> HibernatorReader<T> {
    pub(crate) fn shared_(&self) -> &PagePtr_ {
        &self.shared_
    }
}

// ---------------------------------------------------------------------------
// 写端辅助函数
// ---------------------------------------------------------------------------

async fn acquire_writer_frame_(
    shared: &SharedPage_,
) -> Result<NonNull<FrameHeader_>, HibernatorError> {
    let frame = poll_fn(|cx| {
        let waker = cx.waker().clone();
        let mut inner = lock_shared_(shared);
        if !inner.writer_busy_ {
            let frame = inner.writer_frame_;
            if frame.is_null() {
                return Poll::Ready(ptr::null_mut());
            }
            inner.writer_busy_ = true;
            inner.writer_waker_ = Option::None;
            return Poll::Ready(frame);
        }
        inner.writer_waker_ = Option::Some(waker);
        Poll::Pending
    })
    .await;
    NonNull::new(frame).ok_or(HibernatorError::Internal)
}

/// 将页帧裸指针包装成可在写 future 中跨线程移动的句柄。
///
/// 写 future 在 `writer_busy_` 期间独占该页帧；I/O 线程不会访问它。包装只
/// 传播裸指针本身，不改变页帧的独占约束。
struct SendFramePtr_ {
    ptr_: NonNull<FrameHeader_>,
}

impl SendFramePtr_ {
    fn new_(ptr: NonNull<FrameHeader_>) -> Self {
        SendFramePtr_ { ptr_: ptr }
    }

    fn get_(&self) -> NonNull<FrameHeader_> {
        self.ptr_
    }
}

// SAFETY: 页帧位于 hibernator 预先分配的固定页池中；在写 future 持有
// `writer_busy_` 的期间，只有该 future 会访问或提交这个页帧。
unsafe impl Send for SendFramePtr_ {}
// SAFETY: 同上；句柄只暴露页帧的独占访问入口，实际解引用仍受 writer_busy_ 约束。
unsafe impl Sync for SendFramePtr_ {}

fn release_writer_frame_(shared: &SharedPage_) {
    let waker = {
        let mut inner = lock_shared_(shared);
        if inner.writer_busy_ {
            inner.writer_busy_ = false;
            inner.writer_waker_.take()
        } else {
            Option::None
        }
    };
    if let Option::Some(waker) = waker {
        waker.wake();
    }
}

/// 借出写端暂存帧的 RAII 保护。
///
/// 若持有者在编码 await 期间被取消或提前返回，guard 的 Drop 会归还
/// `writer_busy_`；真正提交 `WriteNode_` 前调用 `disarm_`，此后由写节点或 I/O
/// 线程负责归还暂存帧。
struct WriterFrameGuard_<'a> {
    shared_: &'a SharedPage_,
    armed_: bool,
}

impl<'a> WriterFrameGuard_<'a> {
    fn new_(shared: &'a SharedPage_) -> Self {
        WriterFrameGuard_ {
            shared_: shared,
            armed_: true,
        }
    }

    fn disarm_(&mut self) {
        self.armed_ = false;
    }
}

impl Drop for WriterFrameGuard_<'_> {
    fn drop(&mut self) {
        if self.armed_ {
            release_writer_frame_(self.shared_);
        }
    }
}

async fn submit_writer_frame_(
    shared: &SharedPage_,
    shared_access: &SharedAccess_,
    disk_offset: u64,
    byte_len: usize,
) -> Result<(), HibernatorError> {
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
    poll_fn(|cx| {
        let ready = {
            let _inner = lock_shared_(shared);
            node.result_.take()
        };
        if let Option::Some(result) = ready {
            return Poll::Ready(result);
        }
        let waker = cx.waker().clone();
        let mut inner = lock_shared_(shared);
        if let Option::Some(result) = node.result_.take() {
            return Poll::Ready(result);
        }
        node.waker_ = Option::Some(waker);
        if !node.queued_ {
            // SAFETY: node 是本 future 状态中的固定局部节点。
            unsafe {
                enqueue_write_(&mut inner, &mut node as *mut WriteNode_);
            }
            notify_worker_(&mut inner, &shared.cond_);
        }
        Poll::Pending
    })
    .await
}

unsafe fn frame_data_bytes_mut_<'a>(
    frame: NonNull<FrameHeader_>,
    data_offset: usize,
    len: usize,
) -> &'a mut [u8] {
    // SAFETY: 帧数据区在创建时清零，之后写端只在独占期间写入；调用方保证返回
    // 引用使用期间没有其它访问。
    unsafe { core::slice::from_raw_parts_mut(frame.as_ptr().cast::<u8>().add(data_offset), len) }
}

// ---------------------------------------------------------------------------
// 写端
// ---------------------------------------------------------------------------

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorWritePage, pub, new(pub(crate)))]
async fn write_page_impl_<'f, T, E, K>(
    writer: &'f mut HibernatorWriter<T, E>,
    page: PageNo,
    data: &'f [T],
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone + 'f,
    E: TrHibernatorEncoder<T> + 'f,
    HibernatorError: From<E::Error>
        + From<SliceBuffError<WriteErrTag>>
        + From<IncompleteError<SliceBuffError<WriteErrTag>>>,
    K: TrCancellationToken,
{
    let mut inner = pin!(write_page_inner_(writer, page, data));
    let mut cancel_fut = pin!(cancel.cancellation());
    poll_fn(|cx| {
        if let Poll::Ready(result) = inner.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        if cancel_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Result::Err(HibernatorError::Cancelled));
        }
        Poll::Pending
    })
    .await
}

async fn write_page_inner_<'f, T, E>(
    writer: &'f mut HibernatorWriter<T, E>,
    page: PageNo,
    data: &'f [T],
) -> Result<(), HibernatorError>
where
    T: Clone + 'f,
    E: TrHibernatorEncoder<T> + 'f,
    HibernatorError: From<E::Error>
        + From<SliceBuffError<WriteErrTag>>
        + From<IncompleteError<SliceBuffError<WriteErrTag>>>,
{
    let shared_access = SharedAccess_::new_(writer.shared_.ptr_());
    // SAFETY: writer 持有控制页引用。
    let shared = unsafe { shared_access.as_ref_() };
    let (items_per_page, frame_bytes, frame_offset, format, initial_slice_count) = {
        let inner = lock_shared_(shared);
        (
            inner
                .upstream_items_per_page_
                .ok_or(HibernatorError::InvalidLayout)?,
            inner.frame_bytes_,
            inner.frame_data_offset_,
            inner.format_,
            inner.slice_count_,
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
    let encoder = &mut writer.encoder_;
    let mut slice_cursor = initial_slice_count;
    match format {
        FileFormat_::Fixed {
            stride_,
            page_bytes_,
        } => {
            if stride_ == 0 {
                return Result::Err(HibernatorError::InvalidLayout);
            }
            let chunk_capacity = frame_bytes / stride_;
            if chunk_capacity == 0 {
                return Result::Err(HibernatorError::EncodedItemTooLarge {
                    capacity: frame_bytes,
                });
            }
            let page_bytes_u64 =
                u64::try_from(page_bytes_).map_err(|_| HibernatorError::OffsetOverflow)?;
            let mut done = 0usize;
            while done < items_per_page {
                let chunk_items = (items_per_page - done).min(chunk_capacity);
                let expected_bytes = chunk_items
                    .checked_mul(stride_)
                    .ok_or(HibernatorError::OffsetOverflow)?;
                let done_u64 = u64::try_from(done).map_err(|_| HibernatorError::OffsetOverflow)?;
                let stride_u64 =
                    u64::try_from(stride_).map_err(|_| HibernatorError::OffsetOverflow)?;
                let disk_offset = page
                    .checked_mul(page_bytes_u64)
                    .and_then(|base| base.checked_add(done_u64.checked_mul(stride_u64)?))
                    .and_then(|x| x.checked_add(FILE_HEADER_BYTES_ as u64))
                    .ok_or(HibernatorError::OffsetOverflow)?;
                let frame = SendFramePtr_::new_(acquire_writer_frame_(shared).await?);
                let mut guard = WriterFrameGuard_::new_(shared);
                let (encode_result, used_bytes) = {
                    let frame_slice =
                        unsafe { frame_data_bytes_mut_(frame.get_(), frame_offset, frame_bytes) };
                    let mut sink = SliceBuffWrite::<u8>::new(&mut frame_slice[..expected_bytes]);
                    let result: Result<(), HibernatorError> = encoder
                        .encode(&data[done..done + chunk_items], &mut sink)
                        .await;
                    let used = expected_bytes.saturating_sub(
                        sink.producer_state()
                            .map(|(free, _)| free)
                            .unwrap_or(expected_bytes),
                    );
                    (result, used)
                };
                if let Result::Err(err) = encode_result {
                    return Result::Err(err);
                }
                if used_bytes != expected_bytes {
                    return Result::Err(HibernatorError::EncodedLengthMismatch {
                        expected: expected_bytes,
                        got: used_bytes,
                    });
                }
                guard.disarm_();
                submit_writer_frame_(shared, &shared_access, disk_offset, used_bytes).await?;
                done += chunk_items;
            }
        }
        FileFormat_::Variable {
            slice_payload_bytes_,
            slice_header_bytes_,
        } => {
            let slot_bytes = slice_payload_bytes_
                .checked_add(slice_header_bytes_)
                .ok_or(HibernatorError::OffsetOverflow)?;
            let slot_bytes_u64 =
                u64::try_from(slot_bytes).map_err(|_| HibernatorError::OffsetOverflow)?;
            let header_bytes_u64 =
                u64::try_from(slice_header_bytes_).map_err(|_| HibernatorError::OffsetOverflow)?;
            let mut item_cursor = 0usize;
            while item_cursor < items_per_page {
                let item_start = item_cursor;
                let slot_offset = slice_cursor
                    .checked_mul(slot_bytes_u64)
                    .and_then(|x| x.checked_add(FILE_HEADER_BYTES_ as u64))
                    .ok_or(HibernatorError::OffsetOverflow)?;
                let frame = SendFramePtr_::new_(acquire_writer_frame_(shared).await?);
                let mut guard = WriterFrameGuard_::new_(shared);
                let mut used_bytes = 0usize;
                let mut slice_items = 0usize;
                while item_cursor < items_per_page {
                    let remaining = slice_payload_bytes_.saturating_sub(used_bytes);
                    if remaining == 0 {
                        break;
                    }
                    let (encode_result, written_bytes) = {
                        let frame_slice = unsafe {
                            frame_data_bytes_mut_(frame.get_(), frame_offset, frame_bytes)
                        };
                        let sink_slice = &mut frame_slice[used_bytes..slice_payload_bytes_];
                        let mut sink = SliceBuffWrite::<u8>::new(sink_slice);
                        let result: Result<(), HibernatorError> = encoder
                            .encode(&data[item_cursor..item_cursor + 1], &mut sink)
                            .await;
                        let written = remaining.saturating_sub(
                            sink.producer_state()
                                .map(|(free, _)| free)
                                .unwrap_or(remaining),
                        );
                        (result, written)
                    };
                    match encode_result {
                        Result::Ok(()) => {
                            used_bytes = used_bytes.saturating_add(written_bytes);
                            slice_items = slice_items.saturating_add(1);
                            item_cursor = item_cursor.saturating_add(1);
                            if written_bytes == remaining {
                                break;
                            }
                        }
                        Result::Err(err) => {
                            if written_bytes == remaining {
                                if slice_items == 0 {
                                    return Result::Err(HibernatorError::EncodedItemTooLarge {
                                        capacity: slice_payload_bytes_,
                                    });
                                }
                                break;
                            }
                            return Result::Err(err);
                        }
                    }
                }
                if slice_items == 0 {
                    return Result::Err(HibernatorError::InvalidFileData);
                }
                if used_bytes != 0 {
                    let payload_offset = slot_offset
                        .checked_add(header_bytes_u64)
                        .ok_or(HibernatorError::OffsetOverflow)?;
                    guard.disarm_();
                    submit_writer_frame_(shared, &shared_access, payload_offset, used_bytes)
                        .await?;
                }
                let header = SliceHeader_ {
                    page_: page,
                    first_item_: u64::try_from(item_start)
                        .map_err(|_| HibernatorError::OffsetOverflow)?,
                    item_count_: u64::try_from(slice_items)
                        .map_err(|_| HibernatorError::OffsetOverflow)?,
                    payload_len_: u64::try_from(used_bytes)
                        .map_err(|_| HibernatorError::OffsetOverflow)?,
                }
                .encode_();
                let frame = if used_bytes != 0 {
                    let frame = SendFramePtr_::new_(acquire_writer_frame_(shared).await?);
                    guard = WriterFrameGuard_::new_(shared);
                    frame
                } else {
                    frame
                };
                let frame_slice =
                    unsafe { frame_data_bytes_mut_(frame.get_(), frame_offset, frame_bytes) };
                frame_slice[..SLICE_HEADER_BYTES_].copy_from_slice(&header);
                guard.disarm_();
                submit_writer_frame_(shared, &shared_access, slot_offset, SLICE_HEADER_BYTES_)
                    .await?;
                slice_cursor = slice_cursor
                    .checked_add(1)
                    .ok_or(HibernatorError::OffsetOverflow)?;
            }
        }
    }
    {
        let mut inner = lock_shared_(shared);
        debug_assert_eq!(inner.committed_pages_, page);
        inner.committed_pages_ = page.checked_add(1).ok_or(HibernatorError::OffsetOverflow)?;
        if format.is_fixed_() {
            // 等长格式没有切片索引。
        } else {
            inner.slice_count_ = slice_cursor;
        }
    }
    Result::Ok(())
}

#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(HibernatorFlush, pub, new(pub(crate)))]
async fn flush_impl_<'f, T, E, K>(
    _writer: &'f mut HibernatorWriter<T, E>,
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone + 'f,
    E: TrHibernatorEncoder<T>,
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
async fn close_impl_<'f, T, E, K>(
    writer: &'f mut HibernatorWriter<T, E>,
    cancel: K,
) -> Result<(), HibernatorError>
where
    T: Clone + 'f,
    E: TrHibernatorEncoder<T>,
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

impl<T, E> TrHibernatorWrite<T> for HibernatorWriter<T, E>
where
    T: Clone,
    E: TrHibernatorEncoder<T>,
    HibernatorError: From<E::Error>
        + From<SliceBuffError<WriteErrTag>>
        + From<IncompleteError<SliceBuffError<WriteErrTag>>>,
{
    type Error = HibernatorError;

    type WritePageAsync<'f>
        = HibernatorWritePageAsync<'f, 'f, T, E>
    where
        Self: 'f,
        T: 'f;

    fn write_page_async<'f>(&'f mut self, page: PageNo, data: &'f [T]) -> Self::WritePageAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        HibernatorWritePageAsync::new(self, page, data)
    }

    fn try_flush(&mut self) -> Result<(), Self::Error> {
        Result::Ok(())
    }

    type FlushAsync<'f>
        = HibernatorFlushAsync<'f, 'f, T, E>
    where
        Self: 'f,
        T: 'f;

    fn flush_async<'f>(&'f mut self) -> Self::FlushAsync<'f>
    where
        Self: 'f,
        T: 'f,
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
        = HibernatorCloseAsync<'f, 'f, T, E>
    where
        Self: 'f,
        T: 'f;

    fn close_async<'f>(&'f mut self) -> Self::CloseAsync<'f>
    where
        Self: 'f,
        T: 'f,
    {
        HibernatorCloseAsync::new(self)
    }
}

// ---------------------------------------------------------------------------
// 读端
// ---------------------------------------------------------------------------

struct ReadRequest_ {
    required_items_: usize,
    remaining_items_: usize,
    max_items_: usize,
}

fn validate_read_(
    shared: &SharedPage_,
    page: PageNo,
    offset: usize,
    demand: &Demand<usize>,
) -> Result<ReadRequest_, PebbConsumerError<HibernatorError>> {
    let inner = lock_shared_(shared);
    let page_capacity = inner
        .upstream_items_per_page_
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
    if offset >= page_capacity {
        return Result::Err(PebbConsumerError::Drained);
    }
    if demand.is_empty() {
        return Result::Err(PebbConsumerError::Drained);
    }
    let remaining = page_capacity - offset;
    let min = demand.min().unwrap_or(0);
    if min > page_capacity {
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
    let capacity = inner.read_capacity_items_;
    if required > capacity {
        return Result::Err(PebbConsumerError::Hibernator(
            HibernatorError::DemandTooLarge { required, capacity },
        ));
    }
    let page_capacity_u64 = u64::try_from(page_capacity)
        .map_err(|_| PebbConsumerError::Hibernator(HibernatorError::OffsetOverflow))?;
    let offset_u64 = u64::try_from(offset)
        .map_err(|_| PebbConsumerError::Hibernator(HibernatorError::OffsetOverflow))?;
    if page
        .checked_mul(page_capacity_u64)
        .and_then(|base| base.checked_add(offset_u64))
        .is_none()
    {
        return Result::Err(PebbConsumerError::Hibernator(
            HibernatorError::OffsetOverflow,
        ));
    }
    Result::Ok(ReadRequest_ {
        required_items_: required,
        remaining_items_: remaining,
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
    T: Clone + 'f,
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
        request.required_items_,
        request.remaining_items_,
        request.max_items_,
    );
    let mut cancel_fut = pin!(cancel.cancellation());
    let waited = poll_fn(|cx| {
        let ready = {
            let _inner = lock_shared_(shared);
            node.result_.take()
        };
        if let Option::Some(result) = ready {
            return Poll::Ready(Option::Some(result));
        }
        if cancel_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Option::None);
        }
        let waker = cx.waker().clone();
        let mut inner = lock_shared_(shared);
        if let Option::Some(result) = node.result_.take() {
            return Poll::Ready(Option::Some(result));
        }
        node.waker_ = Option::Some(waker);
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
        Option::Some(Result::Ok(view)) => SomeOf::new_left(HibernatorPage::<T>::new_(view)),
        Option::Some(Result::Err(err)) => SomeOf::new_right(err),
        Option::None => SomeOf::new_right(PebbConsumerError::Cancelled),
    }
}

impl<T> TrHibernatorRead<T> for HibernatorReader<T>
where
    T: Clone,
{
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
        T: 'f,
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
