//! 专用 I/O 工作线程、compio 运行期、文件设备适配与单任务调度。
//!
//! 所有 compio 调用都发生在这个线程里；`Hibernator` 的读写句柄可以在其他线程
//! 上使用，它们只通过控制页中的互斥锁登记需求并等待 `Waker`。文件数据搬运统一
//! 经过 `buffex_compio_adapt` 的设备级适配器，调度器自身不再直接调用 compio 的
//! 位置读写扩展 trait。

use core::{cell::Cell, mem::MaybeUninit, ptr::NonNull, slice, task::Waker};
use std::{
    alloc::{Allocator, Layout},
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    ptr,
    rc::Rc,
};

use compio::{
    buf::{BufResult, IoBuf, IoBufMut},
    fs::{File, OpenOptions},
    io::{AsyncRead, AsyncReadAt, AsyncWrite, AsyncWriteAt},
    runtime::Runtime,
};

use buffex::x_deps::{
    abs_buff::{
        SliceBuffRead,
        error::{ReadErrTag, TaggedError, WriteErrTag},
        io::{TrInput, TrOutput},
    },
    anylr::some_of::SomeLR,
};
use buffex_compio_adapt::{ReadAsInputOwned, WriteAsOutputOwned};
use pebb_mq::{PageNo, TrHibernatorDecoder};

use crate::{
    codec_::PageWriter,
    error_::HibernatorError,
    format_::{FILE_HEADER_BYTES_, FileFormat_, SLICE_HEADER_BYTES_, SliceHeader_},
    frame_::FrameHeader_,
    state_::{
        InitSignal_, Inner_, PageView_, SendPtr_, SharedPage_, WaitWork_, acquire_frame_,
        fail_read_plan_, find_cover_, frame_cache_move_tail_, frame_cache_push_tail_, free_push_,
        lock_shared_, signal_init_, unlink_read_, unlink_write_,
    },
};

/// 传给工作线程的初始化参数。
///
/// 文件头已经由构造线程按 `T` 与 encoder 的固定步长信息算好；decoder 在创建时
/// 移交给专用 I/O 线程，用于把冷页字节解码成读缓存页中的 `T`。
pub(crate) struct WorkerArgs_<A, D> {
    pub(crate) control_: SendPtr_<SharedPage_>,
    pub(crate) alloc_: SendPtr_<A>,
    pub(crate) path_: PathBuf,
    pub(crate) init_: SendPtr_<InitSignal_>,
    pub(crate) retain_file_: bool,
    pub(crate) header_: [u8; FILE_HEADER_BYTES_],
    pub(crate) decoder_: D,
}

/// 拥有自身文件句柄与共享游标的 compio 顺序设备。
///
/// 调度器在每次位置读写前设置共享游标；设备把一次 `AsyncRead`/`AsyncWrite`
/// 交给 compio 的位置读写实现，并把实际完成的字节数推进到游标。它只存在于
/// I/O 线程内，因此使用 `Rc<Cell<_>>` 不需要原子操作。
struct PosFileDevice_ {
    file_: File,
    pos_: Rc<Cell<u64>>,
}

impl PosFileDevice_ {
    fn new_(file: File, pos: Rc<Cell<u64>>) -> Self {
        PosFileDevice_ {
            file_: file,
            pos_: pos,
        }
    }
}

impl AsyncRead for PosFileDevice_ {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let pos = self.pos_.get();
        let BufResult(res, buf) = self.file_.read_at(buf, pos).await;
        if let Result::Ok(n) = res {
            self.pos_.set(pos.saturating_add(n as u64));
        }
        BufResult(res, buf)
    }
}

impl AsyncWrite for PosFileDevice_ {
    async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
        let pos = self.pos_.get();
        let BufResult(res, buf) = self.file_.write_at(buf, pos).await;
        if let Result::Ok(n) = res {
            self.pos_.set(pos.saturating_add(n as u64));
        }
        BufResult(res, buf)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Result::Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Result::Ok(())
    }
}

/// 调度线程持有的文件输入/输出适配器与游标。
struct FileIo_ {
    input_: ReadAsInputOwned<PosFileDevice_>,
    output_: WriteAsOutputOwned<PosFileDevice_>,
    read_pos_: Rc<Cell<u64>>,
    write_pos_: Rc<Cell<u64>>,
}

impl FileIo_ {
    fn new_(file: File, stage_cap: usize) -> Self {
        let read_pos = Rc::new(Cell::new(0u64));
        let write_pos = Rc::new(Cell::new(0u64));
        let input = ReadAsInputOwned::with_capacity(
            PosFileDevice_::new_(file.clone(), read_pos.clone()),
            stage_cap,
        );
        let output = WriteAsOutputOwned::with_capacity(
            PosFileDevice_::new_(file, write_pos.clone()),
            stage_cap,
        );
        FileIo_ {
            input_: input,
            output_: output,
            read_pos_: read_pos,
            write_pos_: write_pos,
        }
    }
}

fn map_read_err_(err: TaggedError<io::Error, ReadErrTag>) -> HibernatorError {
    match err.tag() {
        ReadErrTag::Cancelled => HibernatorError::Cancelled,
        _ => HibernatorError::Io {
            kind: err.err().kind(),
        },
    }
}

fn map_write_err_(err: TaggedError<io::Error, WriteErrTag>) -> HibernatorError {
    match err.tag() {
        WriteErrTag::Cancelled => HibernatorError::Cancelled,
        _ => HibernatorError::Io {
            kind: err.err().kind(),
        },
    }
}

/// 读取一段已初始化的字节切片的未初始化视图，供 `TrOutput::write_async` 使用。
fn as_uninit_source_(source: &[u8]) -> &[MaybeUninit<u8>] {
    // SAFETY: 调用方传入的字节全部已初始化；`u8` 与 `MaybeUninit<u8>` 布局和对齐
    // 相同，按未初始化视图读取已初始化字节是允许的。
    unsafe { slice::from_raw_parts(source.as_ptr().cast::<MaybeUninit<u8>>(), source.len()) }
}

/// 从文件 `offset` 处精确读取 `target.len()` 个字节。
async fn read_exact_at_(
    io: &mut FileIo_,
    offset: u64,
    target: &mut [MaybeUninit<u8>],
) -> Result<(), HibernatorError> {
    io.read_pos_.set(offset);
    let mut done = 0usize;
    while done < target.len() {
        let out = TrInput::<u8>::read_async(&mut io.input_, &mut target[done..]).await;
        match out.into_inner() {
            SomeLR::Left(n) | SomeLR::Both(n, _) => {
                if n == 0 {
                    return Result::Err(HibernatorError::Io {
                        kind: io::ErrorKind::UnexpectedEof,
                    });
                }
                done += n;
            }
            SomeLR::Right(err) => return Result::Err(map_read_err_(err)),
        }
    }
    Result::Ok(())
}

/// 从文件 `offset` 处完整写出 `source` 的全部字节。
async fn write_all_at_(
    io: &mut FileIo_,
    offset: u64,
    source: &[u8],
) -> Result<(), HibernatorError> {
    io.write_pos_.set(offset);
    let src = as_uninit_source_(source);
    let mut done = 0usize;
    while done < src.len() {
        let out = TrOutput::<u8>::write_async(&mut io.output_, &src[done..]).await;
        match out.into_inner() {
            SomeLR::Left(n) | SomeLR::Both(n, _) => {
                if n == 0 {
                    return Result::Err(HibernatorError::Internal);
                }
                done += n;
            }
            SomeLR::Right(err) => return Result::Err(map_write_err_(err)),
        }
    }
    Result::Ok(())
}

struct WritePlan_ {
    frame_: NonNull<FrameHeader_>,
    id_: u64,
    disk_offset_: u64,
    byte_len_: usize,
    data_offset_: usize,
}

struct ReadDecodePlan_ {
    frame_: NonNull<FrameHeader_>,
    staging_frame_: NonNull<FrameHeader_>,
    page_: PageNo,
    start_items_: usize,
    want_items_: usize,
    page_capacity_items_: usize,
    stale_items_: usize,
    data_offset_: usize,
    format_: FileFormat_,
    slice_count_: u64,
}

enum Action_ {
    Exit,
    Wait(u64),
    Wake(Option<Waker>),
    ReadDecode(ReadDecodePlan_),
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
            let offset = (*node).offset_items_;
            let required = (*node).required_items_;
            let frame = find_cover_(inner, (*node).page_, offset, required);
            if !frame.is_null() {
                let window_end = (*frame).item_offset_.saturating_add((*frame).item_count_);
                let available = window_end.saturating_sub(offset);
                let len = available
                    .min((*node).max_items_)
                    .min((*node).remaining_items_);
                if len >= required {
                    let now = next_clock_(inner);
                    (*frame).last_used_ = now;
                    frame_cache_move_tail_(inner, frame);
                    (*frame).pins_ = (*frame).pins_.saturating_add(1);
                    inner.external_refs_ = inner.external_refs_.saturating_add(1);
                    let rel = offset - (*frame).item_offset_;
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

/// 从读队列中选取等待者最多的页，并准备一次解码到读缓存帧的计划。
///
/// 该函数在共享锁内取得读缓存目标帧与写端暂存帧的独占权；调用方必须在锁外
/// drop 目标帧可能残留的旧 `T`，然后执行 `read-decode` 动作。
fn prepare_read_decode_(inner: &mut Inner_) -> Option<ReadDecodePlan_> {
    if inner.read_head_.is_null() || inner.writer_busy_ || inner.write_in_flight_ {
        return None;
    }
    let page_capacity = inner.upstream_items_per_page_?;
    let read_capacity = inner.read_capacity_items_;
    if read_capacity == 0 || inner.writer_frame_.is_null() {
        return None;
    }
    let mut best_page = 0u64;
    let mut best_count = 0usize;
    let mut best_start = usize::MAX;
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
                    min_offset = min_offset.min((*scan).offset_items_);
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
    if !have || best_start >= page_capacity {
        return None;
    }
    let remaining = page_capacity - best_start;
    let want = read_capacity.min(remaining);
    if want == 0 {
        return None;
    }
    // SAFETY: 调用方持有共享锁；取出的帧不在任何链表中。
    let frame = unsafe { acquire_frame_(inner) };
    if frame.is_null() {
        return None;
    }
    let stale_items = unsafe { (*frame).item_count_ };
    unsafe {
        (*frame).item_count_ = 0;
        (*frame).item_offset_ = 0;
        (*frame).page_ = 0;
    }
    let staging = inner.writer_frame_;
    // SAFETY: 两个页帧指针都来自 Inner_ 的固定页池；writer_frame_ 在锁内被
    // 独占标记后不会交给其它角色。
    let frame = NonNull::new(frame)?;
    let staging = NonNull::new(staging)?;
    inner.writer_busy_ = true;
    inner.writer_waker_ = None;
    Some(ReadDecodePlan_ {
        frame_: frame,
        staging_frame_: staging,
        page_: best_page,
        start_items_: best_start,
        want_items_: want,
        page_capacity_items_: page_capacity,
        stale_items_: stale_items,
        data_offset_: inner.frame_data_offset_,
        format_: inner.format_,
        slice_count_: inner.slice_count_,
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

/// 把刚写完的读缓存帧安装进缓存链表。
fn install_read_(
    inner: &mut Inner_,
    frame: NonNull<FrameHeader_>,
    page: u64,
    start_items: usize,
    item_count: usize,
) {
    // SAFETY: 调用方持有共享锁，frame 当前不在任何链表中。
    unsafe {
        let frame = frame.as_ptr();
        (*frame).page_ = page;
        (*frame).item_offset_ = start_items;
        (*frame).item_count_ = item_count;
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

/// 释放并 drop 一个帧数据区里已初始化的 `T`。
///
/// # Safety
///
/// 调用方保证帧当前不在任何可被其它线程访问的链表中，`item_count` 个 `T` 均
/// 已初始化，且不会与其它访问并发。
unsafe fn drop_frame_items_<T>(
    frame: NonNull<FrameHeader_>,
    data_offset: usize,
    item_count: usize,
) {
    if item_count == 0 {
        return;
    }
    // SAFETY: 调用方保证数据区在帧内且 `item_count` 个元素已初始化。
    unsafe {
        let ptr = frame.as_ptr().cast::<u8>().add(data_offset).cast::<T>();
        ptr::drop_in_place(ptr::slice_from_raw_parts_mut(ptr, item_count));
    }
}

fn frame_data_bytes_<'a>(frame: NonNull<FrameHeader_>, data_offset: usize, len: usize) -> &'a [u8] {
    // SAFETY: 调用方保证数据区前 `len` 字节已初始化，并且该帧在返回引用使用
    // 期间保持独占、不被其它角色写入；函数只应在 I/O 调用内部使用。
    unsafe { slice::from_raw_parts(frame.as_ptr().cast::<u8>().add(data_offset), len) }
}

fn frame_data_uninit_<'a>(
    frame: NonNull<FrameHeader_>,
    data_offset: usize,
    len: usize,
) -> &'a mut [MaybeUninit<u8>] {
    // SAFETY: 调用方保证帧在返回引用使用期间独占、不被其它角色访问。
    unsafe {
        slice::from_raw_parts_mut(
            frame
                .as_ptr()
                .cast::<u8>()
                .add(data_offset)
                .cast::<MaybeUninit<u8>>(),
            len,
        )
    }
}

fn frame_items_uninit_<'a, T>(
    frame: NonNull<FrameHeader_>,
    data_offset: usize,
    len: usize,
) -> &'a mut [MaybeUninit<T>] {
    // SAFETY: 调用方保证帧在返回引用使用期间独占、不被其它角色访问。
    unsafe {
        slice::from_raw_parts_mut(
            frame
                .as_ptr()
                .cast::<u8>()
                .add(data_offset)
                .cast::<MaybeUninit<T>>(),
            len,
        )
    }
}

async fn read_slice_header_(
    io: &mut FileIo_,
    slice_index: u64,
    slot_bytes: u64,
    header_bytes: usize,
) -> Result<SliceHeader_, HibernatorError> {
    let base = slice_index
        .checked_mul(slot_bytes)
        .and_then(|x| x.checked_add(FILE_HEADER_BYTES_ as u64))
        .ok_or(HibernatorError::OffsetOverflow)?;
    if header_bytes != SLICE_HEADER_BYTES_ {
        return Result::Err(HibernatorError::InvalidFileData);
    }
    let mut slots = [MaybeUninit::<u8>::uninit(); SLICE_HEADER_BYTES_];
    read_exact_at_(io, base, &mut slots[..]).await?;
    let mut bytes = [0u8; SLICE_HEADER_BYTES_];
    for (dst, src) in bytes.iter_mut().zip(slots.iter()) {
        // SAFETY: `read_exact_at_` 已把全部槽位初始化为有效字节。
        *dst = unsafe { src.assume_init() };
    }
    Result::Ok(SliceHeader_::decode_(&bytes))
}

async fn decode_with_hibernator_error_<T, D>(
    decoder: &mut D,
    reader: &mut SliceBuffRead<'_, u8>,
    skip: usize,
    count: usize,
    writer: &mut PageWriter<'_, T>,
) -> Result<(), HibernatorError>
where
    T: Clone,
    D: TrHibernatorDecoder<T>,
    HibernatorError: From<D::Error>,
{
    TrHibernatorDecoder::<T>::decode::<SliceBuffRead<'_, u8>, PageWriter<'_, T>, HibernatorError>(
        decoder, reader, skip, count, writer,
    )
    .await
}

async fn decode_read_plan_<T, D>(
    io: &mut FileIo_,
    decoder: &mut D,
    plan: &ReadDecodePlan_,
) -> Result<usize, (HibernatorError, usize)>
where
    T: Clone,
    D: TrHibernatorDecoder<T>,
    HibernatorError: From<D::Error>,
{
    match plan.format_ {
        FileFormat_::Fixed {
            stride_,
            page_bytes_,
        } => {
            let byte_len = plan
                .want_items_
                .checked_mul(stride_)
                .ok_or((HibernatorError::OffsetOverflow, 0))?;
            let page_bytes =
                u64::try_from(page_bytes_).map_err(|_| (HibernatorError::OffsetOverflow, 0))?;
            let page = plan.page_;
            let start = u64::try_from(plan.start_items_)
                .map_err(|_| (HibernatorError::OffsetOverflow, 0))?;
            let stride =
                u64::try_from(stride_).map_err(|_| (HibernatorError::OffsetOverflow, 0))?;
            let disk_offset = page
                .checked_mul(page_bytes)
                .and_then(|x| x.checked_add(start.checked_mul(stride)?))
                .and_then(|x| x.checked_add(FILE_HEADER_BYTES_ as u64))
                .ok_or((HibernatorError::OffsetOverflow, 0))?;
            let staging = frame_data_uninit_(plan.staging_frame_, plan.data_offset_, byte_len);
            read_exact_at_(io, disk_offset, staging)
                .await
                .map_err(|err| (err, 0))?;
            let bytes = frame_data_bytes_(plan.staging_frame_, plan.data_offset_, byte_len);
            let mut reader = SliceBuffRead::<u8>::new(bytes);
            let dest = frame_items_uninit_::<T>(plan.frame_, plan.data_offset_, plan.want_items_);
            let mut writer = PageWriter::new_(dest);
            let result = decode_with_hibernator_error_::<T, D>(
                decoder,
                &mut reader,
                0,
                plan.want_items_,
                &mut writer,
            )
            .await;
            let written = writer.written_();
            match result {
                Result::Ok(()) => {
                    if written == plan.want_items_ {
                        Result::Ok(written)
                    } else {
                        Result::Err((
                            HibernatorError::InvalidDecodedCount {
                                expected: plan.want_items_,
                                got: written,
                            },
                            written,
                        ))
                    }
                }
                Result::Err(err) => Result::Err((err, written)),
            }
        }
        FileFormat_::Variable {
            slice_payload_bytes_,
            slice_header_bytes_,
        } => {
            let slot_bytes = u64::try_from(
                slice_payload_bytes_
                    .checked_add(slice_header_bytes_)
                    .ok_or((HibernatorError::OffsetOverflow, 0))?,
            )
            .map_err(|_| (HibernatorError::OffsetOverflow, 0))?;
            if plan.slice_count_ == 0 {
                return Result::Err((HibernatorError::InvalidFileData, 0));
            }
            let start_u64 = u64::try_from(plan.start_items_)
                .map_err(|_| (HibernatorError::OffsetOverflow, 0))?;
            let mut lo = 0u64;
            let mut hi = plan.slice_count_;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let hdr = read_slice_header_(io, mid, slot_bytes, slice_header_bytes_)
                    .await
                    .map_err(|err| (err, 0))?;
                let order = (hdr.page_, hdr.first_item_).cmp(&(plan.page_, start_u64));
                if order != core::cmp::Ordering::Greater {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if lo == 0 {
                return Result::Err((HibernatorError::InvalidFileData, 0));
            }
            let mut slice_index = lo - 1;
            let mut written = 0usize;
            let mut item_cursor = plan.start_items_;
            loop {
                if written >= plan.want_items_ {
                    return Result::Ok(written);
                }
                if slice_index >= plan.slice_count_ {
                    return Result::Err((HibernatorError::InvalidFileData, written));
                }
                let hdr = read_slice_header_(io, slice_index, slot_bytes, slice_header_bytes_)
                    .await
                    .map_err(|err| (err, written))?;
                let first = usize::try_from(hdr.first_item_)
                    .map_err(|_| (HibernatorError::InvalidFileData, written))?;
                let count = usize::try_from(hdr.item_count_)
                    .map_err(|_| (HibernatorError::InvalidFileData, written))?;
                let payload_len = usize::try_from(hdr.payload_len_)
                    .map_err(|_| (HibernatorError::InvalidFileData, written))?;
                if hdr.page_ != plan.page_
                    || count == 0
                    || first >= plan.page_capacity_items_
                    || first.saturating_add(count) > plan.page_capacity_items_
                    || payload_len > slice_payload_bytes_
                    || item_cursor < first
                    || item_cursor >= first.saturating_add(count)
                {
                    return Result::Err((HibernatorError::InvalidFileData, written));
                }
                let skip = item_cursor - first;
                let available = first.saturating_add(count) - item_cursor;
                let take = plan.want_items_.saturating_sub(written).min(available);
                if take == 0 {
                    return Result::Err((HibernatorError::InvalidFileData, written));
                }
                let payload_offset = slice_index
                    .checked_mul(slot_bytes)
                    .and_then(|x| {
                        x.checked_add(slice_header_bytes_ as u64)
                            .and_then(|y| y.checked_add(FILE_HEADER_BYTES_ as u64))
                    })
                    .ok_or((HibernatorError::OffsetOverflow, written))?;
                let staging =
                    frame_data_uninit_(plan.staging_frame_, plan.data_offset_, payload_len);
                read_exact_at_(io, payload_offset, staging)
                    .await
                    .map_err(|err| (err, written))?;
                let bytes = frame_data_bytes_(plan.staging_frame_, plan.data_offset_, payload_len);
                let mut reader = SliceBuffRead::<u8>::new(bytes);
                let dest =
                    frame_items_uninit_::<T>(plan.frame_, plan.data_offset_, plan.want_items_);
                let mut writer = PageWriter::new_(&mut dest[written..written + take]);
                let result = decode_with_hibernator_error_::<T, D>(
                    decoder,
                    &mut reader,
                    skip,
                    take,
                    &mut writer,
                )
                .await;
                let this_written = writer.written_();
                match result {
                    Result::Ok(()) => {
                        if this_written != take {
                            return Result::Err((
                                HibernatorError::InvalidDecodedCount {
                                    expected: take,
                                    got: this_written,
                                },
                                written + this_written,
                            ));
                        }
                    }
                    Result::Err(err) => {
                        return Result::Err((err, written + this_written));
                    }
                }
                written += take;
                item_cursor += take;
                slice_index = slice_index.saturating_add(1);
            }
        }
    }
}

async fn run_scheduler_<T, D>(control: NonNull<SharedPage_>, io: &mut FileIo_, decoder: &mut D)
where
    T: Clone,
    D: TrHibernatorDecoder<T>,
    HibernatorError: From<D::Error>,
{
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
            } else if let Some(plan) = prepare_read_decode_(&mut inner) {
                Action_::ReadDecode(plan)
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
                let source = frame_data_bytes_(plan.frame_, plan.data_offset_, plan.byte_len_);
                {
                    let mut inner = lock_shared_(shared);
                    inner.write_ios_ = inner.write_ios_.saturating_add(1);
                }
                let result = write_all_at_(io, plan.disk_offset_, source).await;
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
            Action_::ReadDecode(plan) => {
                // SAFETY: 目标帧在 prepare 时已从链表中取出并独占；残留元素只属于
                // 该帧且当前没有读者 pin 住它。
                unsafe {
                    drop_frame_items_::<T>(plan.frame_, plan.data_offset_, plan.stale_items_);
                }
                {
                    let mut inner = lock_shared_(shared);
                    inner.read_ios_ = inner.read_ios_.saturating_add(1);
                }
                let result = decode_read_plan_::<T, D>(io, decoder, &plan).await;
                match result {
                    Result::Ok(written) => {
                        let writer_waker = {
                            let mut inner = lock_shared_(shared);
                            install_read_(
                                &mut inner,
                                plan.frame_,
                                plan.page_,
                                plan.start_items_,
                                written,
                            );
                            inner.writer_busy_ = false;
                            inner.write_in_flight_ = false;
                            inner.writer_waker_.take()
                        };
                        if let Some(waker) = writer_waker {
                            waker.wake();
                        }
                    }
                    Result::Err((err, initialized)) => {
                        let writer_waker = {
                            let mut inner = lock_shared_(shared);
                            // SAFETY: 目标帧仍未进入缓存链表，可记录待释放数量并归还。
                            unsafe {
                                (*plan.frame_.as_ptr()).item_count_ = initialized;
                            }
                            inner.writer_busy_ = false;
                            inner.write_in_flight_ = false;
                            inner.writer_waker_.take()
                        };
                        if let Some(waker) = writer_waker {
                            waker.wake();
                        }
                        // SAFETY: 失败路径上帧仍由本调度线程独占。
                        unsafe {
                            drop_frame_items_::<T>(plan.frame_, plan.data_offset_, initialized);
                        }
                        loop {
                            let waker = {
                                let mut inner = lock_shared_(shared);
                                // SAFETY: 目标帧尚未进入任何链表，可以安全归还。
                                unsafe {
                                    (*plan.frame_.as_ptr()).item_count_ = 0;
                                    free_push_(&mut inner, plan.frame_.as_ptr());
                                }
                                unsafe {
                                    fail_read_plan_(
                                        &mut inner,
                                        plan.page_,
                                        plan.start_items_,
                                        plan.want_items_,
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
pub(crate) unsafe fn cleanup_pages_<T, A>(control: NonNull<SharedPage_>, alloc: A)
where
    T: Clone,
    A: Allocator + Send + 'static,
{
    // SAFETY: 调用方保证控制页有效。
    let shared = unsafe { control.as_ref() };
    let (all_frames, page_bytes, frame_align, frame_data_offset) = {
        let inner = lock_shared_(shared);
        (
            inner.all_frames_,
            inner.page_bytes_,
            inner.frame_align_,
            inner.frame_data_offset_,
        )
    };
    let control_align = core::mem::align_of::<SharedPage_>().max(core::mem::align_of::<A>());
    // SAFETY: 调用方保证没有其它线程访问控制页；先析构其中的 `Mutex`/`Condvar`。
    unsafe {
        ptr::drop_in_place(control.as_ptr());
    }
    let frame_layout = unsafe { Layout::from_size_align_unchecked(page_bytes, frame_align) };
    let mut current = all_frames;
    while !current.is_null() {
        // SAFETY: 页帧链表有效，先读取 next 与已初始化的 T 数量，再 drop 元素并
        // 释放当前页。
        unsafe {
            let next = (*current).all_next_;
            let item_count = (*current).item_count_;
            if item_count != 0 {
                let frame = NonNull::new_unchecked(current);
                drop_frame_items_::<T>(frame, frame_data_offset, item_count);
            }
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
/// 文件打开、文件头写入与所有后续 compio 调用都只发生在这里；打开并写好文件头
/// 后通过 [`InitSignal_`] 告知调用方，随后进入调度循环。
pub(crate) fn worker_main_<T, D, A>(args: WorkerArgs_<A, D>)
where
    T: Clone,
    D: TrHibernatorDecoder<T> + Send + 'static,
    HibernatorError: From<D::Error>,
    A: Allocator + Send + 'static,
{
    let WorkerArgs_ {
        control_: control,
        alloc_: alloc_ptr,
        path_: path,
        init_: init,
        retain_file_,
        header_,
        decoder_: mut decoder,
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
            let runtime = Runtime::new()
                .map_err(|err: io::Error| HibernatorError::Io { kind: err.kind() })?;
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
                .map_err(|err: io::Error| HibernatorError::Io { kind: err.kind() })?;
            Result::Ok((runtime, file))
        },
    ));

    match opened {
        Result::Ok(Result::Ok((runtime, file))) => {
            let stage_cap = {
                let inner = lock_shared_(unsafe { control.as_ref() });
                inner
                    .frame_bytes_
                    .max(FILE_HEADER_BYTES_)
                    .max(SLICE_HEADER_BYTES_)
                    .max(1)
            };
            let mut io = FileIo_::new_(file, stage_cap);
            let header_result = runtime.block_on(write_all_at_(&mut io, 0, &header_));
            match header_result {
                Result::Ok(()) => {
                    // SAFETY: 调用方仍在 InitSignal_::wait_ 内等待，通知后本线程
                    // 不再访问它。
                    unsafe { signal_init_(init, Result::Ok(())) };
                    runtime.block_on(run_scheduler_::<T, D>(control, &mut io, &mut decoder));
                    drop(io);
                    drop(runtime);
                    if !retain_file_ {
                        let _ = std::fs::remove_file(&path);
                    }
                }
                Result::Err(err) => {
                    // SAFETY: 调用方仍在等待初始化结果。
                    unsafe { signal_init_(init, Result::Err(err)) };
                    drop(io);
                    drop(runtime);
                    // 初始化失败不删除文件，避免误删调用方已有文件。
                }
            }
            // SAFETY: 调度循环只在外部引用归零时退出；初始化失败时也没有返回
            // 任何句柄或 Page。
            unsafe { cleanup_pages_::<T, A>(control, alloc) };
        }
        Result::Ok(Result::Err(err)) => {
            // SAFETY: 调用方仍在等待初始化结果。
            unsafe { signal_init_(init, Result::Err(err)) };
            // SAFETY: 初始化失败，没有句柄或 Page 被交给调用方。
            unsafe { cleanup_pages_::<T, A>(control, alloc) };
        }
        Result::Err(_) => {
            // SAFETY: 调用方仍在等待初始化结果。
            unsafe { signal_init_(init, Result::Err(HibernatorError::WorkerPanicked)) };
            // SAFETY: 初始化失败，没有句柄或 Page 被交给调用方。
            unsafe { cleanup_pages_::<T, A>(control, alloc) };
        }
    }
}
