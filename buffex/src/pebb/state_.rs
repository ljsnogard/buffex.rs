//! PEBB 核心：页帧池、页状态队列、reader 注册表与等待通知。

use core::{
    alloc::Layout as CoreLayout,
    borrow::Borrow,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use alloc::{
    alloc::{Allocator, Global},
    vec::Vec,
};
use atomic_sync::mutex::preemptive::SpinningMutexOwned;

use super::{
    config_::{PebbConfig, PebbConfigError},
    error_::PebbConsumerError,
    hib_::{Blackhole, TrHibernator},
    page_::{
        Frame, PageHandle, PageHeader, PageNo, READER_MASK, STATE_EVICTED, STATE_EVICTING,
        STATE_SEALED, STATE_WRITING, init_page_header_,
    },
    park_::WaitQueue,
    reader_::PebbReader,
    writer_::PebbWriter,
};

/// 页几何信息：分配布局、数据区偏移和单页容量。
struct PageGeometry_ {
    layout_: CoreLayout,
    data_offset_: usize,
    capacity_: usize,
}

fn page_geometry_<T>(page_size: usize) -> Result<PageGeometry_, PebbConfigError> {
    let item_size = core::mem::size_of::<T>();
    if item_size == 0 {
        return Err(PebbConfigError::ZeroSizedItem);
    }
    let align = core::mem::align_of::<T>().max(core::mem::align_of::<PageHeader>());
    if align > page_size {
        return Err(PebbConfigError::AlignmentTooLarge { align, page_size });
    }
    let header_size = core::mem::size_of::<PageHeader>();
    let data_offset = (header_size + align - 1) & !(align - 1);
    if data_offset.saturating_add(item_size) > page_size {
        return Err(PebbConfigError::ItemTooLarge {
            item_size,
            page_size,
        });
    }
    let capacity = (page_size - data_offset) / item_size;
    if capacity == 0 {
        return Err(PebbConfigError::ItemTooLarge {
            item_size,
            page_size,
        });
    }
    if capacity > u32::MAX as usize {
        return Err(PebbConfigError::CapacityOverflow);
    }
    let layout_ = CoreLayout::from_size_align(page_size, align)
        .map_err(|_| PebbConfigError::InvalidPageSize { bytes: page_size })?;
    Ok(PageGeometry_ {
        layout_,
        data_offset_: data_offset,
        capacity_: capacity,
    })
}

/// 页在核心表里的分类。
pub(crate) enum PageClass<T> {
    /// 可接受新 reader 的 hot page。
    Hot(PageHandle<T>),
    /// 正在淘汰；对已登记 reader 可读，但不再接受新 reader。
    Evicting,
    /// 已经从核心表中移除，只能走 hibernator 缺页路径。
    Cold,
    /// 尚未分配（页号在当前生产端之后）。
    Future,
}

pub(crate) struct CoreState<T, A>
where
    T: Clone,
    A: Allocator + Clone,
{
    pub(crate) frames_: Vec<Frame<T>, A>,
    pub(crate) free_frames_: Vec<usize, A>,
    pub(crate) hot_: Vec<PageNo, A>,
    pub(crate) hot_head_: usize,
    pub(crate) table_: Vec<Option<PageHandle<T>>, A>,
    pub(crate) next_page_: PageNo,
    pub(crate) tail_: Option<PageHandle<T>>,
    pub(crate) evicting_: Option<PageHandle<T>>,
    pub(crate) readers_: Vec<Option<PageNo>, A>,
    pub(crate) free_reader_slots_: Vec<usize, A>,
    pub(crate) retain_floor_: PageNo,
    pub(crate) alloc_: A,
    pub(crate) page_layout_: CoreLayout,
    pub(crate) data_offset_: usize,
    pub(crate) max_pages_: usize,
    pub(crate) high_water_: usize,
}

impl<T, A> Drop for CoreState<T, A>
where
    T: Clone,
    A: Allocator + Clone,
{
    fn drop(&mut self) {
        for frame in self.frames_.iter() {
            let base = frame.base_.as_ptr();
            let header = unsafe { base.cast::<PageHeader>().as_ref() };
            let written = header
                .map(|h| h.written_.load(Ordering::Acquire) as usize)
                .unwrap_or(0);
            if written != 0 {
                let data = unsafe { base.add(self.data_offset_).cast::<T>() };
                // SAFETY: `written` 是页头发布的已初始化单元数；Pebb 销毁
                // 期间没有读者/写者访问，每个初始化的 T 只 drop 一次。
                unsafe {
                    core::ptr::drop_in_place(core::ptr::slice_from_raw_parts_mut(data, written));
                }
            }
            // SAFETY: 帧由本 allocator 以 `page_layout_` 分配，且只在此处
            // 归还一次。
            unsafe {
                self.alloc_.deallocate(frame.base_, self.page_layout_);
            }
        }
    }
}

impl<T, A> CoreState<T, A>
where
    T: Clone,
    A: Allocator + Clone,
{
    fn new_(config: PebbConfig, geom: PageGeometry_, alloc: A) -> Self {
        CoreState {
            frames_: Vec::new_in(alloc.clone()),
            free_frames_: Vec::new_in(alloc.clone()),
            hot_: Vec::new_in(alloc.clone()),
            hot_head_: 0,
            table_: Vec::new_in(alloc.clone()),
            next_page_: 0,
            tail_: Option::None,
            evicting_: Option::None,
            readers_: Vec::new_in(alloc.clone()),
            free_reader_slots_: Vec::new_in(alloc.clone()),
            retain_floor_: 0,
            alloc_: alloc,
            page_layout_: geom.layout_,
            data_offset_: geom.data_offset_,
            max_pages_: config.max_pages_(),
            high_water_: config.high_water_(),
        }
    }

    // ------------------------------------------------------------------
    // 页帧
    // ------------------------------------------------------------------

    pub(crate) fn frame_handle_(&self, page: PageNo, frame_idx: usize) -> PageHandle<T> {
        let base = unsafe { self.frames_.get_unchecked(frame_idx).base_ };
        let header = unsafe { NonNull::new_unchecked(base.as_ptr().cast::<PageHeader>()) };
        let data =
            unsafe { NonNull::new_unchecked(base.as_ptr().add(self.data_offset_).cast::<T>()) };
        PageHandle {
            page_: page,
            frame_: frame_idx,
            header_: header,
            data_: data,
        }
    }

    pub(crate) fn alloc_frame_(&mut self) -> Result<usize, ()> {
        if let Some(idx) = self.free_frames_.pop() {
            return Ok(idx);
        }
        if self.frames_.len() >= self.max_pages_ {
            return Err(());
        }
        let allocation = self.alloc_.allocate(self.page_layout_).map_err(|_| ())?;
        let base = unsafe { NonNull::new_unchecked(allocation.as_ptr() as *mut u8) };
        init_page_header_(base);
        self.frames_.push(Frame::new_(base));
        Ok(self.frames_.len() - 1)
    }

    pub(crate) fn new_page_(&mut self) -> Result<PageHandle<T>, ()> {
        let page = self.next_page_;
        let frame_idx = self.alloc_frame_()?;
        let frame_base = unsafe { self.frames_.get_unchecked(frame_idx).base_ };
        init_page_header_(frame_base);
        let handle = self.frame_handle_(page, frame_idx);
        self.table_insert_(handle);
        self.hot_push_(page);
        self.next_page_ = page.wrapping_add(1);
        self.tail_ = Option::Some(handle);
        self.recompute_retain_floor_();
        Ok(handle)
    }

    pub(crate) fn recycle_claim_(&mut self, frame_idx: usize) {
        self.free_frames_.push(frame_idx);
        self.recompute_retain_floor_();
    }

    // ------------------------------------------------------------------
    // 页表与 hot 队列
    // ------------------------------------------------------------------

    pub(crate) fn table_slot_(&self, page: PageNo) -> usize {
        (page % (self.max_pages_ as u64)) as usize
    }

    pub(crate) fn table_lookup_(&self, page: PageNo) -> Option<PageHandle<T>> {
        let slot = self.table_slot_(page);
        self.table_
            .get(slot)
            .and_then(|entry| *entry)
            .filter(|h| h.page_ == page)
    }

    pub(crate) fn table_insert_(&mut self, handle: PageHandle<T>) {
        let slot = self.table_slot_(handle.page_);
        if self.table_.len() <= slot {
            self.table_.resize_with(slot + 1, || Option::None);
        }
        self.table_.insert(slot, Option::Some(handle));
    }

    pub(crate) fn table_remove_(&mut self, page: PageNo) {
        let slot = self.table_slot_(page);
        if let Some(entry) = self.table_.get_mut(slot)
            && entry.is_some_and(|h| h.page_ == page)
        {
            *entry = Option::None;
        }
    }

    pub(crate) fn hot_len_(&self) -> usize {
        self.hot_.len() - self.hot_head_
    }

    pub(crate) fn hot_front_(&self) -> Option<PageNo> {
        self.hot_.get(self.hot_head_).copied()
    }

    pub(crate) fn hot_push_(&mut self, page: PageNo) {
        self.hot_.push(page);
    }

    pub(crate) fn hot_pop_front_(&mut self) -> Option<PageNo> {
        let page = self.hot_.get(self.hot_head_).copied()?;
        self.hot_head_ += 1;
        if self.hot_head_ == self.hot_.len() {
            self.hot_.clear();
            self.hot_head_ = 0;
        } else if self.hot_head_ >= 64 && self.hot_head_ * 2 >= self.hot_.len() {
            let keep = self.hot_.len() - self.hot_head_;
            self.hot_.copy_within(self.hot_head_.., 0);
            self.hot_.truncate(keep);
            self.hot_head_ = 0;
        }
        Option::Some(page)
    }

    pub(crate) fn oldest_hot_handle_(&mut self) -> Option<PageHandle<T>> {
        loop {
            let page = self.hot_front_()?;
            match self.table_lookup_(page) {
                Some(h) if h.is_hot_() => return Option::Some(h),
                _ => {
                    self.hot_pop_front_();
                    continue;
                }
            }
        }
    }

    pub(crate) fn classify_page_(&self, page: PageNo) -> PageClass<T> {
        if let Some(handle) = self.table_lookup_(page) {
            return match handle.state_() {
                STATE_WRITING | STATE_SEALED => PageClass::Hot(handle),
                STATE_EVICTING => PageClass::Evicting,
                STATE_EVICTED => PageClass::Cold,
                _ => PageClass::Cold,
            };
        }
        if page < self.next_page_ {
            PageClass::Cold
        } else {
            PageClass::Future
        }
    }

    // ------------------------------------------------------------------
    // 淘汰与封页
    // ------------------------------------------------------------------

    /// 把当前尾页从 WRITING 封为 SEALED，并让 tail_ 归空。
    pub(crate) fn seal_tail_(&mut self) -> Result<Option<PageHandle<T>>, ()> {
        let Some(handle) = self.tail_.take() else {
            return Ok(Option::None);
        };
        if handle.state_() != STATE_WRITING {
            self.tail_ = Option::Some(handle);
            return Ok(Option::None);
        }
        match handle.try_transition_(STATE_WRITING, STATE_SEALED) {
            Ok(_) => {
                self.recompute_retain_floor_();
                Ok(Option::Some(handle))
            }
            Err(_) => {
                self.tail_ = Option::Some(handle);
                Err(())
            }
        }
    }

    /// 选最旧的 SEALED 页并开始淘汰（状态切到 EVICTING）。
    pub(crate) fn start_eviction_(&mut self) -> Option<PageHandle<T>> {
        loop {
            let page = self.hot_front_()?;
            let handle = match self.table_lookup_(page) {
                Some(h) => h,
                None => {
                    self.hot_pop_front_();
                    continue;
                }
            };
            if handle.state_() != STATE_SEALED {
                if !handle.is_hot_() {
                    self.hot_pop_front_();
                    continue;
                }
                return Option::None;
            }
            match handle.try_transition_(STATE_SEALED, STATE_EVICTING) {
                Ok(_) => {
                    self.hot_pop_front_();
                    self.evicting_ = Option::Some(handle);
                    self.recompute_retain_floor_();
                    return Option::Some(handle);
                }
                Err(_) => {
                    if !handle.is_hot_() {
                        self.hot_pop_front_();
                    } else {
                        return Option::None;
                    }
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // reader 注册表
    // ------------------------------------------------------------------

    pub(crate) fn alloc_reader_slot_(&mut self, page: PageNo) -> usize {
        if let Some(idx) = self.free_reader_slots_.pop() {
            self.readers_[idx] = Option::Some(page);
            idx
        } else {
            let idx = self.readers_.len();
            self.readers_.push(Option::Some(page));
            idx
        }
    }

    pub(crate) fn free_reader_slot_(&mut self, idx: usize) {
        if let Some(slot) = self.readers_.get_mut(idx) {
            *slot = Option::None;
            self.free_reader_slots_.push(idx);
            self.recompute_retain_floor_();
        }
    }

    pub(crate) fn set_reader_page_(&mut self, idx: usize, page: PageNo) {
        if let Some(slot) = self.readers_.get_mut(idx) {
            *slot = Option::Some(page);
            self.recompute_retain_floor_();
        }
    }

    pub(crate) fn recompute_retain_floor_(&mut self) {
        let min_reader = self.readers_.iter().filter_map(|slot| *slot).min();
        self.retain_floor_ = match min_reader {
            Some(page) => page,
            None => self.hot_front_().unwrap_or(self.next_page_),
        };
    }
}

/// PEBB 核心类型。
///
/// 本类型本身不区分读写端；通过 [`split`](Self::split) 取得写端与首个读端。
/// 更多 reader 由首个 reader 的 [`try_clone`](PebbReader::try_clone) 创建。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
/// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 4).unwrap();
/// let pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let _ = pebb;
/// ```
pub struct Pebb<T = u8, H = Blackhole, A = Global>
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    hib_: H,
    capacity_: usize,
    core_: SpinningMutexOwned<CoreState<T, A>>,
    waits_: WaitQueue<A>,
    epoch_: AtomicU64,
    closed_: AtomicBool,
    retain_pub_: SpinningMutexOwned<Option<PageNo>>,
    _marker_: core::marker::PhantomData<T>,
}

impl<T, H> Pebb<T, H, Global>
where
    T: Clone,
    H: TrHibernator<T>,
{
    /// 用全局分配器构造 PEBB。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8).unwrap();
    /// let pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
    /// let _ = pebb;
    /// ```
    pub fn new(config: PebbConfig, hibernator: H) -> Result<Self, PebbConfigError> {
        Self::new_in(config, hibernator, Global)
    }
}

impl<T, H, A> Pebb<T, H, A>
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    /// 用指定分配器构造 PEBB。
    ///
    /// # Examples
    ///
    /// ```
    /// extern crate alloc;
    /// use alloc::alloc::Global;
    /// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8).unwrap();
    /// let pebb = Pebb::<u8, Blackhole, Global>::new_in(
    ///     cfg, Blackhole::new(), Global,
    /// ).unwrap();
    /// let _ = pebb;
    /// ```
    pub fn new_in(config: PebbConfig, hibernator: H, alloc: A) -> Result<Self, PebbConfigError> {
        let geom = page_geometry_::<T>(config.page_size_().bytes())?;
        let capacity = geom.capacity_;
        let core = CoreState::new_(config, geom, alloc);
        let pebb = Pebb {
            hib_: hibernator,
            capacity_: capacity,
            core_: SpinningMutexOwned::new_owned(core),
            waits_: WaitQueue::new_in(A::default()),
            epoch_: AtomicU64::new(0),
            closed_: AtomicBool::new(false),
            retain_pub_: SpinningMutexOwned::new_owned(Option::Some(0)),
            _marker_: core::marker::PhantomData,
        };
        pebb.hib_.set_retain_floor(0);
        Ok(pebb)
    }

    /// 从共享句柄拆出一个写端与一个初始 reader，供 `Arc` 等共享所有权句柄使用。
    ///
    /// 与 [`split`](Self::split) 不同，本方法接收一个可克隆的共享所有者
    /// （例如 `Arc<Pebb>`），因此读写端可以分别移动到不同任务/线程。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - `Pebb` 只由这一个共享所有者（及其克隆）持有，且没有其他路径通过
    ///   `&mut Pebb` 再创建 writer/reader；
    /// - 不存在能升级成强引用的弱引用；
    /// - 调用后不再另外构造第二个 writer。
    ///
    /// # Examples
    ///
    /// ```
    /// extern crate alloc;
    /// use alloc::sync::Arc;
    /// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 4).unwrap();
    /// let pebb = Arc::new(Pebb::<u8>::new(cfg, Blackhole::new()).unwrap());
    /// let (writer, reader) = unsafe {
    ///     Pebb::<u8>::split_unchecked(pebb).expect("split succeeds")
    /// };
    /// let _clone = reader.try_clone().expect("clone succeeds");
    /// let _ = writer;
    /// ```
    #[allow(clippy::type_complexity)]
    pub unsafe fn split_unchecked<S>(
        pebb: S,
    ) -> Result<(PebbWriter<S, T, H, A>, PebbReader<S, T, H, A>), PebbConsumerError<H::Error>>
    where
        S: Borrow<Self> + Clone,
    {
        let writer = PebbWriter::new_(pebb.clone());
        let reader = PebbReader::new_(pebb)?;
        Ok((writer, reader))
    }

    /// 拆出一个写端与一个初始 reader；初始 reader 从当前最旧 hot page 起读。
    ///
    /// # Examples
    ///
    /// ```
    /// use abs_buff::{Demand, TrBuffTryWrite, TrBuffWrite};
    /// use abs_buff::buffer::TrSegmMut;
    /// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8).unwrap();
    /// let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
    /// let (mut writer, _reader) = pebb.split().unwrap();
    /// let mut seg = writer
    ///     .try_write(&Demand::no_more_than(3))
    ///     .pick_left()
    ///     .unwrap();
    /// let _ = seg.move_items_from(&[1u8, 2, 3][..]);
    /// ```
    #[allow(clippy::type_complexity)]
    pub fn split(
        &mut self,
    ) -> Result<(PebbWriter<&Self, T, H, A>, PebbReader<&Self, T, H, A>), PebbConsumerError<H::Error>>
    {
        let this: &Self = self;
        let writer = PebbWriter::new_(this);
        let reader = PebbReader::new_(this)?;
        Ok((writer, reader))
    }

    // ------------------------------------------------------------------
    // 内部访问与通知
    // ------------------------------------------------------------------

    pub(crate) fn with_core_<R>(&self, f: impl FnOnce(&mut CoreState<T, A>) -> R) -> R {
        let mut session = self.core_.lock_session();
        let mut guard = match session.lock().wait() {
            Result::Ok(g) => g,
            Result::Err(_) => {
                unreachable!("spinning mutex without cancellation cannot fail")
            }
        };
        f(&mut guard)
    }

    pub(crate) fn hibernator_(&self) -> &H {
        &self.hib_
    }

    pub(crate) fn epoch_(&self) -> u64 {
        self.epoch_.load(Ordering::Acquire)
    }

    pub(crate) fn epoch_ref_(&self) -> &AtomicU64 {
        &self.epoch_
    }

    pub(crate) fn waits_ref_(&self) -> &WaitQueue<A> {
        &self.waits_
    }

    pub(crate) fn capacity_(&self) -> usize {
        self.capacity_
    }

    pub(crate) fn is_closed_(&self) -> bool {
        self.closed_.load(Ordering::Acquire)
    }

    pub(crate) fn notify_all_(&self) {
        self.epoch_.fetch_add(1, Ordering::Release);
        self.waits_.wake_all_();
    }

    pub(crate) fn publish_retain_(&self) {
        let mut session = self.retain_pub_.lock_session();
        let mut guard = match session.lock().wait() {
            Result::Ok(g) => g,
            Result::Err(_) => {
                unreachable!("spinning mutex without cancellation cannot fail")
            }
        };
        let floor = self.with_core_(|s| s.retain_floor_);
        if *guard != Option::Some(floor) {
            self.hib_.set_retain_floor(floor);
            *guard = Option::Some(floor);
        }
    }
}

impl<T, H, A> Pebb<T, H, A>
where
    T: Clone,
    H: TrHibernator<T>,
    A: Allocator + Clone + Default,
{
    /// 完成当前正在进行的淘汰：状态 EVICTING -> EVICTED，移出页表；若无
    /// reader 则回收页帧。
    pub(crate) fn finish_eviction_(&self, handle: PageHandle<T>) {
        let mut recycle = false;
        self.with_core_(|s| {
            if s.evicting_.is_some_and(|h| h.page_ == handle.page_) {
                s.evicting_ = Option::None;
            }
            match handle.try_transition_(STATE_EVICTING, STATE_EVICTED) {
                Result::Ok(new_gate) => {
                    s.table_remove_(handle.page_);
                    s.recompute_retain_floor_();
                    if (new_gate & READER_MASK) == 0 {
                        recycle = true;
                    }
                }
                Result::Err(_) => {
                    debug_assert!(false, "finish_eviction_ on non-evicting page");
                }
            }
        });
        if recycle {
            self.recycle_frame_(handle);
        }
        self.publish_retain_();
        self.notify_all_();
    }

    /// 把已确认无人访问的页帧交回空闲队列，并 drop 其中的 `T`。
    pub(crate) fn recycle_frame_(&self, handle: PageHandle<T>) {
        // SAFETY: 调用方只在页已 EVICTED、reader 数为 0，或整个 Pebb 正在
        // 销毁时调用。
        unsafe {
            handle.drop_items_();
        }
        self.with_core_(|s| {
            s.recycle_claim_(handle.frame_);
            s.recompute_retain_floor_();
        });
        self.publish_retain_();
        self.notify_all_();
    }

    /// 同步封生产端：封尾页、置 closed 并通知所有等待者。
    pub(crate) fn close_producer_sync_(&self) {
        self.with_core_(|s| {
            let _ = s.seal_tail_();
            s.recompute_retain_floor_();
            self.closed_.store(true, Ordering::Release);
        });
        self.publish_retain_();
        self.notify_all_();
    }
}

// 只有显式实现 Send/Sync，避免裸页帧指针被误认为自动线程安全。
unsafe impl<T, H, A> Send for Pebb<T, H, A>
where
    T: Clone + Send + Sync,
    H: TrHibernator<T> + Send + Sync,
    A: Allocator + Clone + Default + Send + Sync,
{
}

unsafe impl<T, H, A> Sync for Pebb<T, H, A>
where
    T: Clone + Send + Sync,
    H: TrHibernator<T> + Send + Sync,
    A: Allocator + Clone + Default + Send + Sync,
{
}
