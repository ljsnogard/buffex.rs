//! PEBB 核心：页帧侵入式链表、页状态扫描、水位与等待通知。
//!
//! 核心不持有任何 `Vec` 或其它小块容器；所有页帧通过页头里的 `all_next_`
//! 串成一条侵入式链表。由于页数受 `max_pages` 限制，按页遍历这条链表即可完成
//! 页号查找、hot page 选择、最近 reader 进度计算与空闲页帧查找。
//!
//! 向分配器申请的只有整页大小的内存；复用页帧时保留链表链接，只重置页头状态。

use alloc::alloc::{Allocator, Global};
use core::{
    alloc::Layout as CoreLayout,
    borrow::Borrow,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use atomic_sync::mutex::preemptive::SpinningMutexOwned;

use super::{
    config_::{PebbConfig, PebbConfigError},
    error_::PebbConsumerError,
    hib_::{Blackhole, TrHibernator},
    page_::{
        FREE_PAGE_, PageHandle, PageHeader, PageNo, READER_MASK, STATE_EVICTED, STATE_EVICTING,
        STATE_MASK, STATE_SEALED, STATE_WRITING, init_new_page_header_, is_hot_state_,
        reset_page_header_,
    },
    park_::WaitQueue,
    reader_::PebbReader,
    writer_::PebbWriter,
};

/// 页内数据区需要的对齐：同时满足页头与 `T` 的对齐要求。
const fn page_align_<T>() -> usize {
    let item_align = core::mem::align_of::<T>();
    let header_align = core::mem::align_of::<PageHeader>();
    if item_align >= header_align {
        item_align
    } else {
        header_align
    }
}

/// 数据区相对页首的固定偏移；只由 `T` 与固定的 `PageHeader` 决定。
const fn page_data_offset_<T>() -> usize {
    let align = page_align_::<T>();
    let header_size = core::mem::size_of::<PageHeader>();
    (header_size + align - 1) & !(align - 1)
}

/// 校验页大小与 `T` 的组合，并返回单页可容纳的单元数。
///
/// 除 `page_size` 外，其余量都由 `T` 与 `PageHeader` 在编译期确定；这里只做
/// 一次运行时校验，不额外保存几何对象。
fn page_capacity_<T>(page_size: usize) -> Result<usize, PebbConfigError> {
    let item_size = core::mem::size_of::<T>();
    if item_size == 0 {
        return Err(PebbConfigError::ZeroSizedItem);
    }
    let align = page_align_::<T>();
    if align > page_size {
        return Err(PebbConfigError::AlignmentTooLarge { align, page_size });
    }
    let data_offset = page_data_offset_::<T>();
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
    Ok(capacity)
}

/// 页在核心里的分类。
pub(crate) enum PageClass<T> {
    /// 可接受新 reader 的 hot page。
    Hot(PageHandle<T>),
    /// 正在淘汰；对已登记 reader 可读，但不再接受新 reader。
    Evicting,
    /// 已不在页帧中，只能走 hibernator 缺页路径。
    Cold,
    /// 尚未分配（页号在当前生产端之后）。
    Future,
}

pub(crate) struct CoreState<T, A>
where
    T: Clone,
    A: Allocator,
{
    frames_head_: Option<NonNull<PageHeader>>,
    frame_count_: usize,
    hot_count_: usize,
    pub(crate) next_page_: PageNo,
    pub(crate) tail_: Option<PageHandle<T>>,
    pub(crate) evicting_: Option<PageHandle<T>>,
    retain_floor_: PageNo,
    alloc_: A,   // FIXME: allocator 不应该放在 spinning lock 的保护中, allocator 本身就是现成安全的
    page_layout_: CoreLayout,   // FIXME: page_layout_ 疑似是多余的， PageHeader 规格定好，内存按指针大小对齐，不需要这个 layout
    max_pages_: usize,
    pub(crate) high_water_: usize,
}

impl<T, A> Drop for CoreState<T, A>
where
    T: Clone,
    A: Allocator,
{
    fn drop(&mut self) {
        let data_offset = page_data_offset_::<T>();
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心分配、在销毁前仍然存活的页帧。
            let (next, written, base) = unsafe {
                let h = header.as_ref();
                let next = h.all_next_.load(Ordering::Relaxed);
                let written = h.written_.load(Ordering::Acquire) as usize;
                (NonNull::new(next), written, header.as_ptr().cast::<u8>())
            };
            if written != 0 {
                let data = unsafe { base.add(data_offset).cast::<T>() };
                // SAFETY: `written` 是页头发布的已初始化单元数；Pebb 销毁
                // 期间没有读者/写者访问，每个初始化的 T 只 drop 一次。
                unsafe {
                    core::ptr::drop_in_place(core::ptr::slice_from_raw_parts_mut(data, written));
                }
            }
            // SAFETY: 帧由本 allocator 以 `page_layout_` 分配，且只在此处
            // 归还一次。
            unsafe {
                self.alloc_
                    .deallocate(NonNull::new_unchecked(base), self.page_layout_);
            }
            cur = next;
        }
    }
}

impl<T, A> CoreState<T, A>
where
    T: Clone,
    A: Allocator,
{
    fn new_(config: PebbConfig, page_layout: CoreLayout, alloc: A) -> Self {
        CoreState {
            frames_head_: Option::None,
            frame_count_: 0,
            hot_count_: 0,
            next_page_: 0,
            tail_: Option::None,
            evicting_: Option::None,
            retain_floor_: 0,
            alloc_: alloc,
            page_layout_: page_layout,
            max_pages_: config.max_pages_(),
            high_water_: config.high_water_(),
        }
    }

    // ------------------------------------------------------------------
    // 页帧与侵入式链表
    // ------------------------------------------------------------------

    fn page_handle_from_header_(&self, header: NonNull<PageHeader>, page: PageNo) -> PageHandle<T> {
        let base = header.as_ptr().cast::<u8>();
        let data =
            unsafe { NonNull::new_unchecked(base.add(page_data_offset_::<T>()).cast::<T>()) };
        PageHandle {
            page_: page,
            header_: header,
            data_: data,
        }
    }

    fn find_free_frame_(&self) -> Option<NonNull<PageHeader>> {
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心仍然存活的页帧。
            let (page, next) = unsafe {
                let h = header.as_ref();
                (
                    h.page_.load(Ordering::Relaxed),
                    NonNull::new(h.all_next_.load(Ordering::Relaxed)),
                )
            };
            if page == FREE_PAGE_ {
                return Option::Some(header);
            }
            cur = next;
        }
        Option::None
    }

    fn alloc_new_frame_(&mut self, page: PageNo) -> Result<NonNull<PageHeader>, ()> {
        if self.frame_count_ >= self.max_pages_ {
            return Err(());
        }
        let allocation = self.alloc_.allocate(self.page_layout_).map_err(|_| ())?;
        let base = NonNull::new(allocation.as_ptr() as *mut u8).ok_or(())?;
        let header = base.cast::<PageHeader>();
        init_new_page_header_(header, page, self.frames_head_);
        self.frames_head_ = Option::Some(header);
        self.frame_count_ += 1;
        Ok(header)
    }

    pub(crate) fn new_page_(&mut self) -> Result<PageHandle<T>, ()> {
        let page = self.next_page_;
        debug_assert!(page != FREE_PAGE_);
        let header = match self.find_free_frame_() {
            Option::Some(header) => {
                reset_page_header_(header, page);
                header
            }
            Option::None => self.alloc_new_frame_(page)?,
        };
        let handle = self.page_handle_from_header_(header, page);
        self.hot_count_ += 1;
        self.next_page_ = page.wrapping_add(1);
        self.tail_ = Option::Some(handle);
        self.recompute_retain_floor_();
        Ok(handle)
    }

    pub(crate) fn find_page_handle_(&self, page: PageNo) -> Option<PageHandle<T>> {
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心仍然存活的页帧。
            let (header_page, next) = unsafe {
                let h = header.as_ref();
                (
                    h.page_.load(Ordering::Relaxed),
                    NonNull::new(h.all_next_.load(Ordering::Relaxed)),
                )
            };
            if header_page == page {
                return Option::Some(self.page_handle_from_header_(header, page));
            }
            cur = next;
        }
        Option::None
    }

    // ------------------------------------------------------------------
    // hot page 与淘汰
    // ------------------------------------------------------------------

    pub(crate) fn hot_len_(&self) -> usize {
        self.hot_count_
    }

    pub(crate) fn oldest_hot_handle_(&self) -> Option<PageHandle<T>> {
        let mut best: Option<(PageNo, NonNull<PageHeader>)> = Option::None;
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心仍然存活的页帧。
            let (page, gate, next) = unsafe {
                let h = header.as_ref();
                (
                    h.page_.load(Ordering::Relaxed),
                    h.gate_.load(Ordering::Acquire),
                    NonNull::new(h.all_next_.load(Ordering::Relaxed)),
                )
            };
            if page != FREE_PAGE_ && is_hot_state_(gate) && best.is_none_or(|(old, _)| page < old) {
                best = Option::Some((page, header));
            }
            cur = next;
        }
        best.map(|(page, header)| self.page_handle_from_header_(header, page))
    }

    pub(crate) fn classify_page_(&self, page: PageNo) -> PageClass<T> {
        if let Option::Some(handle) = self.find_page_handle_(page) {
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

    /// 把当前尾页从 `WRITING` 封为 `SEALED`，并让 `tail_` 归空。
    pub(crate) fn seal_tail_(&mut self) -> Result<Option<PageHandle<T>>, ()> {
        let Option::Some(handle) = self.tail_.take() else {
            return Ok(Option::None);
        };
        if handle.state_() != STATE_WRITING {
            self.tail_ = Option::Some(handle);
            return Ok(Option::None);
        }
        match handle.try_transition_(STATE_WRITING, STATE_SEALED) {
            Result::Ok(_) => {
                self.recompute_retain_floor_();
                Ok(Option::Some(handle))
            }
            Result::Err(_) => {
                self.tail_ = Option::Some(handle);
                Err(())
            }
        }
    }

    /// 选最旧的完整 `SEALED` 页并开始淘汰（状态切到 `EVICTING`）。
    ///
    /// 只淘汰写满的页：`written_` 必须等于单页容量。
    pub(crate) fn start_eviction_(&mut self, capacity: usize) -> Option<PageHandle<T>> {
        let mut best: Option<(PageNo, NonNull<PageHeader>)> = Option::None;
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心仍然存活的页帧。
            let (page, gate, written, next) = unsafe {
                let h = header.as_ref();
                (
                    h.page_.load(Ordering::Relaxed),
                    h.gate_.load(Ordering::Acquire),
                    h.written_.load(Ordering::Acquire) as usize,
                    NonNull::new(h.all_next_.load(Ordering::Relaxed)),
                )
            };
            if page != FREE_PAGE_
                && (gate & STATE_MASK) == STATE_SEALED
                && written == capacity
                && best.is_none_or(|(old, _)| page < old)
            {
                best = Option::Some((page, header));
            }
            cur = next;
        }
        let (page, header) = best?;
        let handle = self.page_handle_from_header_(header, page);
        match handle.try_transition_(STATE_SEALED, STATE_EVICTING) {
            Result::Ok(_) => {
                self.hot_count_ = self.hot_count_.saturating_sub(1);
                self.evicting_ = Option::Some(handle);
                self.recompute_retain_floor_();
                Option::Some(handle)
            }
            Result::Err(_) => Option::None,
        }
    }

    /// 最近 reader 进度：取所有仍有 reader 登记的页号最小值。
    ///
    /// 已 `EVICTED` 的页在 reader 读完该页前保留登记，因此慢读者跨过淘汰页时
    /// 仍能压住保留水位；没有 reader 登记时退化为最旧的 hot page，再退化为
    /// `next_page_`。
    pub(crate) fn recompute_retain_floor_(&mut self) {
        let mut min_reader: Option<PageNo> = Option::None;
        let mut min_hot: Option<PageNo> = Option::None;
        let mut cur = self.frames_head_;
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本核心仍然存活的页帧。
            let (page, gate, next) = unsafe {
                let h = header.as_ref();
                (
                    h.page_.load(Ordering::Relaxed),
                    h.gate_.load(Ordering::Acquire),
                    NonNull::new(h.all_next_.load(Ordering::Relaxed)),
                )
            };
            if page != FREE_PAGE_ {
                if (gate & READER_MASK) != 0 && min_reader.is_none_or(|old| page < old) {
                    min_reader = Option::Some(page);
                }
                if is_hot_state_(gate) && min_hot.is_none_or(|old| page < old) {
                    min_hot = Option::Some(page);
                }
            }
            cur = next;
        }
        self.retain_floor_ = min_reader.or(min_hot).unwrap_or(self.next_page_);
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
    A: Allocator,
{
    hib_: H,
    capacity_: usize,     // FIXME: 这个 capacity 对使用者来说有什么作用？和 CoreState 里面的 max_pages_ 的关系是？
    core_: SpinningMutexOwned<CoreState<T, A>>,

    // FIXME: 若 Pebb 活在栈上， ParkFuture 所在的线程崩溃，这个 WaitQueue 还安全吗？
    // 不要重新发明 wait queue，想使用 CooperativeRwlock arena 版又不想使用 AllocatorClone 的约束，
    // 可以考虑用 &Allocator 来作为 rwlock 的 Allocator。要么直接采用 AllocatorClone 。
    waits_: WaitQueue,
    epoch_: AtomicU64,    // FIXME: 这个 epoch 的设计用途是什么，为什么需要它？
    closed_: AtomicBool,  // FIXME: 如何表达所有 reader 都已关闭这种情形

    // FIXME: 为什么这里不能直接 AtomicU64, 或者放在 CoreState? 这个参数背后到底是什么算法，运行效率是哪个O(N)？
    retain_pub_: SpinningMutexOwned<Option<PageNo>>,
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
    A: Allocator,
{
    /// 用指定分配器构造 PEBB。
    ///
    /// 只向分配器申请整页大小的内存，不要求 `A: Clone` 或 `A: Default`。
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
        let page_size = config.page_size_().bytes();
        let capacity = page_capacity_::<T>(page_size)?;
        let page_layout = CoreLayout::from_size_align(page_size, page_align_::<T>())
            .map_err(|_| PebbConfigError::InvalidPageSize { bytes: page_size })?;
        let core = CoreState::new_(config, page_layout, alloc);
        let pebb = Pebb {
            hib_: hibernator,
            capacity_: capacity,
            core_: SpinningMutexOwned::new_owned(core),
            waits_: WaitQueue::new(),
            epoch_: AtomicU64::new(0),
            closed_: AtomicBool::new(false),
            retain_pub_: SpinningMutexOwned::new_owned(Option::Some(0)),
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

    pub(crate) fn waits_ref_(&self) -> &WaitQueue {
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

    /// 重新扫描所有页帧并发布最近 reader 的进度提示。
    pub(crate) fn refresh_retain_(&self) {
        self.with_core_(|s| s.recompute_retain_floor_());
        self.publish_retain_();
    }

    /// 完成当前正在进行的淘汰：状态 `EVICTING -> EVICTED`；若无 reader 则
    /// 回收页帧。
    pub(crate) fn finish_eviction_(&self, handle: PageHandle<T>) {
        let mut recycle = false;
        self.with_core_(|s| {
            if s.evicting_.is_some_and(|h| h.page_ == handle.page_) {
                s.evicting_ = Option::None;
            }
            match handle.try_transition_(STATE_EVICTING, STATE_EVICTED) {
                Result::Ok(new_gate) => {
                    if (new_gate & READER_MASK) == 0 {
                        recycle = true;
                    }
                    s.recompute_retain_floor_();
                }
                Result::Err(_) => {
                    debug_assert!(false, "finish_eviction_ on non-evicting page");
                }
            }
        });
        if recycle {
            self.recycle_frame_(handle);
        } else {
            self.publish_retain_();
        }
        self.notify_all_();
    }

    /// 把已确认无人访问的页帧标记为可复用，并 drop 其中的 `T`。
    ///
    /// 页帧保留在全部页帧链表中，供后续分配复用或 `Pebb` 销毁时统一归还；
    /// 不向分配器申请/归还小块内存。
    pub(crate) fn recycle_frame_(&self, handle: PageHandle<T>) {
        // SAFETY: 调用方只在页已 EVICTED、reader 数为 0，或整个 Pebb 正在
        // 销毁时调用。
        unsafe {
            handle.drop_items_();
        }
        self.with_core_(|s| {
            handle.header_().page_.store(FREE_PAGE_, Ordering::Release);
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
    A: Allocator + Send + Sync,
{}

unsafe impl<T, H, A> Sync for Pebb<T, H, A>
where
    T: Clone + Send + Sync,
    H: TrHibernator<T> + Send + Sync,
    A: Allocator + Send + Sync,
{}
