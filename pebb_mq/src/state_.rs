//! PEBB 核心：页帧侵入式链表、页状态扫描、水位与等待通知。
//!
//! 核心不持有任何 `Vec` 或其它小块容器；所有页帧通过页头里的 `all_next_`
//! 串成一条侵入式链表。由于页数受 `max_pages` 限制，按页遍历这条链表即可完成
//! 页号查找、hot page 选择、最近 reader 进度计算与空闲页帧查找。
//!
//! reader 游标另外用嵌在 `ReaderSlot_` 中的侵入式 treap 维护有序索引，用于
//! O(log R) 的 next-use 距离查询与保留水位最小游标查询。高水位时核心按游标
//! 分布选择淘汰 victim 或把新页标记为绕过暂存页；绕过页写满后立即淘汰，并在
//! 淘汰前按页号顺序预写更旧的 hot 页，以满足顺序提交型 hibernator。
//!
//! 页帧只向 `A` 申请整页大小的内存；reader 槽位等小块控制结构由以 `A` 为
//! backing 的 `BumpListAlloc` 分配。复用页帧时保留链表链接，只重置页头状态。

use alloc::alloc::{Allocator, Global};
use core::{
    alloc::Layout as CoreLayout,
    borrow::Borrow,
    cell::UnsafeCell,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use atomic_sync::mutex::preemptive::SpinningMutexOwned;
use bumplist_alloc::{BigPage, BumpListAlloc, MostFullFirst, PageSize as MetaPageSize};

use super::{
    config_::{PebbConfig, PebbConfigError, validate_page_size_},
    error_::PebbConsumerError,
    hib_::{Blackhole, PageLayout, TrHibernator, TrHibernatorRead},
    item_::PebbItem,
    page_::{
        AttachError, FREE_PAGE_, PageHandle, PageHeader, PageNo, READER_MASK, STATE_EVICTED,
        STATE_EVICTING, STATE_MASK, STATE_SEALED, STATE_WRITING, init_new_page_header_,
        is_hot_state_, reset_page_header_,
    },
    park_::WaitQueue,
    reader_::PebbReader,
    reader_slot_::{ReaderSlot_, reader_priority_},
    shared_alloc_::SharedAlloc_,
    writer_::PebbWriter,
};

/// reader 槽位等控制结构使用的元数据页大小。
const META_PAGE_SIZE_: MetaPageSize = MetaPageSize::P1K;
/// 元数据分配器类型：普通页承载小对象；超过普通页容量的元数据请求走 BigPage。
type MetaAlloc_<A> = BumpListAlloc<BigPage<MostFullFirst>, SharedAlloc_<A>>;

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
pub(crate) fn page_capacity_<T>(page_size: usize) -> Result<usize, PebbConfigError> {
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
    /// 已不在页帧中，只能走 hibernator 冷页路径。
    Cold,
    /// 尚未分配（页号在当前生产端之后）。
    Future,
}

pub(crate) struct CoreState<T>
where
    T: PebbItem,
{
    frames_head_: Option<NonNull<PageHeader>>,
    frame_count_: usize,
    hot_count_: usize,
    pub(crate) next_page_: PageNo,
    pub(crate) tail_: Option<PageHandle<T>>,
    pub(crate) evicting_: Option<PageHandle<T>>,
    retain_floor_: PageNo,
    max_pages_: usize,
    pub(crate) high_water_: usize,
    /// 所有存活 reader 槽位的双向链表表头。
    readers_head_: Option<NonNull<ReaderSlot_>>,
    /// 所有存活 reader 游标的有序索引（侵入式 treap 根）。
    reader_tree_: Option<NonNull<ReaderSlot_>>,
    /// 当前绕过/写穿的暂存页；它在写满后立即进入淘汰，不长期占用 hot 配额。
    pub(crate) bypass_page_: Option<PageHandle<T>>,
    /// 已按页号顺序写入 hibernator 的连续页上界：`< persisted_through_` 的页
    /// 都已持久化。用于满足 hibernator 的顺序写约束，并在淘汰已预写页时跳过
    /// 重复写入。
    persisted_through_: PageNo,
    #[cfg(test)]
    bypass_count_: u64,
    #[cfg(test)]
    eviction_count_: u64,
}

impl<T> CoreState<T>
where
    T: PebbItem,
{
    fn new_(config: PebbConfig) -> Self {
        CoreState {
            frames_head_: Option::None,
            frame_count_: 0,
            hot_count_: 0,
            next_page_: 0,
            tail_: Option::None,
            evicting_: Option::None,
            retain_floor_: 0,
            max_pages_: config.max_pages_(),
            high_water_: config.high_water_(),
            readers_head_: Option::None,
            reader_tree_: Option::None,
            bypass_page_: Option::None,
            persisted_through_: 0,
            #[cfg(test)]
            bypass_count_: 0,
            #[cfg(test)]
            eviction_count_: 0,
        }
    }

    // ------------------------------------------------------------------
    // 页帧与侵入式链表
    // ------------------------------------------------------------------

    pub(crate) fn page_handle_from_header_(
        &self,
        header: NonNull<PageHeader>,
        page: PageNo,
    ) -> PageHandle<T> {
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

    /// 占用一个尚未分配的页帧名额，供锁外分配内存使用。
    pub(crate) fn reserve_new_frame_(&mut self) -> bool {
        if self.frame_count_ >= self.max_pages_ {
            return false;
        }
        self.frame_count_ += 1;
        true
    }

    /// 撤销尚未落位的页帧名额预留。
    pub(crate) fn cancel_frame_reservation_(&mut self) {
        debug_assert!(self.frame_count_ > 0);
        self.frame_count_ -= 1;
    }

    /// 把已经分配好的页帧头安装到链表，并把它设为新的尾页。
    ///
    /// 调用方必须先通过 [`reserve_new_frame_`](Self::reserve_new_frame_) 预留
    /// 一个名额；本方法不会再次增加 `frame_count_`。
    pub(crate) fn install_new_frame_(
        &mut self,
        page: PageNo,
        header: NonNull<PageHeader>,
    ) -> PageHandle<T> {
        debug_assert!(page != FREE_PAGE_);
        init_new_page_header_(header, page, self.frames_head_);
        self.frames_head_ = Option::Some(header);
        self.finish_page_creation_(page, header)
    }

    /// 复用链表中标记为空闲的页帧作为新的尾页。
    pub(crate) fn take_free_frame_(&mut self, page: PageNo) -> Option<PageHandle<T>> {
        debug_assert!(page != FREE_PAGE_);
        let header = self.find_free_frame_()?;
        reset_page_header_(header, page);
        Option::Some(self.finish_page_creation_(page, header))
    }

    fn finish_page_creation_(
        &mut self,
        page: PageNo,
        header: NonNull<PageHeader>,
    ) -> PageHandle<T> {
        let handle = self.page_handle_from_header_(header, page);
        self.hot_count_ += 1;
        self.next_page_ = page.wrapping_add(1);
        self.tail_ = Option::Some(handle);
        self.recompute_retain_floor_();
        handle
    }

    /// 当前可供新页使用的帧槽位数：空闲帧加上尚未分配的帧名额。
    pub(crate) fn available_frame_slots_(&self) -> usize {
        let mut free = 0usize;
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
                free += 1;
            }
            cur = next;
        }
        free.saturating_add(self.max_pages_.saturating_sub(self.frame_count_))
    }

    /// 取走全部页帧链表，供 PEBB 在自己析构时统一归还分配器。
    pub(crate) fn take_frames_(&mut self) -> Option<NonNull<PageHeader>> {
        let frames = self.frames_head_.take();
        self.frame_count_ = 0;
        self.hot_count_ = 0;
        self.tail_ = Option::None;
        self.evicting_ = Option::None;
        frames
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

    fn reader_key_(slot: NonNull<ReaderSlot_>) -> (PageNo, usize) {
        // SAFETY: 槽位在调用方持有核心锁期间有效。
        unsafe { ((*slot.as_ptr()).page_, slot.as_ptr() as usize) }
    }

    /// 按 `key` 把 treap 拆成（小于 `key`，大于等于 `key`）两棵子树。
    fn treap_split_(
        root: Option<NonNull<ReaderSlot_>>,
        key: (PageNo, usize),
    ) -> (Option<NonNull<ReaderSlot_>>, Option<NonNull<ReaderSlot_>>) {
        let Option::Some(root) = root else {
            return (Option::None, Option::None);
        };
        let root_ptr = root.as_ptr();
        // SAFETY: `root` 是仍在树中的 reader 槽位，调用方持有核心锁。
        let root_key = unsafe { ((*root_ptr).page_, root_ptr as usize) };
        if root_key < key {
            // SAFETY: 右子树仍由同一 treap 拥有，递归只修改树内指针。
            let (left, right) = Self::treap_split_(unsafe { (*root_ptr).tree_right_ }, key);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_right_ = left;
            }
            (Option::Some(root), right)
        } else {
            // SAFETY: 左子树仍由同一 treap 拥有，递归只修改树内指针。
            let (left, right) = Self::treap_split_(unsafe { (*root_ptr).tree_left_ }, key);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_left_ = right;
            }
            (left, Option::Some(root))
        }
    }

    /// 合并两棵满足左树所有键小于右树所有键的 treap。
    fn treap_merge_(
        left: Option<NonNull<ReaderSlot_>>,
        right: Option<NonNull<ReaderSlot_>>,
    ) -> Option<NonNull<ReaderSlot_>> {
        match (left, right) {
            (Option::None, other) | (other, Option::None) => other,
            (Option::Some(left), Option::Some(right)) => {
                let left_ptr = left.as_ptr();
                let right_ptr = right.as_ptr();
                // SAFETY: 两个指针都指向树中的 reader 槽位。
                let (left_priority, right_priority) =
                    unsafe { ((*left_ptr).tree_priority_, (*right_ptr).tree_priority_) };
                if left_priority >= right_priority {
                    // SAFETY: 递归合并的是左树右子树与右树，仍满足 BST 顺序。
                    let merged =
                        Self::treap_merge_(unsafe { (*left_ptr).tree_right_ }, Option::Some(right));
                    // SAFETY: `left_ptr` 有效且没有别名。
                    unsafe {
                        (*left_ptr).tree_right_ = merged;
                    }
                    Option::Some(left)
                } else {
                    // SAFETY: 递归合并的是左树与右树左子树，仍满足 BST 顺序。
                    let merged =
                        Self::treap_merge_(Option::Some(left), unsafe { (*right_ptr).tree_left_ });
                    // SAFETY: `right_ptr` 有效且没有别名。
                    unsafe {
                        (*right_ptr).tree_left_ = merged;
                    }
                    Option::Some(right)
                }
            }
        }
    }

    /// 把 `node` 插入按 `(page_, 地址)` 排序的 treap。
    fn treap_insert_(
        root: Option<NonNull<ReaderSlot_>>,
        node: NonNull<ReaderSlot_>,
    ) -> Option<NonNull<ReaderSlot_>> {
        let Option::Some(root) = root else {
            // SAFETY: 新节点进入空树，先把左右孩子清空。
            unsafe {
                let node_ptr = node.as_ptr();
                (*node_ptr).tree_left_ = Option::None;
                (*node_ptr).tree_right_ = Option::None;
            }
            return Option::Some(node);
        };
        let root_ptr = root.as_ptr();
        let node_ptr = node.as_ptr();
        // SAFETY: 两个指针都指向有效 reader 槽位。
        let (root_priority, node_priority, root_key, node_key) = unsafe {
            (
                (*root_ptr).tree_priority_,
                (*node_ptr).tree_priority_,
                ((*root_ptr).page_, root_ptr as usize),
                ((*node_ptr).page_, node_ptr as usize),
            )
        };
        if node_priority > root_priority {
            let (left, right) = Self::treap_split_(Option::Some(root), node_key);
            // SAFETY: 新节点尚未属于任何树，可以接管拆分出的左右子树。
            unsafe {
                (*node_ptr).tree_left_ = left;
                (*node_ptr).tree_right_ = right;
            }
            return Option::Some(node);
        }
        if node_key < root_key {
            // SAFETY: 递归插入左子树，节点仍在同一 treap 中。
            let child = Self::treap_insert_(unsafe { (*root_ptr).tree_left_ }, node);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_left_ = child;
            }
        } else {
            // SAFETY: 递归插入右子树，节点仍在同一 treap 中。
            let child = Self::treap_insert_(unsafe { (*root_ptr).tree_right_ }, node);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_right_ = child;
            }
        }
        Option::Some(root)
    }

    /// 从 treap 中删除键为 `key` 的节点（若存在）。
    fn treap_remove_(
        root: Option<NonNull<ReaderSlot_>>,
        key: (PageNo, usize),
    ) -> Option<NonNull<ReaderSlot_>> {
        let root = root?;
        let root_ptr = root.as_ptr();
        // SAFETY: `root` 是树中的 reader 槽位，调用方持有核心锁。
        let root_key = unsafe { ((*root_ptr).page_, root_ptr as usize) };
        if key < root_key {
            // SAFETY: 递归删除左子树节点。
            let child = Self::treap_remove_(unsafe { (*root_ptr).tree_left_ }, key);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_left_ = child;
            }
            Option::Some(root)
        } else if root_key < key {
            // SAFETY: 递归删除右子树节点。
            let child = Self::treap_remove_(unsafe { (*root_ptr).tree_right_ }, key);
            // SAFETY: `root_ptr` 有效且没有别名。
            unsafe {
                (*root_ptr).tree_right_ = child;
            }
            Option::Some(root)
        } else {
            // SAFETY: 命中节点；先取出左右子树并清空自己的链接。
            unsafe {
                let left = (*root_ptr).tree_left_.take();
                let right = (*root_ptr).tree_right_.take();
                Self::treap_merge_(left, right)
            }
        }
    }

    /// 返回不超过 `page` 的最大 reader 游标页号。
    fn treap_predecessor_page_(
        mut root: Option<NonNull<ReaderSlot_>>,
        page: PageNo,
    ) -> Option<PageNo> {
        let mut best = Option::None;
        while let Option::Some(node) = root {
            let node_ptr = node.as_ptr();
            // SAFETY: 节点在 treap 中，调用方持有核心锁。
            let (node_page, left, right) = unsafe {
                (
                    (*node_ptr).page_,
                    (*node_ptr).tree_left_,
                    (*node_ptr).tree_right_,
                )
            };
            if node_page <= page {
                best = Option::Some(node_page);
                root = right;
            } else {
                root = left;
            }
        }
        best
    }

    /// 返回 treap 中最小的 reader 游标页号。
    fn treap_min_page_(mut root: Option<NonNull<ReaderSlot_>>) -> Option<PageNo> {
        let mut best = Option::None;
        while let Option::Some(node) = root {
            let node_ptr = node.as_ptr();
            // SAFETY: 节点在 treap 中，调用方持有核心锁。
            let (node_page, left) = unsafe { ((*node_ptr).page_, (*node_ptr).tree_left_) };
            best = Option::Some(node_page);
            root = left;
        }
        best
    }

    /// 修改 reader 槽位的游标页号，并同步有序索引。
    pub(crate) fn reader_set_page_(&mut self, slot: NonNull<ReaderSlot_>, page: PageNo) {
        // SAFETY: 槽位在 reader 存活期间有效，且所有访问都在核心锁内。
        let old_page = unsafe { (*slot.as_ptr()).page_ };
        if old_page == page {
            return;
        }
        let key = (old_page, slot.as_ptr() as usize);
        self.reader_tree_ = Self::treap_remove_(self.reader_tree_, key);
        // SAFETY: 槽位仍由本核心拥有，更新键并重新插入 treap。
        unsafe {
            let slot_ptr = slot.as_ptr();
            (*slot_ptr).page_ = page;
            (*slot_ptr).tree_left_ = Option::None;
            (*slot_ptr).tree_right_ = Option::None;
        }
        self.reader_tree_ = Self::treap_insert_(self.reader_tree_, slot);
    }

    /// 计算页 `page` 的 next-use 距离（以页为单位）。
    ///
    /// 返回 `None` 表示没有 reader 位于该页或更旧位置，即没有 reader 会再需要
    /// 该页（视为无穷远）。
    pub(crate) fn next_use_distance_(&self, page: PageNo) -> Option<PageNo> {
        let reader_page = Self::treap_predecessor_page_(self.reader_tree_, page)?;
        Option::Some(page.saturating_sub(reader_page))
    }

    /// 把 reader 槽位加入全部存活 reader 链表与游标索引。
    pub(crate) fn reader_add_(&mut self, slot: NonNull<ReaderSlot_>) {
        // SAFETY: `slot` 由 `Pebb` 的元数据 allocator 分配，并在对应 reader
        // 析构前保持有效；所有链表修改都在核心锁内。
        unsafe {
            let s = slot.as_ptr();
            (*s).all_prev_ = Option::None;
            (*s).all_next_ = self.readers_head_;
            if let Option::Some(head) = self.readers_head_ {
                (*head.as_ptr()).all_prev_ = Option::Some(slot);
            }
            self.readers_head_ = Option::Some(slot);
            (*s).tree_left_ = Option::None;
            (*s).tree_right_ = Option::None;
        }
        self.reader_tree_ = Self::treap_insert_(self.reader_tree_, slot);
    }

    /// 把 reader 槽位从全部存活 reader 链表与游标索引中移除。
    pub(crate) fn reader_remove_(&mut self, slot: NonNull<ReaderSlot_>) {
        let key = Self::reader_key_(slot);
        self.reader_tree_ = Self::treap_remove_(self.reader_tree_, key);
        // SAFETY: `slot` 必须仍在本链表中；核心锁串行化所有链表修改。
        unsafe {
            let s = slot.as_ptr();
            let prev = (*s).all_prev_.take();
            let next = (*s).all_next_.take();
            match prev {
                Option::Some(prev) => (*prev.as_ptr()).all_next_ = next,
                Option::None => self.readers_head_ = next,
            }
            if let Option::Some(next) = next {
                (*next.as_ptr()).all_prev_ = prev;
            }
        }
    }

    /// 把一个已登记的 reader 槽位挂到页的 reader 反向索引链表头。
    ///
    /// 成功时同时增加页头 reader 计数；调用方负责随后更新保留水位。
    pub(crate) fn reader_attach_page_(
        &mut self,
        slot: NonNull<ReaderSlot_>,
        handle: PageHandle<T>,
    ) -> Result<(), AttachError> {
        handle.try_attach_reader_()?;
        self.reader_set_page_(slot, handle.page_);
        // SAFETY: `slot` 是本核心拥有的 reader 槽位；页头由成功登记后的 reader
        // 计数钉住；链表修改都在核心锁内。
        unsafe {
            let s = slot.as_ptr();
            (*s).page_header_ = Option::Some(handle.header_);
            let header = handle.header_.as_ref();
            let old = header.readers_head_.load(Ordering::Relaxed);
            (*s).page_prev_ = Option::None;
            (*s).page_next_ = NonNull::new(old);
            if let Option::Some(next) = (*s).page_next_ {
                (*next.as_ptr()).page_prev_ = Option::Some(slot);
            }
            header.readers_head_.store(s, Ordering::Relaxed);
        }
        Ok(())
    }

    /// 把 reader 槽位从当前页解除登记；保留槽位中的 `page_`/`offset_`。
    ///
    /// 返回被解除的页句柄及解除后的页状态字，供调用方在核心锁外决定回收。
    pub(crate) fn reader_detach_page_(
        &mut self,
        slot: NonNull<ReaderSlot_>,
    ) -> Option<(PageHandle<T>, u32)> {
        // SAFETY: 槽位在 reader 存活期间有效；页头由槽位的 reader 登记钉住。
        unsafe {
            let s = slot.as_ptr();
            let header = (*s).page_header_.take()?;
            let prev = (*s).page_prev_.take();
            let next = (*s).page_next_.take();
            match prev {
                Option::Some(prev) => (*prev.as_ptr()).page_next_ = next,
                Option::None => {
                    header.as_ref().readers_head_.store(
                        next.map_or(core::ptr::null_mut(), |next| next.as_ptr()),
                        Ordering::Relaxed,
                    );
                }
            }
            if let Option::Some(next) = next {
                (*next.as_ptr()).page_prev_ = prev;
            }
            let page = (*s).page_;
            let handle = self.page_handle_from_header_(header, page);
            let new_gate = handle.detach_reader_();
            Option::Some((handle, new_gate))
        }
    }

    /// 在页已进入 `EVICTED` 后摘除所有没有活跃读段的 reader 登记。
    ///
    /// 持有活跃读段的 reader 会继续保留页引用，直到对应读段 Drop；返回摘除
    /// 后的页状态字。
    pub(crate) fn reader_force_detach_idle_(&mut self, header: NonNull<PageHeader>) -> u32 {
        // SAFETY: `header` 指向仍存活的页；反向索引只包含本核心的 reader 槽位；
        // 遍历时先保存后继，摘除当前槽位不会使后继失效。
        unsafe {
            let mut cur = header.as_ref().readers_head_.load(Ordering::Relaxed);
            while let Option::Some(slot) = NonNull::new(cur) {
                let next = (*slot.as_ptr()).page_next_;
                if (*slot.as_ptr()).active_segments_ == 0 {
                    let _ = self.reader_detach_page_(slot);
                }
                cur = next.map_or(core::ptr::null_mut(), |next| next.as_ptr());
            }
            header.as_ref().gate_.load(Ordering::Acquire)
        }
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
                if self
                    .bypass_page_
                    .is_some_and(|bypass| bypass.page_ == handle.page_)
                {
                    self.bypass_page_ = Option::None;
                }
                self.recompute_retain_floor_();
                Ok(Option::Some(handle))
            }
            Result::Err(_) => {
                self.tail_ = Option::Some(handle);
                Err(())
            }
        }
    }

    /// 按 reader 游标分布选择 next-use 距离最远的完整 `SEALED` 页作为候选
    /// victim。
    ///
    /// 没有 reader 会再需要的页（距离为无穷）优先；距离相同时选择较旧页，
    /// 使结果确定。只考虑写满的页：`written_` 必须等于单页容量。
    pub(crate) fn eviction_victim_(&self, capacity: usize) -> Option<PageHandle<T>> {
        let mut best: Option<(PageHandle<T>, Option<PageNo>)> = Option::None;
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
            if page != FREE_PAGE_ && (gate & STATE_MASK) == STATE_SEALED && written == capacity {
                let distance = self.next_use_distance_(page);
                let replace = match best {
                    Option::None => true,
                    Option::Some((best_handle, best_distance)) => match (distance, best_distance) {
                        (Option::None, Option::None) => page < best_handle.page_,
                        (Option::None, Option::Some(_)) => true,
                        (Option::Some(_), Option::None) => false,
                        (Option::Some(distance), Option::Some(best)) => {
                            distance > best || (distance == best && page < best_handle.page_)
                        }
                    },
                };
                if replace {
                    best = Option::Some((self.page_handle_from_header_(header, page), distance));
                }
            }
            cur = next;
        }
        best.map(|(handle, _)| handle)
    }

    /// 判断新页是否应绕过 hot cache：新页 next-use 比候选 victim 更远时绕过。
    ///
    /// 任一方距离不存在（无穷）时保守地回退到淘汰 victim；这样没有 reader 或
    /// 边界信息不足时不会改变既有行为，也避免策略抖动。
    pub(crate) fn should_bypass_new_page_(&self, victim: PageHandle<T>) -> bool {
        let new_distance = self.next_use_distance_(self.next_page_);
        let victim_distance = self.next_use_distance_(victim.page_);
        match (new_distance, victim_distance) {
            (Option::Some(new), Option::Some(victim)) => new > victim,
            _ => false,
        }
    }

    /// 把指定的完整 `SEALED` 页切到 `EVICTING` 并设为当前淘汰页。
    pub(crate) fn begin_eviction_(
        &mut self,
        handle: PageHandle<T>,
        capacity: usize,
    ) -> Option<PageHandle<T>> {
        debug_assert!(
            handle.written_() == capacity,
            "only full sealed pages may be evicted"
        );
        match handle.try_transition_(STATE_SEALED, STATE_EVICTING) {
            Result::Ok(_) => {
                self.note_eviction_();
                self.hot_count_ = self.hot_count_.saturating_sub(1);
                if self
                    .bypass_page_
                    .is_some_and(|bypass| bypass.page_ == handle.page_)
                {
                    self.bypass_page_ = Option::None;
                }
                self.evicting_ = Option::Some(handle);
                self.recompute_retain_floor_();
                Option::Some(handle)
            }
            Result::Err(_) => Option::None,
        }
    }

    /// 最近 reader 进度：取所有存活 reader 槽位页号的最小值。
    ///
    /// reader 被强制摘除页引用后槽位仍保留原页号，因此慢读者跨过淘汰页时
    /// 仍能压住保留水位；没有 reader 时退化为最旧的 hot page，再退化为
    /// `next_page_`。
    pub(crate) fn recompute_retain_floor_(&mut self) {
        let min_reader = Self::treap_min_page_(self.reader_tree_);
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
            if page != FREE_PAGE_ && is_hot_state_(gate) && min_hot.is_none_or(|old| page < old) {
                min_hot = Option::Some(page);
            }
            cur = next;
        }
        self.retain_floor_ = min_reader.or(min_hot).unwrap_or(self.next_page_);
    }

    pub(crate) fn persisted_through_(&self) -> PageNo {
        self.persisted_through_
    }

    pub(crate) fn note_bypass_(&mut self) {
        #[cfg(test)]
        {
            self.bypass_count_ = self.bypass_count_.saturating_add(1);
        }
    }

    pub(crate) fn note_eviction_(&mut self) {
        #[cfg(test)]
        {
            self.eviction_count_ = self.eviction_count_.saturating_add(1);
        }
    }

    /// 记录页 `page` 已成功写入 hibernator，推进连续持久化上界。
    pub(crate) fn mark_persisted_(&mut self, page: PageNo) {
        debug_assert_eq!(
            page, self.persisted_through_,
            "hibernator requires pages to be persisted in order"
        );
        self.persisted_through_ = page.saturating_add(1);
    }

    /// 取出待按序预写的 hot 页句柄；页必须仍是完整的 `SEALED` 页。
    pub(crate) fn persist_handle_(&self, page: PageNo, capacity: usize) -> Option<PageHandle<T>> {
        let handle = self.find_page_handle_(page)?;
        if handle.state_() == STATE_SEALED && handle.written_() == capacity {
            Option::Some(handle)
        } else {
            Option::None
        }
    }
}

/// PEBB 核心类型。
///
/// 本类型本身不区分读写端；通过 [`split`](Self::split) 取得写端与首个读端。
/// 更多 reader 由首个 reader 的 [`try_clone`](PebbReader::try_clone) 创建。
///
/// 构造时 hibernator 总入口 `H` 会被拆成唯一写端和共享读端：写端保存在
/// `Pebb` 内，只能通过 `PebbWriter` 访问；读端由所有 `PebbReader` 共享。
/// 外部分配器 `A` 同时作为页帧 allocator 和元数据 `BumpListAlloc` 的 backing。
///
/// # Examples
///
/// ```
/// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
/// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
/// let pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
/// let _ = pebb;
/// ```
pub struct Pebb<T = u8, H = Blackhole, A = Global>
where
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    hib_writer_: UnsafeCell<H::Writer>,
    hib_reader_: H::Reader,
    /// 单页元素数；与 `CoreState::max_pages_`（页帧数量上限）不同。
    items_per_page_: usize,
    core_: SpinningMutexOwned<CoreState<T>>,
    /// 外部分配器的共享句柄；页帧仍直接通过它对整页申请/归还。
    alloc_: SharedAlloc_<A>,
    /// 以同一个外部分配器为 backing 的元数据 allocator，只分配页帧以外的
    /// 控制结构（当前为 reader 槽位）。
    meta_alloc_: MetaAlloc_<A>,
    /// 已校验的整页分配布局；供 `A::allocate`/`deallocate` 使用。
    page_layout_: CoreLayout,

    /// 读端按等待原因拆分的零分配等待集合。
    ///
    /// 节点仍内嵌在 `ParkFuture` 中；安全前提和待定的 Arena 方案见 issue #3。
    read_tail_waits_: WaitQueue,
    read_evict_waits_: WaitQueue,
    read_future_waits_: WaitQueue,
    read_epoch_: AtomicU64,
    /// 写端只有一个 writer，等待集合至多一个节点，但复用同一个 `WaitQueue`。
    write_waits_: WaitQueue,
    write_epoch_: AtomicU64,
    producer_closed_: AtomicBool,
    live_readers_: AtomicUsize,

    /// 上一次发布给 hibernator 的 retain floor，以及发布串行化锁。
    ///
    /// `recompute_retain_floor_` 会扫描页帧链表（O(max_pages)）；这里只保存
    /// 上次发布值，避免重复调用外部 hibernator。不能用裸 `AtomicU64` 取代：
    /// 多个 reader 线程可能并发发布，需要保证外部 `set_retain_floor` 回调按
    /// 顺序执行；也不能放进 `CoreState` 后在核心锁内调用外部 hibernator。
    retain_pub_: SpinningMutexOwned<Option<PageNo>>,
}

impl<T, H> Pebb<T, H, Global>
where
    T: PebbItem,
    H: TrHibernator,
{
    /// 用全局分配器构造 PEBB。
    ///
    /// 页大小必须是 1KiB..=4GiB 之间的 2 的幂，否则返回
    /// [`PebbConfigError::InvalidPageSize`]。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8).unwrap();
    /// let pebb = Pebb::<u8>::new(cfg, Blackhole::new()).unwrap();
    /// let _ = pebb;
    /// ```
    pub fn new(config: PebbConfig, hibernator: H) -> Result<Self, PebbConfigError> {
        Self::new_in(config, hibernator, Global)
    }
}

impl<T, H, A> Pebb<T, H, A>
where
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    /// 用指定分配器构造 PEBB。
    ///
    /// 页大小必须是 1KiB..=4GiB 之间的 2 的幂，否则返回
    /// [`PebbConfigError::InvalidPageSize`]。页帧仍只向 `A` 申请整页内存；页帧
    /// 以外的控制结构通过以 `A` 为 backing 的 `BumpListAlloc` 分配。`A` 需要
    /// `Send` 以便作为元数据分配器的 backing；不要求 `A: Clone` 或 `A: Default`。
    ///
    /// # Examples
    ///
    /// ```
    /// extern crate alloc;
    /// use alloc::alloc::Global;
    /// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8).unwrap();
    /// let pebb = Pebb::<u8, Blackhole, Global>::new_in(
    ///     cfg, Blackhole::new(), Global,
    /// ).unwrap();
    /// let _ = pebb;
    /// ```
    pub fn new_in(config: PebbConfig, hibernator: H, alloc: A) -> Result<Self, PebbConfigError> {
        let page_size = config.page_size_().bytes();
        validate_page_size_(config.page_size_())?;
        let capacity = page_capacity_::<T>(page_size)?;
        let upstream_layout =
            PageLayout::from_capacity_::<T>(capacity).ok_or(PebbConfigError::CapacityOverflow)?;
        let page_layout = CoreLayout::from_size_align(page_size, page_align_::<T>())
            .map_err(|_| PebbConfigError::InvalidPageSize { bytes: page_size })?;
        let alloc = SharedAlloc_::new_(alloc).map_err(|_| {
            PebbConfigError::MetadataAllocatorInitFailed {
                page_size: META_PAGE_SIZE_.bytes(),
            }
        })?;
        let meta_alloc =
            BumpListAlloc::with_policy::<BigPage<MostFullFirst>>(alloc.clone(), META_PAGE_SIZE_)
                .map_err(|_| PebbConfigError::MetadataAllocatorInitFailed {
                    page_size: META_PAGE_SIZE_.bytes(),
                })?;
        let (hib_writer, hib_reader) = hibernator.split(upstream_layout);
        let core = CoreState::new_(config);
        let pebb: Self = Pebb {
            hib_writer_: UnsafeCell::new(hib_writer),
            hib_reader_: hib_reader,
            items_per_page_: capacity,
            core_: SpinningMutexOwned::new_owned(core),
            alloc_: alloc,
            meta_alloc_: meta_alloc,
            page_layout_: page_layout,
            read_tail_waits_: WaitQueue::new(),
            read_evict_waits_: WaitQueue::new(),
            read_future_waits_: WaitQueue::new(),
            read_epoch_: AtomicU64::new(0),
            write_waits_: WaitQueue::new(),
            write_epoch_: AtomicU64::new(0),
            producer_closed_: AtomicBool::new(false),
            live_readers_: AtomicUsize::new(0),
            retain_pub_: SpinningMutexOwned::new_owned(Option::Some(0)),
        };
        pebb.hib_reader_.set_retain_floor(0);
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
    /// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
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
    /// use pebb_mq::{Blackhole, PageSize, Pebb, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8).unwrap();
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

    pub(crate) fn with_core_<R>(&self, f: impl FnOnce(&mut CoreState<T>) -> R) -> R {
        let mut session = self.core_.lock_session();
        let mut guard = match session.lock().wait() {
            Result::Ok(g) => g,
            Result::Err(_) => {
                unreachable!("spinning mutex without cancellation cannot fail")
            }
        };
        f(&mut guard)
    }

    /// 在核心锁外分配一个新的整页帧。
    ///
    /// 返回的页头尚未初始化、也尚未加入页帧链表；调用方必须随后在核心锁内
    /// 调用 [`CoreState::install_new_frame_`] 安装它，或者撤销此前的帧名额
    /// 预留。
    pub(crate) fn alloc_page_(&self) -> Result<NonNull<PageHeader>, ()> {
        let allocation = self.alloc_.allocate(self.page_layout_).map_err(|_| ())?;
        let base = NonNull::new(allocation.as_ptr() as *mut u8).ok_or(())?;
        Ok(base.cast::<PageHeader>())
    }

    /// 从元数据分配器申请一个 reader 槽位；返回未初始化的内存。
    pub(crate) fn alloc_reader_slot_(&self) -> Result<NonNull<ReaderSlot_>, ()> {
        let layout = CoreLayout::new::<ReaderSlot_>();
        let allocation = self.meta_alloc_.allocate(layout).map_err(|_| ())?;
        Ok(allocation.cast::<ReaderSlot_>())
    }

    /// 初始化刚申请到的 reader 槽位。
    pub(crate) fn init_reader_slot_(&self, slot: NonNull<ReaderSlot_>) {
        // SAFETY: `slot` 是 `alloc_reader_slot_` 返回的未初始化内存，布局匹配。
        unsafe {
            let slot_ptr = slot.as_ptr();
            slot_ptr.write(ReaderSlot_::new_());
            (*slot_ptr).tree_priority_ = reader_priority_(slot_ptr as usize);
        }
    }

    /// 归还一个已经从核心 reader 链表中移除的 reader 槽位。
    pub(crate) unsafe fn dealloc_reader_slot_(&self, slot: NonNull<ReaderSlot_>) {
        // SAFETY: 调用方保证槽位已从所有链表中移除，且按本函数匹配的布局申请。
        unsafe {
            self.meta_alloc_
                .deallocate(slot.cast::<u8>(), CoreLayout::new::<ReaderSlot_>());
        }
    }

    pub(crate) fn hib_reader_(&self) -> &H::Reader {
        &self.hib_reader_
    }

    /// 返回唯一的 hibernator 写端指针。
    ///
    /// 调用方只能在保证单写者的前提下解引用；`PebbWriter` 是唯一有权解引用
    /// 它的公开句柄，并且所有写操作都要求 `&mut PebbWriter`。
    pub(crate) fn hib_writer_ptr_(&self) -> *mut H::Writer {
        self.hib_writer_.get()
    }

    pub(crate) fn read_epoch_(&self) -> u64 {
        self.read_epoch_.load(Ordering::Acquire)
    }

    pub(crate) fn read_epoch_ref_(&self) -> &AtomicU64 {
        &self.read_epoch_
    }

    pub(crate) fn write_epoch_(&self) -> u64 {
        self.write_epoch_.load(Ordering::Acquire)
    }

    pub(crate) fn write_epoch_ref_(&self) -> &AtomicU64 {
        &self.write_epoch_
    }

    #[cfg(test)]
    pub(crate) fn retain_floor_(&self) -> PageNo {
        self.with_core_(|s| s.retain_floor_)
    }

    pub(crate) fn persisted_through_(&self) -> PageNo {
        self.with_core_(|s| s.persisted_through_())
    }

    #[cfg(test)]
    pub(crate) fn bypass_page_no_(&self) -> Option<PageNo> {
        self.with_core_(|s| s.bypass_page_.map(|handle| handle.page_))
    }

    #[cfg(test)]
    pub(crate) fn bypass_count_(&self) -> u64 {
        self.with_core_(|s| s.bypass_count_)
    }

    #[cfg(test)]
    pub(crate) fn eviction_count_(&self) -> u64 {
        self.with_core_(|s| s.eviction_count_)
    }

    pub(crate) fn read_tail_waits_(&self) -> &WaitQueue {
        &self.read_tail_waits_
    }

    pub(crate) fn read_evict_waits_(&self) -> &WaitQueue {
        &self.read_evict_waits_
    }

    pub(crate) fn read_future_waits_(&self) -> &WaitQueue {
        &self.read_future_waits_
    }

    pub(crate) fn write_waits_(&self) -> &WaitQueue {
        &self.write_waits_
    }

    pub(crate) fn items_per_page_(&self) -> usize {
        self.items_per_page_
    }

    pub(crate) fn add_reader_(&self) {
        self.live_readers_.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn remove_reader_(&self) {
        let prev = self.live_readers_.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev != 0, "reader count underflow");
    }

    pub(crate) fn readers_closed_(&self) -> bool {
        self.live_readers_.load(Ordering::Acquire) == 0
    }

    /// 返回指定 reader 游标到当前已生产末尾的剩余元素数与生产端关闭状态。
    ///
    /// 这是逻辑上的可读总量：已进入 hibernator 的页也计入，实际读取时仍可能
    /// 由 hibernator 报告 `Lost`。中间页一定是满页，只有最后一页可能部分写入。
    /// `closed` 在同一个核心锁快照内读取，避免与生产者 close 交错时误报 EOF。
    pub(crate) fn consumer_state_snapshot_(&self, page: PageNo, offset: usize) -> (usize, bool) {
        let cap = self.items_per_page_;
        self.with_core_(|s| {
            let closed = self.producer_closed_.load(Ordering::Acquire);
            let next = s.next_page_;
            if page >= next {
                return (0, closed);
            }
            let last = next - 1;
            let last_written = s
                .find_page_handle_(last)
                .map(|h| h.written_().min(cap))
                .unwrap_or(cap);
            let available = if page == last {
                last_written.saturating_sub(offset)
            } else {
                let current = cap.saturating_sub(offset);
                let middle_pages = usize::try_from(last - page - 1).unwrap_or(usize::MAX);
                current
                    .saturating_add(middle_pages.saturating_mul(cap))
                    .saturating_add(last_written)
            };
            (available, closed)
        })
    }

    /// 当前无需等待即可继续写入的容量提示（按元素计）。
    ///
    /// 只统计当前尾页剩余槽位，以及在不触发淘汰水位前可立即分配的整页容量；
    /// 具体写入仍可能因淘汰、reader 钉住页帧或 hibernator 错误而等待/失败。
    pub(crate) fn producer_free_items_(&self) -> usize {
        let cap = self.items_per_page_;
        self.with_core_(|s| {
            if self.producer_closed_.load(Ordering::Acquire) || s.evicting_.is_some() {
                return 0;
            }
            let tail_remaining = if let Option::Some(tail) = s.tail_ {
                if tail.state_() == STATE_WRITING {
                    cap.saturating_sub(tail.written_())
                } else {
                    0
                }
            } else {
                0
            };
            let new_pages = s
                .high_water_
                .saturating_sub(s.hot_len_())
                .min(s.available_frame_slots_());
            tail_remaining.saturating_add(new_pages.saturating_mul(cap))
        })
    }

    pub(crate) fn is_producer_closed_(&self) -> bool {
        self.producer_closed_.load(Ordering::Acquire)
    }

    pub(crate) fn notify_read_tail_(&self) {
        self.read_epoch_.fetch_add(1, Ordering::Release);
        self.read_tail_waits_.wake_all_();
    }

    /// 提交追加到当前尾页的数据；只唤醒等待阈值已经满足的尾页 waiter。
    pub(crate) fn notify_read_tail_commit_(&self, written: usize) {
        let threshold = written as u64;
        self.read_epoch_.fetch_add(1, Ordering::Release);
        self.read_tail_waits_.wake_where_(|key| key <= threshold);
    }

    pub(crate) fn notify_read_evict_(&self, page: PageNo) {
        self.read_epoch_.fetch_add(1, Ordering::Release);
        self.read_evict_waits_.wake_where_(|key| key == page);
    }

    pub(crate) fn notify_read_future_(&self, next_page: PageNo) {
        self.read_epoch_.fetch_add(1, Ordering::Release);
        self.read_future_waits_.wake_where_(|key| key < next_page);
    }

    pub(crate) fn notify_read_all_(&self) {
        self.read_epoch_.fetch_add(1, Ordering::Release);
        self.read_tail_waits_.wake_all_();
        self.read_evict_waits_.wake_all_();
        self.read_future_waits_.wake_all_();
    }

    pub(crate) fn notify_writer_(&self) {
        self.write_epoch_.fetch_add(1, Ordering::Release);
        self.write_waits_.wake_all_();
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
            self.hib_reader_.set_retain_floor(floor);
            *guard = Option::Some(floor);
        }
    }

    /// 完成当前正在进行的淘汰：状态 `EVICTING -> EVICTED`；强制摘除没有活跃
    /// 读段的 reader 引用，若页不再被任何 reader 引用则立即回收页帧。
    pub(crate) fn finish_eviction_(&self, handle: PageHandle<T>) {
        let mut recycle = false;
        self.with_core_(|s| {
            if s.evicting_.is_some_and(|h| h.page_ == handle.page_) {
                s.evicting_ = Option::None;
            }
            match handle.try_transition_(STATE_EVICTING, STATE_EVICTED) {
                Result::Ok(_) => {
                    let new_gate = s.reader_force_detach_idle_(handle.header_);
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
        self.notify_read_evict_(handle.page_);
        if recycle {
            self.recycle_frame_(handle);
        } else {
            self.publish_retain_();
            self.notify_writer_();
        }
    }

    /// 把已确认无人访问的页帧标记为可复用，并 drop 其中的 `T`。
    ///
    /// 页帧保留在全部页帧链表中，供后续分配复用或 `Pebb` 销毁时统一归还。
    pub(crate) fn recycle_frame_(&self, handle: PageHandle<T>) {
        // SAFETY: 调用方只在页已 EVICTED、reader 数为 0，或整个 Pebb 正在
        // 销毁时调用。
        unsafe {
            handle.drop_items_();
        }
        self.with_core_(|s| {
            debug_assert_eq!(
                handle.gate_() & READER_MASK,
                0,
                "recycle_frame_ called while readers are still registered"
            );
            debug_assert!(
                handle
                    .header_()
                    .readers_head_
                    .load(Ordering::Relaxed)
                    .is_null(),
                "recycle_frame_ called with non-empty reader reverse index"
            );
            handle.header_().page_.store(FREE_PAGE_, Ordering::Release);
            s.recompute_retain_floor_();
        });
        self.publish_retain_();
        self.notify_writer_();
    }

    /// 同步封生产端：封尾页、置 closed 并通知所有等待者。
    pub(crate) fn close_producer_sync_(&self) {
        self.with_core_(|s| {
            let _ = s.seal_tail_();
            s.recompute_retain_floor_();
            self.producer_closed_.store(true, Ordering::Release);
        });
        self.publish_retain_();
        self.notify_read_all_();
        self.notify_writer_();
    }
}

impl<T, H, A> Drop for Pebb<T, H, A>
where
    T: PebbItem,
    H: TrHibernator,
    A: Allocator + Send,
{
    fn drop(&mut self) {
        let data_offset = page_data_offset_::<T>();
        let mut cur = self.with_core_(|s| s.take_frames_());
        while let Option::Some(header) = cur {
            // SAFETY: `header` 指向本 PEBB 分配、在销毁前仍然存活的页帧。
            let (next, written, base) = unsafe {
                let h = header.as_ref();
                let next = h.all_next_.load(Ordering::Relaxed);
                let written = h.written_.load(Ordering::Acquire) as usize;
                (NonNull::new(next), written, header.as_ptr().cast::<u8>())
            };
            if written != 0 {
                let data = unsafe { base.add(data_offset).cast::<T>() };
                // SAFETY: `written` 是页头发布的已初始化单元数；PEBB 销毁
                // 期间没有读者/写者访问，每个初始化的 T 只 drop 一次。
                unsafe {
                    core::ptr::drop_in_place(core::ptr::slice_from_raw_parts_mut(data, written));
                }
            }
            // SAFETY: 帧由 `self.alloc_` 以 `page_layout_` 分配，且只在此处
            // 归还一次。
            unsafe {
                self.alloc_
                    .deallocate(NonNull::new_unchecked(base), self.page_layout_);
            }
            cur = next;
        }
    }
}

// 只有显式实现 Send/Sync，避免裸页帧指针被误认为自动线程安全。
unsafe impl<T, H, A> Send for Pebb<T, H, A>
where
    T: PebbItem + Send + Sync,
    H: TrHibernator,
    H::Writer: Send,
    H::Reader: Send,
    A: Allocator + Send + Sync,
{
}

unsafe impl<T, H, A> Sync for Pebb<T, H, A>
where
    T: PebbItem + Send + Sync,
    H: TrHibernator,
    H::Writer: Send,
    H::Reader: Send + Sync,
    A: Allocator + Send + Sync,
{
}
