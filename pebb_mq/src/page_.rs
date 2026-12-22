//! 页布局、页头状态字与 page 间侵入式链表节点。
//!
//! 每页是一块按固定大小分配的连续内存：页首放 [`PageHeader`]，其后是按
//! `align_of::<T>()` 对齐的数据区。页头包含：
//!
//! * `gate_`：低 30 位是活跃 reader 计数，高 2 位是页生命周期状态；
//! * `written_`：已写入的单元数；
//! * `page_`：逻辑页号；空闲页帧使用 [`FREE_PAGE_`] 作为哨兵；
//! * `all_next_`：所有已分配页帧的侵入式单链表链接（只在核心短锁内访问）。
//!
//! 页生命周期状态（`gate_` 高 2 位）：
//!
//! ```text
//! WRITING --(写满/close)--> SEALED --(开始淘汰)--> EVICTING --(复制完成)--> EVICTED
//! ```
//!
//! 其中只有 `WRITING` / `SEALED` 算 hot page；`EVICTING` 页对已经登记在页上
//! 的 reader 仍可读，但不再接受新的 reader 登记，也不再算作“最旧 hot page”。

use core::{
    ptr::NonNull,
    sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering},
};

use super::reader_slot_::ReaderSlot_;

/// 逻辑页号：自 PEBB 创建起按 0、1、2…… 单调递增。
///
/// # Examples
///
/// ```
/// use pebb_mq::PageNo;
/// let page: PageNo = 7;
/// assert_eq!(page, 7);
/// ```
pub type PageNo = u64;

/// 空闲页帧在 `PageHeader::page_` 中的哨兵。
///
/// 实际页号从 0 开始递增，不可能达到 `u64::MAX`。
pub(crate) const FREE_PAGE_: PageNo = PageNo::MAX;

/// reader 计数占用的低位数。
pub(crate) const READER_BITS: u32 = 30;
/// reader 计数掩码。
pub(crate) const READER_MASK: u32 = (1u32 << READER_BITS) - 1;
/// 页状态掩码。
pub(crate) const STATE_MASK: u32 = !READER_MASK;
/// 页正在写入（当前尾页）。
pub(crate) const STATE_WRITING: u32 = 0;
/// 页已写满或生产端已 close，仍可读。
pub(crate) const STATE_SEALED: u32 = 1u32 << READER_BITS;
/// 页正在写入 hibernator，仍可读但不再接受新 reader。
pub(crate) const STATE_EVICTING: u32 = 2u32 << READER_BITS;
/// 页已完全交给 hibernator，只能通过冷页路径读取。
pub(crate) const STATE_EVICTED: u32 = 3u32 << READER_BITS;

/// 页头：位于每页首地址。
#[repr(C)]
pub(crate) struct PageHeader {
    pub(crate) gate_: AtomicU32,
    pub(crate) written_: AtomicU32,
    pub(crate) page_: AtomicU64,
    pub(crate) all_next_: AtomicPtr<PageHeader>,
    /// 页 reader 反向索引链表的表头（只在核心锁内修改）。
    pub(crate) readers_head_: AtomicPtr<ReaderSlot_>,
}

/// 当前状态字是否属于 hot page（`WRITING` / `SEALED`）。
pub(crate) fn is_hot_state_(gate: u32) -> bool {
    matches!(gate & STATE_MASK, STATE_WRITING | STATE_SEALED)
}

/// 初始化刚分配的新页帧页头。
///
/// `next` 是当前全部页帧链表的表头；新页插入到表头位置。
pub(crate) fn init_new_page_header_(
    header: NonNull<PageHeader>,
    page: PageNo,
    next: Option<NonNull<PageHeader>>,
) {
    // SAFETY: 调用方保证 `header` 指向刚分配、对齐且足够容纳页头的页内存，
    // 且当前没有读者/写者访问该页。
    unsafe {
        core::ptr::write(
            header.as_ptr(),
            PageHeader {
                gate_: AtomicU32::new(STATE_WRITING),
                written_: AtomicU32::new(0),
                page_: AtomicU64::new(page),
                all_next_: AtomicPtr::new(next.map_or(core::ptr::null_mut(), |n| n.as_ptr())),
                readers_head_: AtomicPtr::new(core::ptr::null_mut()),
            },
        );
    }
}

/// 复用空闲页帧：重置页状态 / written / page，但保留 `all_next_` 链表链接。
///
/// 复用时该帧仍在“全部页帧”链表中，不能把链接覆盖掉。
pub(crate) fn reset_page_header_(header: NonNull<PageHeader>, page: PageNo) {
    // SAFETY: 调用方在核心短锁内拥有该空闲帧；没有 reader/写者访问它。
    unsafe {
        let h = header.as_ref();
        h.gate_.store(STATE_WRITING, Ordering::Relaxed);
        h.written_.store(0, Ordering::Relaxed);
        h.page_.store(page, Ordering::Relaxed);
        debug_assert!(
            h.readers_head_.load(Ordering::Relaxed).is_null(),
            "reusing a page frame with registered readers"
        );
        h.readers_head_
            .store(core::ptr::null_mut(), Ordering::Relaxed);
    }
}

/// 一个可跨线程传递的页句柄：页号 + 页头/数据区指针。
///
/// 帧本身只由 `Pebb` 内部持有；句柄只用于已登记/已拥有的页，其生命周期由
/// reader 计数或 producer 的独占所有权保护。
pub(crate) struct PageHandle<T> {
    pub(crate) page_: PageNo,
    pub(crate) header_: NonNull<PageHeader>,
    pub(crate) data_: NonNull<T>,
}

impl<T> Clone for PageHandle<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> Copy for PageHandle<T> {}

// 页句柄只在页被 reader 计数或 producer 所有权钉住时存在；把句柄本身跨线程
// 传递不会转移页内数据。读写页数据还要求 T 可跨线程共享/转移。
unsafe impl<T: Send + Sync> Send for PageHandle<T> {}
unsafe impl<T: Send + Sync> Sync for PageHandle<T> {}

impl<T> PageHandle<T> {
    pub(crate) fn header_(&self) -> &PageHeader {
        // SAFETY: 页句柄只有在对应页帧仍被页的 reader 计数或 producer 所有权
        // 钉住时才存在，页头不会在句柄有效期间被回收。
        unsafe { self.header_.as_ref() }
    }

    pub(crate) fn gate_(&self) -> u32 {
        self.header_().gate_.load(Ordering::Acquire)
    }

    pub(crate) fn state_(&self) -> u32 {
        self.gate_() & STATE_MASK
    }

    pub(crate) fn written_(&self) -> usize {
        self.header_().written_.load(Ordering::Acquire) as usize
    }

    /// 原子登记一个 reader；只允许 hot page，且 reader 数不能溢出。
    pub(crate) fn try_attach_reader_(&self) -> Result<(), AttachError> {
        let gate = &self.header_().gate_;
        let mut cur = gate.load(Ordering::Acquire);
        loop {
            let state = cur & STATE_MASK;
            if !matches!(state, STATE_WRITING | STATE_SEALED) {
                return Result::Err(AttachError::NotHot);
            }
            let readers = cur & READER_MASK;
            if readers == READER_MASK {
                return Result::Err(AttachError::Full);
            }
            match gate.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Result::Ok(_) => return Result::Ok(()),
                Result::Err(next) => cur = next,
            }
        }
    }

    /// 原子注销一个 reader。返回注销后的完整状态字。
    ///
    /// 调用方不得在仍持有页内借用时调用；`Pebb` 内部保证只在段已 drop 后调用。
    pub(crate) fn detach_reader_(&self) -> u32 {
        let gate = &self.header_().gate_;
        let mut cur = gate.load(Ordering::Acquire);
        loop {
            let readers = cur & READER_MASK;
            if readers == 0 {
                // 内部协议错误不应导致计数回绕；保留原状交给调试断言。
                debug_assert!(false, "detach_reader_ called with zero readers");
                return cur;
            }
            let next = cur - 1;
            match gate.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Result::Ok(_) => return next,
                Result::Err(next_cur) => cur = next_cur,
            }
        }
    }

    /// 把页状态从 `from` 迁移到 `to`，保留 reader 计数。
    pub(crate) fn try_transition_(&self, from: u32, to: u32) -> Result<u32, u32> {
        debug_assert!(matches!(
            (from, to),
            (STATE_WRITING, STATE_SEALED)
                | (STATE_SEALED, STATE_EVICTING)
                | (STATE_EVICTING, STATE_EVICTED)
        ));
        let gate = &self.header_().gate_;
        let mut cur = gate.load(Ordering::Acquire);
        loop {
            if (cur & STATE_MASK) != from {
                return Result::Err(cur);
            }
            let next = (cur & READER_MASK) | to;
            match gate.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Result::Ok(_) => return Result::Ok(next),
                Result::Err(next_cur) => cur = next_cur,
            }
        }
    }

    /// 把页内已初始化的 `T` 全部 drop，并把 `written_` 归零。
    ///
    /// # Safety
    ///
    /// 调用方必须已经确认没有任何线程会再访问该页数据区（页已 `EVICTED` 且
    /// reader 数为 0，或整个 `Pebb` 正在销毁），且 `written_` 精确等于已初始化
    /// 的单元数。
    pub(crate) unsafe fn drop_items_(&self) {
        let count = self.header_().written_.load(Ordering::Acquire) as usize;
        if count != 0 {
            let data = self.data_.as_ptr();
            // SAFETY: 调用方保证前 `count` 个槽位已初始化且没有其他访问者；
            // 每个 `T` 恰好 drop 一次。
            unsafe {
                core::ptr::drop_in_place(core::ptr::slice_from_raw_parts_mut(data, count));
            }
            self.header_().written_.store(0, Ordering::Release);
        }
    }
}

/// 登记 reader 失败的原因。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttachError {
    /// 页已不是 hot page（`EVICTING` / `EVICTED`）。
    NotHot,
    /// 该页的 reader 计数已经到达 30 位上限。
    Full,
}
