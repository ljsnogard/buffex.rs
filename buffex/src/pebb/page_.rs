//! 页布局与页头状态字。
//!
//! 每页是一块按固定大小分配的连续内存：页首放 [`PageHeader`]，其后是按
//! `align_of::<T>()` 对齐的数据区。页头只放两个原子字：
//!
//! * `gate_`：低 30 位是活跃 reader 计数，高 2 位是页生命周期状态；
//! * `written_`：已写入的单元数。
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
    marker::PhantomData,
    ptr::NonNull,
    sync::atomic::{AtomicU32, Ordering},
};

/// 逻辑页号：自 PEBB 创建起按 0、1、2…… 单调递增。
///
/// # Examples
///
/// ```
/// use buffex::pebb::PageNo;
/// let page: PageNo = 7;
/// assert_eq!(page, 7);
/// ```
pub type PageNo = u64;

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
/// 页已完全交给 hibernator，只能通过缺页路径读取。
pub(crate) const STATE_EVICTED: u32 = 3u32 << READER_BITS;

/// 页头：位于每页首地址。
#[repr(C)]
pub(crate) struct PageHeader {
    pub(crate) gate_: AtomicU32,
    pub(crate) written_: AtomicU32,
}

/// 新页的页头初始化：状态为 `WRITING`，reader 数与 written 均为 0。
pub(crate) fn init_page_header_(base: NonNull<u8>) {
    // SAFETY: 调用方保证 `base` 指向刚分配、足够容纳 `PageHeader` 且对齐的页内存，
    // 且当前没有任何读者/写者访问该页。
    unsafe {
        core::ptr::write(
            base.as_ptr().cast::<PageHeader>(),
            PageHeader {
                gate_: AtomicU32::new(STATE_WRITING),
                written_: AtomicU32::new(0),
            },
        );
    }
}

/// 页帧：一块已分配但类型上只记录基址的内存。
///
/// 页头的 `written_` 决定有多少个 `T` 已初始化，因此 `Pebb` 释放时按该计数
/// drop，而不是把整块数据区当成已初始化内存。
pub(crate) struct Frame<T> {
    pub(crate) base_: NonNull<u8>,
    pub(crate) _marker_: PhantomData<T>,
}

impl<T> Frame<T> {
    pub(crate) const fn new_(base: NonNull<u8>) -> Self {
        Frame {
            base_: base,
            _marker_: PhantomData,
        }
    }
}

/// 一个可跨线程传递的页句柄：由一页的帧号、页号和页内指针组成。
///
/// 帧本身只在 `Pebb` 内部持有；句柄只用于已登记/已拥有的页，其生命周期由
/// reader 计数或 producer 的独占所有权保护。
pub(crate) struct PageHandle<T> {
    pub(crate) page_: PageNo,
    pub(crate) frame_: usize,
    pub(crate) header_: NonNull<PageHeader>,
    pub(crate) data_: NonNull<T>,
}

// PageHandle 只含裸指针和整数；裸指针指向的 `T` 是否可跨线程由 Pebb 的
// Send/Sync 约束保证。这里不直接实现 Send/Sync，交给 state_ 中按 T 约束。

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

    /// 是否是可接受新 reader 的 hot page。
    pub(crate) fn is_hot_(&self) -> bool {
        matches!(self.state_(), STATE_WRITING | STATE_SEALED)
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
