//! Hibernator 自有内存页的页头与布局。

use core::{mem::size_of, ptr};

use pebb_mq::PageNo;

/// 放在每个 hibernator 内存页开头的页头。
///
/// 所有需要链表的字段都在共享状态锁保护下访问；`Page` 视图只通过共享锁修改
/// `pins_`。数据区紧跟页头，按元素类型 `T` 的对齐要求对齐；`item_offset_` 与
/// `item_count_` 记录缓存窗口在上游页内的元素范围。对读缓存页来说，
/// `item_count_` 同时是数据区中已经初始化的 `T` 数量；写端暂存页不保存 `T`，
/// 该字段保持 0。
#[repr(C)]
pub(crate) struct FrameHeader_ {
    pub(crate) all_next_: *mut FrameHeader_,
    pub(crate) free_next_: *mut FrameHeader_,
    pub(crate) lru_prev_: *mut FrameHeader_,
    pub(crate) lru_next_: *mut FrameHeader_,
    pub(crate) page_: PageNo,
    pub(crate) item_offset_: usize,
    pub(crate) item_count_: usize,
    pub(crate) pins_: usize,
    pub(crate) last_used_: u64,
}

pub(crate) const fn align_up_(value: usize, align: usize) -> usize {
    let mask = align.saturating_sub(1);
    value.saturating_add(mask) & !mask
}

pub(crate) const fn frame_align_for_align_(upstream_align: usize) -> usize {
    let header_align = core::mem::align_of::<FrameHeader_>();
    if upstream_align >= header_align {
        upstream_align
    } else {
        header_align
    }
}

pub(crate) const fn frame_data_offset_for_align_(align: usize) -> usize {
    align_up_(size_of::<FrameHeader_>(), align)
}

/// 初始化一块刚分配内存页的页头。
///
/// # Safety
///
/// `frame` 必须指向一块至少容纳 [`FrameHeader_`] 且已满足其对齐要求的未初始化
/// 页内存。
pub(crate) unsafe fn init_frame_(
    frame: *mut FrameHeader_,
    all_next: *mut FrameHeader_,
    free_next: *mut FrameHeader_,
) {
    // SAFETY: 调用方保证页内存有效且未初始化。
    unsafe {
        ptr::write(
            frame,
            FrameHeader_ {
                all_next_: all_next,
                free_next_: free_next,
                lru_prev_: ptr::null_mut(),
                lru_next_: ptr::null_mut(),
                page_: 0,
                item_offset_: 0,
                item_count_: 0,
                pins_: 0,
                last_used_: 0,
            },
        );
    }
}
