//! 由 PEBB 核心托管的读者槽位与页反向索引节点。

use core::ptr::NonNull;

use super::page_::{PageHeader, PageNo};

/// 一个存活 reader 的全部可变状态。
///
/// 槽位由 `Pebb` 的元数据 allocator 分配；reader 句柄只保存稳定地址。槽位
/// 中的字段都只在核心短锁内访问。
pub(crate) struct ReaderSlot_ {
    /// 当前逻辑页号；reader 被强制切换后它仍然保留为进度锚点。
    pub(crate) page_: PageNo,
    /// 当前页内偏移。
    pub(crate) offset_: usize,
    /// 当前仍登记到的页头；被强制摘除后为 `None`，但 `page_`/`offset_` 不变。
    pub(crate) page_header_: Option<NonNull<PageHeader>>,
    /// 仍在借用页内切片的读段数量（当前每个 reader 至多一个活跃读段）。
    pub(crate) active_segments_: usize,
    /// 页 reader 反向索引链表的前驱。
    pub(crate) page_prev_: Option<NonNull<ReaderSlot_>>,
    /// 页 reader 反向索引链表的后继。
    pub(crate) page_next_: Option<NonNull<ReaderSlot_>>,
    /// 全部存活 reader 链表的双向链接。
    pub(crate) all_prev_: Option<NonNull<ReaderSlot_>>,
    /// 全部存活 reader 链表的双向链接。
    pub(crate) all_next_: Option<NonNull<ReaderSlot_>>,
}

impl ReaderSlot_ {
    pub(crate) const fn new_() -> Self {
        ReaderSlot_ {
            page_: 0,
            offset_: 0,
            page_header_: Option::None,
            active_segments_: 0,
            page_prev_: Option::None,
            page_next_: Option::None,
            all_prev_: Option::None,
            all_next_: Option::None,
        }
    }
}

/// `PebbReader` 持有的稳定槽位句柄。
#[derive(Clone, Copy)]
pub(crate) struct ReaderHandle_ {
    pub(crate) slot_: NonNull<ReaderSlot_>,
}

// SAFETY: 句柄只指向由 `Pebb` 拥有的 reader 槽位；槽位地址在 reader 存活期间
// 稳定，字段访问都在核心锁内完成。是否允许跨线程还由 `PebbReader` 外层对
// `S`/`T`/`H`/`A` 的约束决定，句柄本身不提供对槽位的无锁访问。
unsafe impl Send for ReaderHandle_ {}
// SAFETY: 同上；共享 `&PebbReader` 只通过其方法在核心锁内访问槽位。
unsafe impl Sync for ReaderHandle_ {}
