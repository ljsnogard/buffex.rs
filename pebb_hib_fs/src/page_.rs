//! 从 hibernator 借出的冷页字节视图。

use crate::state_::PageView_;

/// 一页从 hibernator 内存页窗口借出的只读字节数据。
///
/// `HibernatorPage` 持有窗口的 pin 与控制页引用；只要它还没有 drop，对应内存页
/// 就不能被调度线程复用，控制页也不会被释放。视图起点已按上游 `PageLayout`
/// 的对齐要求对齐，但字节如何解释成元素类型由上层 `Pebb<T>` 负责。
///
/// # Examples
///
/// ```
/// use pebb_hib_fs::HibernatorPage;
///
/// fn accepts_page(page: HibernatorPage) -> HibernatorPage {
///     page
/// }
///
/// let _ = accepts_page;
/// ```
pub struct HibernatorPage {
    pub(crate) view_: PageView_,
}

impl HibernatorPage {
    pub(crate) fn new_(view: PageView_) -> Self {
        HibernatorPage { view_: view }
    }
}

impl AsRef<[u8]> for HibernatorPage {
    fn as_ref(&self) -> &[u8] {
        // SAFETY:
        // - `frame_` 在视图 pin 期间不会被调度线程复用；
        // - `data_offset_` 按上游布局对齐计算，帧基址也满足该对齐；
        // - `offset_` 与 `len_` 都在该窗口的数据字节范围内；
        // - 返回引用的生命周期绑定到 `&self`。
        unsafe {
            let data = self
                .view_
                .frame_
                .as_ptr()
                .cast::<u8>()
                .add(self.view_.data_offset_);
            core::slice::from_raw_parts(data.add(self.view_.offset_), self.view_.len_)
        }
    }
}

// SAFETY: `HibernatorPage` 只暴露共享只读字节；字节数据不包含线程本地状态。
// 视图内部通过 pin 与控制页引用保证页内存和控制页在它存续期间有效，Drop 只做
// 加锁计数归还。
unsafe impl Send for HibernatorPage {}
unsafe impl Sync for HibernatorPage {}
