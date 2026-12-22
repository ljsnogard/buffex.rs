//! 从 hibernator 借出的冷页元素视图。

use core::marker::PhantomData;

use crate::state_::PageView_;

/// 一页从 hibernator 内存页窗口借出的只读元素数据。
///
/// `HibernatorPage` 持有窗口的 pin 与控制页引用；只要它还没有 drop，对应内存页
/// 就不能被调度线程复用，控制页也不会被释放。窗口中的每个元素都已经由
/// hibernator 的 decoder 构造成合法的 `T`，因此本类型是安全的 `AsRef<[T]>`
/// 视图。
///
/// 当 `T: Sync` 时，视图可以跨线程移动或共享；否则只能在单线程上下文使用。
///
/// # Examples
///
/// ```
/// use pebb_hib_fs::HibernatorPage;
///
/// fn accepts_page<T>(page: HibernatorPage<T>) -> HibernatorPage<T> {
///     page
/// }
///
/// let _ = accepts_page::<u8>;
/// ```
pub struct HibernatorPage<T = u8> {
    pub(crate) view_: PageView_,
    pub(crate) _marker_: PhantomData<fn() -> T>,
}

impl<T> HibernatorPage<T> {
    pub(crate) fn new_(view: PageView_) -> Self {
        HibernatorPage {
            view_: view,
            _marker_: PhantomData,
        }
    }
}

impl<T> AsRef<[T]> for HibernatorPage<T> {
    fn as_ref(&self) -> &[T] {
        // SAFETY:
        // - `frame_` 在视图 pin 期间不会被调度线程复用；
        // - 数据区起点按 `T` 对齐计算，帧基址也满足该对齐；
        // - 窗口中的 `item_count_` 个 `T` 已由 decoder 初始化；
        // - 页面内容在 pin 期间只读；
        // - 返回引用的生命周期绑定到 `&self`。
        unsafe {
            let data = self
                .view_
                .frame_
                .as_ptr()
                .cast::<u8>()
                .add(self.view_.data_offset_)
                .cast::<T>();
            core::slice::from_raw_parts(data.add(self.view_.item_offset_), self.view_.item_count_)
        }
    }
}

// SAFETY: `HibernatorPage` 只暴露共享只读的 `T` 数据；`T: Sync` 时把该视图移动
// 或共享到其他线程不会产生非线程安全的引用访问。视图内部通过 pin 与控制页引用
// 保证页内存和控制页在它存续期间有效，Drop 只做加锁计数归还，不移动或 drop 页内
// 的 `T`。
unsafe impl<T: Sync> Send for HibernatorPage<T> {}
unsafe impl<T: Sync> Sync for HibernatorPage<T> {}
