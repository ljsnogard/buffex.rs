//! 从 hibernator 借出的冷页视图。

use core::marker::PhantomData;

use crate::{frame_::frame_data_offset_, state_::PageView_};

/// 一页从 hibernator 内存页窗口借出的只读数据。
///
/// `Page` 持有窗口的 pin 与控制页引用；只要它还没有 drop，对应内存页就不能被
/// 调度线程复用，控制页也不会被释放。`Page` 是对原始字节的视图，保留写入时的
/// 元素布局与对齐，hibernator 不解释 `T` 的内容。
///
/// 当 `T: Send + Sync` 时，`Page` 可以随任务在线程间移动或共享；否则只能在
/// 单线程上下文使用。
///
/// # Examples
///
/// ```
/// use buffex_hibernator::HibernatorPage;
///
/// fn accepts_page<T>(page: HibernatorPage<T>) -> HibernatorPage<T> {
///     page
/// }
///
/// let _ = accepts_page::<u8>;
/// ```
pub struct HibernatorPage<T> {
    pub(crate) view_: PageView_,
    pub(crate) _marker_: PhantomData<T>,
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
        let item_size = core::mem::size_of::<T>();
        let start_bytes = self.view_.offset_.saturating_mul(item_size);
        // SAFETY:
        // - 页帧按 `T` 的对齐要求分配，数据区起点按 `T` 对齐；
        // - 视图偏移以元素为单位，因此起点与 `T` 对齐兼容；
        // - 数据区在视图存续期间被 pin 住，不会被调度线程重写；
        // - 返回引用的生命周期绑定到 `&self`。
        unsafe {
            let base = self
                .view_
                .frame_
                .as_ptr()
                .cast::<u8>()
                .add(frame_data_offset_::<T>());
            let ptr = base.add(start_bytes).cast::<T>();
            core::slice::from_raw_parts(ptr, self.view_.len_)
        }
    }
}

// SAFETY: `Page` 只暴露共享只读的 `T` 数据；`T: Send + Sync` 时跨线程移动或
// 共享该视图不会把非线程安全的 `T` 值带到其他线程。视图内部通过 pin 与控制页
// 引用保证页内存和控制页在它存续期间有效，Drop 只做加锁计数归还。
unsafe impl<T: Send + Sync> Send for HibernatorPage<T> {}
unsafe impl<T: Send + Sync> Sync for HibernatorPage<T> {}
