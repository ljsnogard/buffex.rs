//! 以 `A` 为 backing 的共享分配器句柄。
//!
//! `SharedAlloc_<A>` 把唯一的 `A` 放在由 `A` 自身申请的控制块里，并通过原子
//! 引用计数在多个句柄之间共享：页帧仍直接向 `A` 申请整页，元数据
//! `BumpListAlloc` 则持有同一个 `A` 的克隆作为 backing。
//!
//! 不使用 `Global` 申请控制块，因此 `no_std` 调用者只需提供自己的 `A`。

use core::{
    alloc::{AllocError, Allocator, Layout},
    cell::UnsafeCell,
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
};

struct SharedCtrl_<A> {
    refs_: AtomicUsize,
    alloc_: UnsafeCell<A>,
}

/// 共享外部 allocator `A` 的句柄。
///
/// 只有最后一个句柄析构时，才会用 `A` 归还保存它的控制块并 drop `A`。
pub(crate) struct SharedAlloc_<A>
where
    A: Allocator,
{
    ctrl_: NonNull<SharedCtrl_<A>>,
}

// SAFETY: 移动句柄只移动控制块指针；控制块地址在最后一个句柄析构前不变。
// `A: Send` 允许把共享所有权交给其它线程，实际并发访问仍需调用方满足
// `A: Sync`（由 `Pebb` 的 Send/Sync 约束保证）。
unsafe impl<A: Allocator + Send> Send for SharedAlloc_<A> {}

// SAFETY: 共享同一控制块时的引用计数是原子的；`A` 的 `&self` 访问可并发，
// 因此要求 `A: Sync`。
unsafe impl<A: Allocator + Sync> Sync for SharedAlloc_<A> {}

impl<A: Allocator> SharedAlloc_<A> {
    /// 把 `alloc` 移入由它自己申请的控制块，并返回首个共享句柄。
    pub(crate) fn new_(alloc: A) -> Result<Self, AllocError> {
        let layout = Layout::new::<SharedCtrl_<A>>();
        let allocation = alloc.allocate(layout)?;
        let ctrl = allocation.cast::<SharedCtrl_<A>>();
        // SAFETY: `allocation` 是按 `SharedCtrl_<A>` 的布局申请的未初始化内存；
        // 这里恰好写入一次，之后只通过 `alloc_` 访问 `A`。
        unsafe {
            ctrl.as_ptr().write(SharedCtrl_ {
                refs_: AtomicUsize::new(1),
                alloc_: UnsafeCell::new(alloc),
            });
        }
        Result::Ok(SharedAlloc_ { ctrl_: ctrl })
    }

    fn alloc_ref_(&self) -> &A {
        // SAFETY: 控制块由本句柄的引用计数保证存活；`alloc_` 只在最后一个句柄
        // 析构时被读出并 drop，因此共享期间始终有效。
        unsafe { &*self.ctrl_.as_ref().alloc_.get() }
    }
}

// SAFETY: 每次分配/归还都原样转发给同一个底层 `A`，布局与指针来源保持
// `Allocator` 契约；`SharedAlloc_` 本身不改变这些约定。
unsafe impl<A: Allocator> Allocator for SharedAlloc_<A> {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.alloc_ref_().allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: 调用方保证 `ptr`/`layout` 来自同一个底层 `A` 的分配。
        unsafe { self.alloc_ref_().deallocate(ptr, layout) };
    }
}

impl<A: Allocator> Clone for SharedAlloc_<A> {
    fn clone(&self) -> Self {
        // SAFETY: 控制块在至少一个句柄存活期间保持有效；引用计数使用原子
        // 操作维护。
        let refs = unsafe { &self.ctrl_.as_ref().refs_ };
        let incremented = refs.try_update(Ordering::AcqRel, Ordering::Acquire, |refs| {
            refs.checked_add(1)
        });
        if incremented.is_err() {
            panic!("SharedAlloc_ reference count overflow");
        }
        SharedAlloc_ { ctrl_: self.ctrl_ }
    }
}

impl<A: Allocator> Drop for SharedAlloc_<A> {
    fn drop(&mut self) {
        // SAFETY: 句柄存活期间控制块有效；这里只读取引用计数。
        let previous = unsafe { self.ctrl_.as_ref().refs_.fetch_sub(1, Ordering::AcqRel) };
        debug_assert!(previous != 0, "SharedAlloc_ reference count underflow");
        if previous != 1 {
            return;
        }

        let ctrl = self.ctrl_;
        let layout = Layout::new::<SharedCtrl_<A>>();
        // SAFETY: 这是最后一个句柄；先把 `A` 读出，再用它归还控制块，最后
        // 让 `A` 在作用域结束时析构。控制块此后再不被访问。
        unsafe {
            let alloc = ctrl.as_ref().alloc_.get().read();
            alloc.deallocate(ctrl.cast::<u8>(), layout);
        }
    }
}
