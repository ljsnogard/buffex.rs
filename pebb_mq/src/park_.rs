//! PEBB 的等待队列与可取消 park future。
//!
//! 读端按等待原因使用多个等待队列，写端使用独立队列；读写两端各有自己的
//! `epoch`。等待者先读对应队列的 `epoch` 快照、再检查条件，然后用
//! [`ParkAsync`] 挂起；`ParkAsync` 在登记 waker 后会复检 `epoch`，因此不会
//! 丢失发生在“检查条件”和“登记等待”之间的唤醒。
//!
//! 每个等待节点还携带一个条件键 `key_`。队列可以通过 `wake_where_` 只唤醒
//! 键满足事件条件的等待者，例如尾页等待按 `offset + Demand.min` 过滤，
//! 未来页等待按目标页号过滤。
//!
//! 等待节点内嵌在 [`ParkFuture`] 中，节点地址由 `Pin` 保证稳定；队列本身只
//! 保存侵入式单链表的头指针，不向分配器申请任何小块内存。队列锁只覆盖链表
//! 节点的挂入/摘除，`Waker::wake` 一律放到锁外执行。
//! 已登记的 future 再次 poll 时会在队列锁内确认节点仍挂链，并同步当前
//! `Waker`；节点被 `wake_where_` 摘下后通过 `linked_` 标记识别，避免误判。
//!
//! 注：`atomic_sync` 的 CooperativeRwLock Arena 版本只把 Arena 节点池作为
//! 读写锁内部实现对外暴露，没有公开可复用的通用等待队列类型；本实现沿用
//! “稳定节点 + 原子链表 + 锁内摘链、锁外 wake”的同一思路，但节点不向
//! Arena 分配，避免在 PEBB 中引入额外的小块分配与分配器 Clone 约束。

use core::{
    future::{Future, IntoFuture},
    marker::PhantomPinned,
    pin::Pin,
    sync::atomic::{AtomicPtr, AtomicU64, Ordering},
    task::{Context, Poll, Waker},
};

use atomic_sync::mutex::preemptive::SpinningMutexOwned;

use abs_buff::x_deps::abs_cancel;
use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};

/// 每批从队列摘出的最大 Waker 数，用于避免在队列锁内唤醒任务。
const WAKE_BATCH_: usize = 64;

/// 队列表中的一个节点；由 [`ParkFuture`] 内嵌持有。
///
/// 节点只在 future 已 pin 之后挂入队列，Drop 时先摘链再释放，因此节点地址
/// 在挂链期间保持不变。
struct WaitNode_ {
    next_: AtomicPtr<WaitNode_>,
    key_: u64,
    waker_: Option<Waker>,
    /// 当前是否仍在队列链表中；只在队列锁内读写。
    linked_: bool,
}

impl WaitNode_ {
    const fn new_() -> Self {
        WaitNode_ {
            next_: AtomicPtr::new(core::ptr::null_mut()),
            key_: 0,
            waker_: Option::None,
            linked_: false,
        }
    }
}

struct WaitQueueInner_ {
    head_: AtomicPtr<WaitNode_>,
}

/// 广播式等待队列。
pub(crate) struct WaitQueue {
    inner_: SpinningMutexOwned<WaitQueueInner_>,
}

impl WaitQueue {
    pub(crate) fn new() -> Self {
        WaitQueue {
            inner_: SpinningMutexOwned::new_owned(WaitQueueInner_ {
                head_: AtomicPtr::new(core::ptr::null_mut()),
            }),
        }
    }

    fn with_inner_<R>(&self, f: impl FnOnce(&mut WaitQueueInner_) -> R) -> R {
        let mut session = self.inner_.lock_session();
        let mut guard = match session.lock().wait() {
            Result::Ok(guard) => guard,
            Result::Err(_) => {
                unreachable!("spinning mutex without cancellation cannot fail")
            }
        };
        f(&mut guard)
    }

    /// 把节点挂到队头，并记录唤醒条件键。
    fn register_(&self, node: core::ptr::NonNull<WaitNode_>, waker: Waker, key_: u64) {
        self.with_inner_(|inner| {
            // SAFETY: `node` 指向一个已 pin 的 `ParkFuture` 内嵌节点；队列
            // 锁串行化对链表和节点字段的访问，挂入前后节点都保持有效。
            unsafe {
                let old = inner.head_.load(Ordering::Relaxed);
                (*node.as_ptr()).next_.store(old, Ordering::Relaxed);
                (*node.as_ptr()).key_ = key_;
                (*node.as_ptr()).waker_ = Option::Some(waker);
                (*node.as_ptr()).linked_ = true;
                inner.head_.store(node.as_ptr(), Ordering::Relaxed);
            }
        });
    }

    /// 按地址把节点从链表中摘下，返回被摘下的 waker（由调用方在锁外 drop）。
    fn unregister_(&self, node: core::ptr::NonNull<WaitNode_>) -> Option<Waker> {
        self.with_inner_(|inner| {
            // SAFETY: 同 `register_`；这里只在锁内比较/修改裸指针链接。
            unsafe {
                let target = node.as_ptr();
                if !(*target).linked_ {
                    return Option::None;
                }
                let mut prev: *mut WaitNode_ = core::ptr::null_mut();
                let mut cur = inner.head_.load(Ordering::Relaxed);
                while !cur.is_null() {
                    if cur == target {
                        let next = (*cur).next_.load(Ordering::Relaxed);
                        if prev.is_null() {
                            inner.head_.store(next, Ordering::Relaxed);
                        } else {
                            (*prev).next_.store(next, Ordering::Relaxed);
                        }
                        (*cur).next_.store(core::ptr::null_mut(), Ordering::Relaxed);
                        (*cur).linked_ = false;
                        return (*cur).waker_.take();
                    }
                    prev = cur;
                    cur = (*cur).next_.load(Ordering::Relaxed);
                }
                Option::None
            }
        })
    }

    /// 刷新仍挂链节点的 waker，并在锁内确认节点是否仍在队列。
    ///
    /// 返回 [`WakerRefresh_::Gone`] 表示节点已被 `wake_where_` 摘链；返回
    /// [`WakerRefresh_::Kept`] 时节点保持挂链，携带被替换的旧 waker（由调用方
    /// 在锁外 drop）。
    fn refresh_waker_(&self, node: core::ptr::NonNull<WaitNode_>, waker: &Waker) -> WakerRefresh_ {
        self.with_inner_(|_inner| {
            // SAFETY: `node` 指向已 pin 的 `ParkFuture` 内嵌节点；队列锁串行化
            // 对挂链标记与节点字段的访问。
            unsafe {
                let cur = node.as_ptr();
                if !(*cur).linked_ {
                    return WakerRefresh_::Gone;
                }
                let old = match (*cur).waker_.as_ref() {
                    Option::Some(stored) if stored.will_wake(waker) => Option::None,
                    Option::Some(_) => (*cur).waker_.replace(waker.clone()),
                    Option::None => {
                        (*cur).waker_ = Option::Some(waker.clone());
                        Option::None
                    }
                };
                WakerRefresh_::Kept(old)
            }
        })
    }

    /// 逐个摘下节点并在锁外 wake。
    pub(crate) fn wake_all_(&self) {
        self.wake_where_(|_| true);
    }

    /// 摘下所有条件键满足 `pred` 的节点，并在锁外唤醒它们。
    ///
    /// 为避免在锁内调用 `Waker::wake`，每次锁内最多取出一个固定大小批次的
    /// Waker，解锁后再逐个唤醒；批次未取完时继续下一轮。`pred` 只比较节点
    /// 的条件键，不访问节点所有权数据。
    pub(crate) fn wake_where_(&self, mut pred: impl FnMut(u64) -> bool) {
        loop {
            let mut batch: [Option<Waker>; WAKE_BATCH_] = core::array::from_fn(|_| Option::None);
            let mut count = 0usize;
            self.with_inner_(|inner| {
                // SAFETY: 节点都在各自 future 的 pin 生命周期内；这里只在
                // 锁内摘链并取走 Waker，解锁后不再访问节点。
                unsafe {
                    let mut prev: *mut WaitNode_ = core::ptr::null_mut();
                    let mut cur = inner.head_.load(Ordering::Relaxed);
                    while !cur.is_null() && count < WAKE_BATCH_ {
                        let next = (*cur).next_.load(Ordering::Relaxed);
                        if pred((*cur).key_) {
                            if prev.is_null() {
                                inner.head_.store(next, Ordering::Relaxed);
                            } else {
                                (*prev).next_.store(next, Ordering::Relaxed);
                            }
                            (*cur).next_.store(core::ptr::null_mut(), Ordering::Relaxed);
                            (*cur).linked_ = false;
                            batch[count] = (*cur).waker_.take();
                            count += 1;
                        } else {
                            prev = cur;
                        }
                        cur = next;
                    }
                }
            });
            for waker in batch.into_iter().flatten() {
                waker.wake();
            }
            if count == 0 {
                break;
            }
        }
    }
}

/// [`WaitQueue::refresh_waker_`] 的结果。
enum WakerRefresh_ {
    /// 节点已经不在队列中（已被唤醒摘链）。
    Gone,
    /// 节点仍在队列中；携带被替换的旧 waker，需在锁外 drop。
    Kept(Option<Waker>),
}

/// 在 `epoch` 不变的情况下挂起当前任务；被唤醒或取消时返回。
pub(crate) struct ParkAsync<'a> {
    epoch_: &'a AtomicU64,
    waits_: &'a WaitQueue,
    snapshot_: u64,
    key_: u64,
}

impl<'a> ParkAsync<'a> {
    pub(crate) const fn new_(
        epoch: &'a AtomicU64,
        waits: &'a WaitQueue,
        snapshot: u64,
        key_: u64,
    ) -> Self {
        ParkAsync {
            epoch_: epoch,
            waits_: waits,
            snapshot_: snapshot,
            key_,
        }
    }
}

impl<'a> IntoFuture for ParkAsync<'a> {
    type IntoFuture = ParkFuture<'a, NonCancellableToken>;
    type Output = bool;

    fn into_future(self) -> Self::IntoFuture {
        ParkFuture {
            epoch_: self.epoch_,
            waits_: self.waits_,
            snapshot_: self.snapshot_,
            key_: self.key_,
            cancel_: Option::Some(NonCancellableToken::new()),
            cancel_sig_: Option::None,
            node_: WaitNode_::new_(),
            registered_: false,
            _pinned_: PhantomPinned,
        }
    }
}

impl<'a> TrMayCancel<'a> for ParkAsync<'a> {
    type MayCancelFuture<'f, C>
        = ParkFuture<'a, C>
    where
        'f: 'a,
        Self: 'f,
        C: 'f + TrCancellationToken;

    type MayCancelOutput = bool;

    fn may_cancel_with<C>(self, cancel: C) -> Self::MayCancelFuture<'a, C>
    where
        C: 'a + TrCancellationToken,
    {
        ParkFuture {
            epoch_: self.epoch_,
            waits_: self.waits_,
            snapshot_: self.snapshot_,
            key_: self.key_,
            cancel_: Option::Some(cancel),
            cancel_sig_: Option::None,
            node_: WaitNode_::new_(),
            registered_: false,
            _pinned_: PhantomPinned,
        }
    }
}

/// 内嵌等待节点的 park future。
pub(crate) struct ParkFuture<'a, K>
where
    K: TrCancellationToken,
{
    epoch_: &'a AtomicU64,
    waits_: &'a WaitQueue,
    snapshot_: u64,
    key_: u64,
    cancel_: Option<K>,
    cancel_sig_: Option<<K::ChildToken as TrCancellationToken>::Cancellation>,
    node_: WaitNode_,
    registered_: bool,
    _pinned_: PhantomPinned,
}

impl<'a, K> ParkFuture<'a, K>
where
    K: TrCancellationToken,
{
    fn is_cancelled_(&self) -> bool {
        match self.cancel_.as_ref() {
            Option::Some(tok) => tok.is_cancelled(),
            Option::None => true,
        }
    }

    fn epoch_changed_(&self) -> bool {
        self.epoch_.load(Ordering::Acquire) != self.snapshot_
    }

    fn unregister_(&mut self) {
        if self.registered_ {
            self.registered_ = false;
            let node = core::ptr::NonNull::from(&mut self.node_);
            let old_waker = self.waits_.unregister_(node);
            drop(old_waker);
        }
    }

    fn register_(&mut self, waker: Waker) {
        let node = core::ptr::NonNull::from(&mut self.node_);
        self.waits_.register_(node, waker, self.key_);
        self.registered_ = true;
    }
}

impl<'a, K> Future for ParkFuture<'a, K>
where
    K: TrCancellationToken,
{
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: 本 future 含 `PhantomPinned`，且节点只在已 pin 后挂链；这里
        // 从 Pin 借出可变引用不会移动任何字段。
        let this = unsafe { self.get_unchecked_mut() };

        if this.epoch_changed_() {
            this.unregister_();
            return Poll::Ready(false);
        }
        if this.is_cancelled_() {
            this.unregister_();
            return Poll::Ready(true);
        }

        if this.cancel_sig_.is_none() {
            let child = match this.cancel_.as_ref() {
                Option::Some(tok) => tok.child_token(),
                Option::None => {
                    this.unregister_();
                    return Poll::Ready(true);
                }
            };
            this.cancel_sig_ = Option::Some(child.cancellation());
        }

        // 让 cancellation signal 也登记当前 waker。
        if let Option::Some(sig) = this.cancel_sig_.as_mut() {
            let pinned = unsafe { Pin::new_unchecked(sig) };
            if pinned.poll(cx).is_ready() {
                this.unregister_();
                return Poll::Ready(true);
            }
        }

        if this.registered_ {
            let node = core::ptr::NonNull::from(&mut this.node_);
            match this.waits_.refresh_waker_(node, cx.waker()) {
                WakerRefresh_::Gone => {
                    this.registered_ = false;
                    return Poll::Ready(false);
                }
                WakerRefresh_::Kept(old_waker) => {
                    drop(old_waker);
                }
            }
            return Poll::Pending;
        }

        if this.epoch_changed_() {
            return Poll::Ready(false);
        }
        if this.is_cancelled_() {
            return Poll::Ready(true);
        }
        let waker = cx.waker().clone();
        this.register_(waker);

        // 登记期间事件/取消可能已经发生，必须复检。
        if this.epoch_changed_() {
            this.unregister_();
            return Poll::Ready(false);
        }
        if this.is_cancelled_() {
            this.unregister_();
            return Poll::Ready(true);
        }

        Poll::Pending
    }
}

impl<'a, K> Drop for ParkFuture<'a, K>
where
    K: TrCancellationToken,
{
    fn drop(&mut self) {
        self.unregister_();
    }
}
