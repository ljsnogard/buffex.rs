//! 多 reader 共用的等待队列与可取消 park future。
//!
//! PEBB 的控制事件（写入、封页、页状态迁移、页帧回收、close）统一递增一个
//! `epoch` 并唤醒所有等待者。等待者先读 `epoch` 快照、再检查条件，然后用
//! [`ParkAsync`] 挂起；`ParkAsync` 在登记 waker 后会复检 `epoch`，因此不会
//! 丢失发生在“检查条件”和“登记等待”之间的唤醒。
//!
//! 这是一个广播式等待队列（所有等待者都被唤醒后各自重试条件），初版优先保证
//! 协议简单；后续可以按 `Demand`/页号做定向唤醒。

use core::{
    future::{self, Future, IntoFuture},
    marker::PhantomData,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll, Waker},
};

use alloc::{alloc::Allocator, vec::Vec};
use atomic_sync::mutex::preemptive::SpinningMutexOwned;

use abs_buff::x_deps::abs_cancel;
use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};

struct WaitEntry_ {
    id_: u64,
    waker_: Waker,
}

struct WaitQueueInner_<A>
where
    A: Allocator + Clone,
{
    entries_: Vec<WaitEntry_, A>,
    alloc_: A,
    next_id_: u64,
}

/// 广播式等待队列。
pub(crate) struct WaitQueue<A>
where
    A: Allocator + Clone,
{
    inner_: SpinningMutexOwned<WaitQueueInner_<A>>,
}

impl<A> WaitQueue<A>
where
    A: Allocator + Clone,
{
    pub(crate) fn new_in(alloc: A) -> Self {
        WaitQueue {
            inner_: SpinningMutexOwned::new_owned(WaitQueueInner_ {
                entries_: Vec::new_in(alloc.clone()),
                alloc_: alloc,
                next_id_: 0,
            }),
        }
    }

    fn with_inner_<R>(&self, f: impl FnOnce(&mut WaitQueueInner_<A>) -> R) -> R {
        let mut session = self.inner_.lock_session();
        let mut guard = match session.lock().wait() {
            Result::Ok(guard) => guard,
            Result::Err(_) => {
                unreachable!("spinning mutex without cancellation cannot fail")
            }
        };
        f(&mut guard)
    }

    fn register_(&self, waker: Waker) -> u64 {
        self.with_inner_(|inner| {
            let id = inner.next_id_;
            inner.next_id_ = inner.next_id_.wrapping_add(1);
            inner.entries_.push(WaitEntry_ {
                id_: id,
                waker_: waker,
            });
            id
        })
    }

    fn unregister_(&self, id: u64) {
        self.with_inner_(|inner| {
            inner.entries_.retain(|e| e.id_ != id);
        });
    }

    /// 取出当前全部等待者（唤醒在锁外进行）。
    fn drain_(&self) -> Vec<WaitEntry_, A> {
        self.with_inner_(|inner| {
            let empty = Vec::new_in(inner.alloc_.clone());
            core::mem::replace(&mut inner.entries_, empty)
        })
    }

    /// 唤醒所有等待者。
    pub(crate) fn wake_all_(&self) {
        let entries = self.drain_();
        for entry in entries {
            entry.waker_.wake();
        }
    }
}

/// 在 `epoch` 不变的情况下挂起当前任务；被唤醒或取消时返回。
pub(crate) struct ParkAsync<'a, A>
where
    A: Allocator + Clone,
{
    epoch_: &'a AtomicU64,
    waits_: &'a WaitQueue<A>,
    snapshot_: u64,
}

impl<'a, A> ParkAsync<'a, A>
where
    A: Allocator + Clone,
{
    pub(crate) const fn new_(epoch: &'a AtomicU64, waits: &'a WaitQueue<A>, snapshot: u64) -> Self {
        ParkAsync {
            epoch_: epoch,
            waits_: waits,
            snapshot_: snapshot,
        }
    }
}

impl<'a, A> IntoFuture for ParkAsync<'a, A>
where
    A: Allocator + Clone,
{
    type IntoFuture = ParkFuture<'a, A, NonCancellableToken>;
    type Output = bool;

    fn into_future(self) -> Self::IntoFuture {
        let epoch_ = self.epoch_;
        let waits_ = self.waits_;
        let snapshot_ = self.snapshot_;
        ParkFuture {
            epoch_,
            waits_,
            snapshot_,
            cancel_: Option::Some(NonCancellableToken::new()),
            cancel_sig_: Option::None,
            id_: Option::None,
            _marker_: PhantomData,
        }
    }
}

impl<'a, A> TrMayCancel<'a> for ParkAsync<'a, A>
where
    A: Allocator + Clone,
{
    type MayCancelFuture<'f, C>
        = ParkFuture<'a, A, C>
    where
        'f: 'a,
        Self: 'f,
        C: 'f + TrCancellationToken;

    type MayCancelOutput = bool;

    fn may_cancel_with<C>(self, cancel: C) -> Self::MayCancelFuture<'a, C>
    where
        C: 'a + TrCancellationToken,
    {
        let epoch_ = self.epoch_;
        let waits_ = self.waits_;
        let snapshot_ = self.snapshot_;
        ParkFuture {
            epoch_,
            waits_,
            snapshot_,
            cancel_: Option::Some(cancel),
            cancel_sig_: Option::None,
            id_: Option::None,
            _marker_: PhantomData,
        }
    }
}

pub(crate) struct ParkFuture<'a, A, K>
where
    A: Allocator + Clone,
    K: TrCancellationToken,
{
    epoch_: &'a AtomicU64,
    waits_: &'a WaitQueue<A>,
    snapshot_: u64,
    cancel_: Option<K>,
    cancel_sig_: Option<<K::ChildToken as TrCancellationToken>::Cancellation>,
    id_: Option<u64>,
    _marker_: PhantomData<&'a ()>,
}

impl<'a, A, K> ParkFuture<'a, A, K>
where
    A: Allocator + Clone,
    K: TrCancellationToken,
{
    fn is_cancelled_(&self) -> bool {
        self.cancel_.as_ref().is_some_and(|tok| tok.is_cancelled())
    }

    fn epoch_changed_(&self) -> bool {
        self.epoch_.load(Ordering::Acquire) != self.snapshot_
    }

    fn unregister_(&mut self) {
        if let Option::Some(id) = self.id_.take() {
            self.waits_.unregister_(id);
        }
    }
}

impl<'a, A, K> Future for ParkFuture<'a, A, K>
where
    A: Allocator + Clone,
    K: TrCancellationToken,
{
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `ParkFuture` 的字段都可以安全地 pin 在 future 内部；我们只
        // 在析构前逐字段访问，不会移动 `cancel_sig_`（它只在 `poll`/`Drop`
        // 中被以 Pin 借用）。
        let this = unsafe { self.get_unchecked_mut() };

        if this.epoch_changed_() {
            this.unregister_();
            return Poll::Ready(false);
        }
        if this.is_cancelled_() {
            this.unregister_();
            return Poll::Ready(true);
        }

        if this.id_.is_none() {
            // 首次挂起：登记 waker，并让 cancellation signal 也注册当前 waker。
            let id = this.waits_.register_(cx.waker().clone());
            this.id_ = Option::Some(id);

            let child = match this.cancel_.as_ref() {
                Option::Some(tok) => tok.child_token(),
                Option::None => {
                    // 构造时总会放入一个 token；若状态被破坏，按已取消处理而
                    // 不是 panic。
                    this.unregister_();
                    return Poll::Ready(true);
                }
            };
            this.cancel_sig_ = Option::Some(child.cancellation());

            // 复检：登记期间可能已经发生事件或取消。
            if this.epoch_changed_() {
                this.unregister_();
                return Poll::Ready(false);
            }
            if this.is_cancelled_() {
                this.unregister_();
                return Poll::Ready(true);
            }
        }

        if let Option::Some(sig) = this.cancel_sig_.as_mut() {
            let pinned = unsafe { Pin::new_unchecked(sig) };
            if pinned.poll(cx).is_ready() {
                this.unregister_();
                return Poll::Ready(true);
            }
        }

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

impl<'a, A, K> Drop for ParkFuture<'a, A, K>
where
    A: Allocator + Clone,
    K: TrCancellationToken,
{
    fn drop(&mut self) {
        if let Option::Some(id) = self.id_.take() {
            self.waits_.unregister_(id);
        }
    }
}

/// 供 `ParkAsync` 的 future 类型使用：校验 `future::Ready` 不是这里的依赖。
#[allow(dead_code)]
fn _assert_ready_may_cancel<'a, T: 'a>()
where
    future::Ready<T>: TrMayCancel<'a>,
{
}
