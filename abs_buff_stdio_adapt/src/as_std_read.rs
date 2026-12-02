use std::{io, string::ToString};

use abs_buff::{
    Demand, TrBuffRead, TrBuffTryRead,
    error::{ReadErrTag, TrTaggedError},
    buffer::TrSegmRef,
    x_deps::abs_cancel
};
use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};

/// An adapter that exposes a [`TrBuffTryRead`] buffer as a non-blocking
/// `std::io::Read`.
///
/// Each `read` call drains as much data as the source currently offers: the
/// borrowed segment's buffer *is* the source's own memory, and the data is
/// copied straight into the caller's `buf` through `ManualCommitSegmRef`'s
/// `Deref` + `commit`, which advances the segment's offset — so the source
/// commits exactly the copied amount when the segment drops (the `abs_buff`
/// per-piece reclaim granularity). Because `u8: Copy`, the commit is the safe
/// variant and no `MaybeUninit` reinterpretation of `buf` is needed. Nothing is
/// copied through an intermediate buffer.
///
/// The loop stops when `buf` is full, the source is drained (EOF), or the
/// cancellation token is signalled. Following the std convention, an error
/// reported by `try_read` (e.g. the source being temporarily empty) is
/// deferred: if anything was already read it is returned first, and the error
/// is only surfaced by the call that makes no progress.
pub struct AsStdRead<'a, R, C = NonCancellableToken>
where
    R: TrBuffRead<u8>,
    C: TrCancellationToken,
{
    buff_r_: &'a mut R,
    cancel_: C,
}

impl<'a, R, C> AsStdRead<'a, R, C>
where
    R: TrBuffRead<u8>,
    C: TrCancellationToken,
{
    pub const fn new(r: &'a mut R, cancel: C) -> Self {
        AsStdRead {
            buff_r_: r,
            cancel_: cancel,
        }
    }

    /// Read as many bytes as the source currently offers into `buf`.
    pub fn read(&mut self, buf: &mut [u8]) -> io::Result<usize>
    where
        <R as TrBuffTryRead>::Err: core::error::Error,
    {
        let mut c = 0usize;
        let buf_len = buf.len();
        loop {
            if c >= buf_len || self.cancel_.is_cancelled() {
                return Result::Ok(c);
            }
            // 「最多再要 `buf_len - c` 个」。注意新版 `abs_buff` 里
            // `Demand::less_than(n)` 的语义是**严格小于 n**（旧版是「至多 n 个」，
            // 含端点），若照搬旧写法，剩余 1 个字节时会构造出 `{0}` 这个无法推进
            // 任何数据的请求，让循环空转；`no_more_than` 才是与旧版 `less_than`
            // 等价的「至多 n 个」。下限交给段实现自行判定（源为空时会返回
            // `Drained` 错误，由下面的错误分支处理）。
            let demand = Demand::no_more_than(buf_len - c);
            // `may_cancel_with` 把借用的异步操作转成可取消 future，其输出类型是
            // 具体的 `SomeOf<SegmRef, Err>`（`TrBuffRead` 的 `ReadAsync` 只是
            // `TrMayCancel`，直接 `.into_future()` 的输出是无法归一化的投影类型）。
            let read_fut = self
                .buff_r_
                .read_async(&demand)
                .may_cancel_with(self.cancel_.child_token())
                .into_future();
            // 用**本地作用域**驱动，而不是 `block_in_place`：后者在 `LocalSet` 的调用栈
            // 里会被 tokio 直接拒绝，在 current_thread 运行时里同样不可用。
            let mut r_res = crate::block_on_::block_on_local_(read_fut);
            if let Option::Some(segm) = r_res.as_mut().pick_left() {
                let before = c;
                // `first_segm_ref` 每次交出当前物理段。跨末端时这个循环会在
                // 同一次 `read_async` 内依次搬完两段，与旧的 `move_items_to`
                // 行为一致；`manual.commit` 负责按实际复制量推进段内偏移。
                while c < buf_len {
                    let Option::Some(child) = segm.first_segm_ref() else {
                        break;
                    };
                    // `u8: Copy`，因此这里用的是安全的 `commit`：`Deref` 给出
                    // 已初始化的 `&[u8]`，直接复制进调用方的 `buf` 即可，不必
                    // 再把 `&mut [u8]` 用 unsafe 重解释成 `MaybeUninit` 切片。
                    let manual = child.into_manual_commit();
                    let n = core::cmp::min(manual.len(), buf_len - c);
                    buf[c..c + n].copy_from_slice(&manual[..n]);
                    let advanced = match manual.commit(n) {
                        Result::Ok(advanced) => advanced,
                        // `n` 已被 `manual.len()` 钳制，提交必然在界内。
                        Result::Err(_) => {
                            unreachable!("commit length is clamped to the segment length")
                        }
                    };
                    // drop 推进父段 offset；父段 drop 时再提交给源。
                    drop(advanced);
                    c += n;
                }
                if c == before {
                    // 借到的段为空：当前没有可搬的数据，让调用方稍后重试。
                    return Result::Ok(c);
                }
            }
            if let Option::Some(err) = r_res.pick_right() {
                // `Closing` 的定义就是「已无数据且读端已关闭」——正是 `io::Read`
                // 眼里的 EOF。这里不去问 `TrConsumerState`：那不在 `abs_smux` 的
                // 契约里（`TrChannelRx` 只承诺 `TrBuffRead`），要求它等于把所有合法
                // 的复用实现排除在外。
                if err.err_tag() == ReadErrTag::Closing {
                    return Result::Ok(c);
                }
                // 其它错误按 std 惯例延后：已经读到的先交出去，错误留给下一次调用。
                if c > 0 {
                    return Result::Ok(c);
                }
                let err = io::Error::other(err.to_string());
                return Result::Err(err);
            }
        }
    }
}

impl<'a, R> AsStdRead<'a, R, NonCancellableToken>
where
    R: TrBuffRead<u8>,
{
    pub fn uncancellable(r: &'a mut R) -> Self {
        Self::new(r, NonCancellableToken::new())
    }
}

impl<'a, R, C> io::Read for AsStdRead<'a, R, C>
where
    R: TrBuffRead<u8>,
    C: TrCancellationToken,
{
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        AsStdRead::read(self, buf)
    }
}
