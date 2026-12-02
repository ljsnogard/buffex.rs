//! 缓冲段的抽象。
//!
//! 本模块提供三类能力：
//!
//! - [`TrSegmView`]：只读视图，用 [`TrSegmView::iter_slices`] 逐段观察数据，
//!   不改变任何消费进度；
//! - [`SegmRef`] / [`SegmMut`]：单段连续缓冲的读段 / 写段，drop 时通过
//!   [`TrReclaim::reclaim`] 上报累计消费量；
//! - [`ManualCommitSegmRef`] / [`ManualCommitSegmMut`]：把段内连续切片直接
//!   暴露给外部接口，并按接口返回的实际处理量手动提交。`ManualCommitSegmRef`
//!   在 `T: Copy` 时提供安全的 [`commit`](ManualCommitSegmRef::commit)，其余
//!   情况（包括所有 `ManualCommitSegmMut`）使用
//!   [`commit_unchecked`](ManualCommitSegmMut::commit_unchecked) 并承担相应的
//!   `unsafe` 契约。
//!
//! 需要「只观察、不消费」时用 [`TrSegmView`]；需要把切片交给外部 API，并由
//! 外部 API 的实际处理量决定消费量时，用 `ManualCommit*` 包装。两者的详细
//! 差异见 [`ManualCommitSegmRef`] 与 [`ManualCommitSegmMut`] 的文档。

mod state_;
mod segm_;

pub use state_::{TrConsumerState, TrProducerState};
pub use segm_::{
    ManualCommitSegmMut, ManualCommitSegmRef,
    SegmMut, SegmReclaim, SegmRef,
    SegmRefOutputAsync, SegmMutInputAsync,
    TrSegmMut, TrSegmRef, TrSegmView, TrReclaim,
};
