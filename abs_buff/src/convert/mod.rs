//! 面向数据搬移与 IO 适配的转换 trait。
//!
//! - [`IntoBuffTryRead`] / [`IntoBuffRead`] / [`IntoBuffTryWrite`] /
//!   [`IntoBuffWrite`] / [`IntoBuffTryFlush`] / [`IntoBuffFlush`]：把具体类型
//!   适配成缓冲读写/刷新 trait。`&[T]` / `&mut [T]` 不直接实现 `TrBuff*`，
//!   而是实现这些转换，返回 [`SliceBuffRead`](crate::SliceBuffRead) /
//!   [`SliceBuffWrite`](crate::SliceBuffWrite) 包装类型；
//!
//! 注意：`&[T]` / `&mut [T]` 的 `IntoBuff*` 实现与「所有 `B: TrBuffRead`
//! 自动获得 `IntoBuffRead`」的 blanket impl 在 coherence 上不能共存。因此
//! 本 crate 不再提供后者：需要 reflexive 转换的类型应显式实现
//! `IntoBuff*`（切片包装类型已经实现）；
//! - [`IntoSegmRef`] / [`IntoSegmMut`]：把容器或已有段转换为
//!   [`TrSegmRef`](crate::buffer::TrSegmRef) /
//!   [`TrSegmMut`](crate::buffer::TrSegmMut)，供
//!   [`TrSegmRef::move_items_to`](crate::buffer::TrSegmRef::move_items_to) /
//!   [`TrSegmMut::move_items_from`](crate::buffer::TrSegmMut::move_items_from)
//!   使用。
//!
//! 切片引用的段适配实现在 crate 内部的 `slice_impl_` 模块中，具体支持：
//!
//! - [`IntoSegmRef`]：`&[T]`、`&mut [T]`（`T: Copy`）、`&[MaybeUninit<T>]`
//!   （调用方保证已初始化）；
//! - [`IntoSegmMut`]：`&mut [MaybeUninit<T>]`、`&mut [T]`（`T: Copy`）。

mod read_;
mod write_;
mod segm_;

pub use read_::{IntoBuffRead, IntoBuffTryRead};
pub use segm_::{IntoSegmMut, IntoSegmRef};
pub use write_::{IntoBuffFlush, IntoBuffTryFlush, IntoBuffTryWrite, IntoBuffWrite};
