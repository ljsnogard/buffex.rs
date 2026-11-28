//! 面向数据搬移与 IO 适配的转换 trait。
//!
//! - [`IntoBuffTryRead`] / [`IntoBuffRead`] / [`IntoBuffTryWrite`] /
//!   [`IntoBuffWrite`] / [`IntoBuffTryFlush`] / [`IntoBuffFlush`]：把具体类型
//!   适配成缓冲读写/刷新 trait。`&[T]` / `&mut [T]` 已直接实现
//!   `TrBuffRead` / `TrBuffWrite` 等切片设备 trait，因此也会经 blanket impl
//!   自动获得这些 `IntoBuff*` 转换；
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
