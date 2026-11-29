//! 面向数据搬移与 IO 适配的转换 trait。
//!
//! - [`IntoBuffTryRead`] / [`IntoBuffRead`] / [`IntoBuffTryWrite`] /
//!   [`IntoBuffWrite`] / [`IntoBuffTryFlush`] / [`IntoBuffFlush`]：把具体类型
//!   适配成缓冲读写/刷新 trait。设备自身通过 `TrBuff*` 的 super trait 关系
//!   强制实现对应的「自反」转换（`IntoBuff = Self`）；`&[T]` / `&mut [T]` /
//!   `&str` 等来源类型则实现这些转换，返回
//!   [`SliceBuffRead`](crate::SliceBuffRead) /
//!   [`SliceBuffWrite`](crate::SliceBuffWrite) 包装类型；
//! - 设备的自反实现可以用
//!   [`impl_into_buff_read`](crate::impl_into_buff_read) /
//!   [`impl_into_buff_write`](crate::impl_into_buff_write) /
//!   [`impl_into_buff_flush`](crate::impl_into_buff_flush) /
//!   [`impl_into_buff_all`](crate::impl_into_buff_all) 宏生成，避免手写模板代码；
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

mod macros_;
mod read_;
mod segm_;
mod write_;

pub use read_::{IntoBuffRead, IntoBuffTryRead};
pub use segm_::{IntoSegmMut, IntoSegmRef};
pub use write_::{IntoBuffFlush, IntoBuffTryFlush, IntoBuffTryWrite, IntoBuffWrite};
