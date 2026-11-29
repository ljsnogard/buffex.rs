//! 为缓冲设备批量生成「自反」转换实现的宏。
//!
//! 这些宏只适用于**设备自身**（即设备把它自己作为 `IntoBuff` 返回）。若某个
//! 来源类型需要转换成另一种设备（例如 `&str` 转换成 [`SliceBuffRead`]），应
//! 手写对应的 `IntoBuff*` 实现，而不是套用本模块的宏。
//!
//! [`SliceBuffRead`]: crate::SliceBuffRead

// 仅用于让 rustdoc 解析本文档中的内联链接，宏展开本身使用 `$crate` 路径。
#[allow(unused_imports)]
use crate::convert::{
    IntoBuffFlush, IntoBuffRead, IntoBuffTryFlush, IntoBuffTryRead, IntoBuffTryWrite,
    IntoBuffWrite,
};

/// 为设备实现 [`IntoBuffTryRead`] 与 [`IntoBuffRead`]。
///
/// 语法：
///
/// ```text
/// impl_into_buff_read!(类型);                          // 元素类型默认 u8，无泛型
/// impl_into_buff_read!(类型 where 约束);                // 元素类型默认 u8，带 where
/// impl_into_buff_read!([泛型参数] 类型);                // 元素类型默认 u8
/// impl_into_buff_read!([泛型参数] 类型, 元素类型);       // 显式元素类型
/// impl_into_buff_read!([泛型参数] 类型, 元素类型 where 约束);
/// ```
///
/// 元素类型指 `TrBuffRead<T>` 里的 `T`，省缺时为 `u8`。`where` 子句必须与
/// 设备自身的 `TrBuffRead` 实现保持一致，否则生成的 `impl` 无法证明
/// `Self: TrBuffRead<T>`。
///
/// # Examples
///
/// ```text
/// // 无泛型、元素类型 u8
/// impl_into_buff_read!(IrohReader);
///
/// // 泛型设备，元素类型由 `T` 指定
/// impl_into_buff_read!([B, T] Ring<B, T>, T where B: BorrowMut<[MaybeUninit<T>]>);
/// ```
#[macro_export]
macro_rules! impl_into_buff_read {
    // 显式元素类型，带 where
    ([$($gen:tt)*] $device:ty, $item:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryRead<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffRead<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 显式元素类型，无 where
    ([$($gen:tt)*] $device:ty, $item:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryRead<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffRead<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，带 where
    ([$($gen:tt)*] $device:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryRead for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffRead for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，无 where
    ([$($gen:tt)*] $device:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryRead for $device {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffRead for $device {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、带 where
    ($device:ty, $item:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryRead<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffRead<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、无 where
    ($device:ty, $item:ty) => {
        impl $crate::convert::IntoBuffTryRead<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffRead<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、带 where
    ($device:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryRead for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffRead for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、无 where
    ($device:ty) => {
        impl $crate::convert::IntoBuffTryRead for $device {
            type IntoBuff = Self;

            fn into_buff_try_read(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffRead for $device {
            type IntoBuff = Self;

            fn into_buff_read(self) -> Self::IntoBuff {
                self
            }
        }
    };
}

/// 为设备实现 [`IntoBuffTryWrite`] 与 [`IntoBuffWrite`]。
///
/// 语法与 [`impl_into_buff_read`] 相同：
///
/// ```text
/// impl_into_buff_write!(类型);
/// impl_into_buff_write!(类型 where 约束);
/// impl_into_buff_write!([泛型参数] 类型);
/// impl_into_buff_write!([泛型参数] 类型, 元素类型);
/// impl_into_buff_write!([泛型参数] 类型, 元素类型 where 约束);
/// ```
///
/// # Examples
///
/// ```text
/// // 无泛型、元素类型 u8
/// impl_into_buff_write!(IrohWriter);
///
/// // 泛型设备，元素类型由 `T` 指定
/// impl_into_buff_write!([W, C, S] BuffWrite<W, C, S>, u8
///     where W: AsyncWrite + Unpin, C: TrAllocConfig,
///           S: Borrow<Ring<RingBufOf<C>, u8>>);
/// ```
#[macro_export]
macro_rules! impl_into_buff_write {
    // 显式元素类型，带 where
    ([$($gen:tt)*] $device:ty, $item:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryWrite<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffWrite<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 显式元素类型，无 where
    ([$($gen:tt)*] $device:ty, $item:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryWrite<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffWrite<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，带 where
    ([$($gen:tt)*] $device:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryWrite for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffWrite for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，无 where
    ([$($gen:tt)*] $device:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryWrite for $device {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffWrite for $device {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、带 where
    ($device:ty, $item:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryWrite<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffWrite<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、无 where
    ($device:ty, $item:ty) => {
        impl $crate::convert::IntoBuffTryWrite<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffWrite<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、带 where
    ($device:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryWrite for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffWrite for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、无 where
    ($device:ty) => {
        impl $crate::convert::IntoBuffTryWrite for $device {
            type IntoBuff = Self;

            fn into_buff_try_write(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffWrite for $device {
            type IntoBuff = Self;

            fn into_buff_write(self) -> Self::IntoBuff {
                self
            }
        }
    };
}

/// 为设备实现 [`IntoBuffTryFlush`] 与 [`IntoBuffFlush`]。
///
/// 语法与 [`impl_into_buff_read`] 相同。注意设备的 `TrBuffFlush` 实现还要求
/// 它满足 `TrBuffWrite` / `TrBuffTryFlush` 的 super trait，因此通常还要
/// 同时调用 [`impl_into_buff_write`]。
///
/// # Examples
///
/// ```text
/// impl_into_buff_flush!([W, C, S] BuffWrite<W, C, S>, u8
///     where W: AsyncWrite + Unpin, C: TrAllocConfig,
///           S: Borrow<Ring<RingBufOf<C>, u8>>);
/// ```
#[macro_export]
macro_rules! impl_into_buff_flush {
    // 显式元素类型，带 where
    ([$($gen:tt)*] $device:ty, $item:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryFlush<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffFlush<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 显式元素类型，无 where
    ([$($gen:tt)*] $device:ty, $item:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryFlush<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffFlush<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，带 where
    ([$($gen:tt)*] $device:ty where $($wh:tt)+) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryFlush for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffFlush for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 默认元素类型 u8，无 where
    ([$($gen:tt)*] $device:ty) => {
        impl<$($gen)*> $crate::convert::IntoBuffTryFlush for $device {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl<$($gen)*> $crate::convert::IntoBuffFlush for $device {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、带 where
    ($device:ty, $item:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryFlush<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffFlush<$item> for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、显式元素类型、无 where
    ($device:ty, $item:ty) => {
        impl $crate::convert::IntoBuffTryFlush<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffFlush<$item> for $device {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、带 where
    ($device:ty where $($wh:tt)+) => {
        impl $crate::convert::IntoBuffTryFlush for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffFlush for $device
        where
            $($wh)+
        {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
    // 无泛型、默认 u8、无 where
    ($device:ty) => {
        impl $crate::convert::IntoBuffTryFlush for $device {
            type IntoBuff = Self;

            fn into_buff_try_flush(self) -> Self::IntoBuff {
                self
            }
        }

        impl $crate::convert::IntoBuffFlush for $device {
            type IntoBuff = Self;

            fn into_buff_flush(self) -> Self::IntoBuff {
                self
            }
        }
    };
}

/// 一次性为「完整设备」生成读、写、刷新三组自反转换实现。
///
/// 等价于依次调用 [`impl_into_buff_read`] / [`impl_into_buff_write`] /
/// [`impl_into_buff_flush`]。只对同时实现了 `TrBuffRead`、`TrBuffWrite` 与
/// `TrBuffFlush` 的类型使用。
///
/// # Examples
///
/// ```text
/// impl_into_buff_all!([B, T] Ring<B, T>, T where B: BorrowMut<[MaybeUninit<T>]>);
/// ```
#[macro_export]
macro_rules! impl_into_buff_all {
    ($($t:tt)*) => {
        $crate::impl_into_buff_read!($($t)*);
        $crate::impl_into_buff_write!($($t)*);
        $crate::impl_into_buff_flush!($($t)*);
    };
}
