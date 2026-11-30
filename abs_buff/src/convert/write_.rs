use core::borrow::BorrowMut;

use crate::writer_::{TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite};

/// 把「同步写来源」适配成 [`TrBuffTryWrite`] 设备。
///
/// 设备自身通过 [`TrBuffTryWrite`] 的 super trait 关系强制实现本 trait
/// （`IntoBuff = Self`）；来源类型则显式实现本 trait，返回
/// [`SliceBuffWrite`](crate::SliceBuffWrite) 之类的包装设备。
///
/// 设备侧的自反实现可以用
/// [`impl_into_buff_write`](crate::impl_into_buff_write) 宏生成。
///
/// # Examples
///
/// ```text
/// impl_into_buff_write!(MyWriter);
/// ```
pub trait IntoBuffTryWrite<T = u8> {
    type Buff: TrBuffTryWrite<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_try_write(self) -> Self::Into;
}

/// 把「异步写来源」适配成 [`TrBuffWrite`] 设备。
///
/// [`TrBuffWrite`] 的每个实现者都必须同时实现本 trait 并令 `IntoBuff = Self`，
/// 因此设备可以直接出现在 `impl IntoBuffWrite` 参数位置。
///
/// # Examples
///
/// ```text
/// fn consume(buff: impl IntoBuffWrite<u8>) {
///     let mut buff = buff.into_buff_write();
///     // ...
/// }
///
/// consume(&mut storage[..]); // &mut [u8] 来源
/// ```
pub trait IntoBuffWrite<T = u8> {
    type Buff: TrBuffWrite<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_write(self) -> Self::Into;
}

/// 把「同步刷新来源」适配成 [`TrBuffTryFlush`] 设备。
///
/// 设备自身通过 [`TrBuffTryFlush`] 的 super trait 关系强制实现本 trait
/// （`IntoBuff = Self`）。设备侧的自反实现可以用
/// [`impl_into_buff_flush`](crate::impl_into_buff_flush) 宏生成。
///
/// # Examples
///
/// ```text
/// impl_into_buff_flush!(MyWriter);
/// ```
pub trait IntoBuffTryFlush<T = u8> {
    type Buff: TrBuffTryFlush<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_try_flush(self) -> Self::Into;
}

/// 把「异步刷新来源」适配成 [`TrBuffFlush`] 设备。
///
/// [`TrBuffFlush`] 的每个实现者都必须同时实现本 trait 并令 `IntoBuff = Self`，
/// 因此设备可以直接出现在 `impl IntoBuffFlush` 参数位置。
///
/// # Examples
///
/// ```text
/// fn consume(buff: impl IntoBuffFlush<u8>) {
///     let mut buff = buff.into_buff_flush();
///     // ...
/// }
/// ```
pub trait IntoBuffFlush<T = u8> {
    type Buff: TrBuffFlush<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_flush(self) -> Self::Into;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<B, T> IntoBuffTryWrite<T> for &mut B
where
    B: TrBuffTryWrite<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_try_write(self) -> Self::Into {
        self
    }
}

impl<B, T> IntoBuffWrite<T> for &mut B
where
    B: TrBuffWrite<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_write(self) -> Self::Into {
        self
    }
}

impl<B, T> IntoBuffTryFlush<T> for &mut B
where
    B: TrBuffTryFlush<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_try_flush(self) -> Self::Into {
        self
    }
}

impl<B, T> IntoBuffFlush<T> for &mut B
where
    B: TrBuffFlush<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_flush(self) -> Self::Into {
        self
    }
}
