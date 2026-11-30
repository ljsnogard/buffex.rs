use core::borrow::BorrowMut;

use crate::reader_::{TrBuffRead, TrBuffTryRead};

/// 把「同步读来源」适配成 [`TrBuffTryRead`] 设备。
///
/// 设备自身通过 [`TrBuffTryRead`] 的 super trait 关系强制实现本 trait
/// （`IntoBuff = Self`）；`&[T]`、`&str` 等来源类型则显式实现本 trait，
/// 返回 [`SliceBuffRead`](crate::SliceBuffRead) 之类的包装设备。
///
/// 设备侧的自反实现可以用
/// [`impl_into_buff_read`](crate::impl_into_buff_read) 宏生成，避免手写
/// 模板代码。
///
/// # Examples
///
/// ```text
/// // 设备：一行宏补齐 IntoBuffTryRead + IntoBuffRead
/// impl_into_buff_read!(MyReader);
///
/// // 来源：&str 转成按字节读取的 SliceBuffRead
/// fn consume(buff: impl IntoBuffRead<u8>) {
///     let mut buff = buff.into_buff_read();
///     // ...
/// }
/// consume("hello");
/// ```
pub trait IntoBuffTryRead<T = u8> {
    type Buff: TrBuffTryRead<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_try_read(self) -> Self::Into;
}

/// 把「异步读来源」适配成 [`TrBuffRead`] 设备。
///
/// [`TrBuffRead`] 的每个实现者都必须同时实现本 trait 并令 `IntoBuff = Self`，
/// 因此设备可以直接出现在 `impl IntoBuffRead` 参数位置。来源类型（如 `&str`）
/// 则可以把本 trait 实现为「转换成某个包装设备」。
///
/// # Examples
///
/// ```text
/// fn consume(buff: impl IntoBuffRead<u8>) {
///     let mut buff = buff.into_buff_read();
///     // ...
/// }
///
/// consume("hello");            // &str 来源
/// consume(&b"hello"[..]);      // &[u8] 来源
/// consume(SliceBuffRead::new(b"hello")); // 设备自身
/// ```
pub trait IntoBuffRead<T = u8> {
    type Buff: TrBuffRead<T>;
    type Into: BorrowMut<Self::Buff>;

    fn into_buff_read(self) -> Self::Into;
}

impl<B, T> IntoBuffTryRead<T> for &mut B
where
    B: TrBuffTryRead<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_try_read(self) -> Self::Into {
        self
    }
}

impl<B, T> IntoBuffRead<T> for &mut B
where
    B: TrBuffRead<T>,
{
    type Buff = B;
    type Into = Self;

    fn into_buff_read(self) -> Self::Into {
        self
    }
}
