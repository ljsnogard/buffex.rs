//! PEBB 可存储元素契约。

/// 可按位存入 PEBB 页、并在冷页路径安全重解释为 `[T]` 的元素类型。
///
/// PEBB 的 hot 路径按页内存保存 `T`，冷页路径则把 hibernator 返回的字节重新
/// 解释成 `[T]`。因此实现者必须保证按位复制不会破坏值语义或内存安全。
///
/// # Safety
///
/// 实现者必须保证以下性质（缺一不可）：
///
/// - `T` 的所有 `size_of::<T>()` 字节组合都是合法值（例如 `bool`、`char`、
///   `NonZero*` 和带有限定枚举判别值的类型不满足）；
/// - `T` 不包含 padding 或未初始化字节；
/// - `T` 不包含指针、引用、`Rc`/`Arc` 等拥有所有权的数据；
/// - `T` 是 `Copy + 'static`，不依赖 `Drop` 或借用生命周期；
/// - 按位复制得到的 `T` 与原值具有相同的语义。
///
/// 不满足这些条件时，把 hibernator 返回的字节重解释为 `[T]` 可能产生未定义行为。
///
/// # Examples
///
/// ```
/// use pebb_mq::PebbItem;
///
/// #[repr(C)]
/// #[derive(Clone, Copy)]
/// struct Pixel(u32);
///
/// // SAFETY: Pixel 只包含一个 u32，没有 padding，任意位模式都是合法值，且可按位复制。
/// unsafe impl PebbItem for Pixel {}
/// ```
pub unsafe trait PebbItem: Copy + 'static {}

macro_rules! impl_pebb_item_ {
    ($($ty:ty),+ $(,)?) => {
        $(
            // SAFETY: 基本标量类型没有 padding、没有 Drop/指针，任意位模式合法。
            unsafe impl PebbItem for $ty {}
        )+
    };
}

impl_pebb_item_!(
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64,
    ()
);

// SAFETY: 数组的元素没有 padding 且任意位模式合法时，数组同样没有 padding
// 且任意位模式合法；`Copy + 'static` 由元素类型保证。
unsafe impl<T: PebbItem, const N: usize> PebbItem for [T; N] {}
