//! PEBB 可存储元素契约。

/// 默认内存 codec 的按位存储契约。
///
/// `Pebb<T>` 本身只要求 `T: Clone`；默认的 [`MemoryEncoder`] / [`MemoryDecoder`]
/// 会把 `T` 的原始内存字节写进/读出 hibernator，因此只在 `T: PebbItem` 时实现。
/// `PebbItem` 不是 `Pebb<T>` 或 `TrHibernator<T>` 的通用约束，只用于默认内存
/// codec 的按位安全准入；自定义 encoder/decoder 可以在任意 `T: Clone` 上工作。
/// 实现者必须保证按位复制不会破坏值语义或内存安全。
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
/// 不满足这些条件时，使用默认内存 codec 把字节重解释为 `T` 可能产生未定义行为。
/// 自定义 encoder/decoder 不受该契约约束。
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
