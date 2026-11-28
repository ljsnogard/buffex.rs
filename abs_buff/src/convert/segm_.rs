use crate::buffer::{TrSegmMut, TrSegmRef};

/// 把 `self` 转换为一个读段 [`TrSegmRef`]。
///
/// 本 trait 是 [`TrSegmMut::move_items_from`] 源参数的类型入口：既接受已经实现
/// [`TrSegmRef`] 的段（下面的反射实现），也接受本 crate 直接适配的切片引用：
///
/// - `&'a [T]`（`T: Copy`）；
/// - `&'a mut [T]`（`T: Copy`）。
///
/// 切片段按值拥有切片引用，消费进度只记录在段自身，不回写调用方的引用。
///
/// # 关于 `&[MaybeUninit<T>]`
///
/// 读段承诺产出**已初始化**的 `T`；`&[MaybeUninit<T>]` 无法在类型层面证明元素
/// 已初始化，因此这里不为它实现 `IntoSegmRef<T>`。若确实要把 `MaybeUninit`
/// 缓冲中的槽位按位搬运，请先确保已初始化并转成 `&[T]`，或使用显式 `unsafe`
/// 的底层 API [`crate::buffer::SegmMut::move_items_from_buff`]。
///
/// # Examples
///
/// ```
/// use abs_buff::{
///     convert::IntoSegmRef,
///     buffer::TrSegmView,
/// };
///
/// let source: &[u8] = b"abc";
/// let mut segm = source.into_segm_ref();
/// assert_eq!(segm.least_count(), 3);
/// ```
pub trait IntoSegmRef<'a, T = u8> {
    type IntoSegmRef: TrSegmRef<'a, T>;

    fn into_segm_ref(self) -> Self::IntoSegmRef;
}

/// 把 `self` 转换为一个写段 [`TrSegmMut`]。
///
/// 本 trait 是 [`TrSegmMut::move_items_from`] 目标参数的类型入口：既接受已经实现
/// [`TrSegmMut`] 的段（下面的反射实现），也接受本 crate 直接适配的切片引用：
///
/// - `&'a mut [MaybeUninit<T>]`；
/// - `&'a mut [T]`（`T: Copy`）。
///
/// 切片段按值拥有切片引用，消费进度只记录在段自身，不回写调用方的引用。
///
/// # 类型推断提示
///
/// 对 `&mut [MaybeUninit<T>]` 直接调用 [`IntoSegmMut::into_segm_mut`] 时，
/// 编译器可能把元素类型推断成 `MaybeUninit<T>`：`MaybeUninit<T>: Copy` 时它
/// 同样匹配 `&mut [T]` 的实现。此时请用 turbofish 指定元素类型，如
/// `IntoSegmMut::<u8>::into_segm_mut(&mut slots[..])`。作为
/// [`TrSegmRef::move_items_to`] 的参数使用时，元素类型由源段决定，无需标注。
///
/// # Examples
///
/// ```
/// use core::mem::MaybeUninit;
///
/// use abs_buff::{
///     buffer::TrSegmView,
///     convert::IntoSegmMut,
/// };
///
/// let mut slots = [MaybeUninit::<u8>::uninit(); 2];
/// let mut segm = IntoSegmMut::<u8>::into_segm_mut(&mut slots[..]);
/// assert_eq!(segm.least_count(), 2);
/// ```
pub trait IntoSegmMut<'a, T = u8> {
    type IntoSegmMut: TrSegmMut<'a, T>;

    fn into_segm_mut(self) -> Self::IntoSegmMut;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// Fundamental implement (refective)
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<'a, S, T> IntoSegmRef<'a, T> for S
where
    S: TrSegmRef<'a, T>,
{
    type IntoSegmRef = Self;

    fn into_segm_ref(self) -> Self::IntoSegmRef {
        self
    }
}

impl<'a, S, T> IntoSegmMut<'a, T> for S
where
    S: TrSegmMut<'a, T>,
{
    type IntoSegmMut = Self;

    fn into_segm_mut(self) -> Self::IntoSegmMut {
        self
    }
}
