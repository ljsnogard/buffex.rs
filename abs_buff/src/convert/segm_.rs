use core::borrow::BorrowMut;

use crate::buffer::{TrSegmMut, TrSegmRef};

/// 把 `self` 转换为一个读段 [`TrSegmRef`]。
///
/// 本 trait 是 [`TrSegmMut::move_items_from`] 源参数的类型入口：既接受已经实现
/// [`TrSegmRef`] 的段（下面的反射实现），也接受本 crate 直接适配的切片引用：
///
/// - `&'a [T]`（`T: Copy`）；
/// - `&'a mut [T]`（`T: Copy`）；
/// - `&'a [MaybeUninit<T>]`（调用方保证元素已初始化）。
///
/// 切片段按值拥有切片引用，消费进度只记录在段自身，不回写调用方的引用。
///
/// # `&[MaybeUninit<T>]` 的约定
///
/// `MaybeUninit<T>` 只描述存储布局，不保证初始化状态；本实现遵循
/// [`MaybeUninit::assume_init_read`] 的契约，把“元素已初始化、且每个槽位只搬出
/// 一次”的判断交给持有 `&[MaybeUninit<T>]` 的调用方。`MaybeUninit<T>` 自身不会
/// drop 内部值，搬出后的 drop 责任由目标端接管。
///
/// 直接调用 `into_segm_ref()` 时，`&[MaybeUninit<T>]` 也可能匹配 `&[T]`（取
/// `T = MaybeUninit<U>`）的实现，需要 turbofish 指定元素类型，例如
/// `IntoSegmRef::<u8>::into_segm_ref(slots)`；作为
/// [`TrSegmMut::move_items_from`] 的参数使用时，元素类型由目标段决定，无需标注。
///
/// [`MaybeUninit::assume_init_read`]: core::mem::MaybeUninit::assume_init_read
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
    type Segm: TrSegmRef<'a, T>;
    type Into: BorrowMut<Self::Segm>;

    fn into_segm_ref(self) -> Self::Into;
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
    type Segm: TrSegmMut<'a, T>;
    type Into: BorrowMut<Self::Segm>;

    fn into_segm_mut(self) -> Self::Into;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// Fundamental implement (refective)
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<'a, S, T> IntoSegmRef<'a, T> for &'a mut S
where
    S: TrSegmRef<'a, T>,
{
    type Segm = S;
    type Into = &'a mut S;

    fn into_segm_ref(self) -> Self::Into {
        self
    }
}

impl<'a, S, T> IntoSegmMut<'a, T> for &'a mut S
where
    S: TrSegmMut<'a, T>,
{
    type Segm = S;
    type Into = &'a mut S;

    fn into_segm_mut(self) -> Self::Into {
        self
    }
}
