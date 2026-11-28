use core::{
    future::Future,
    mem::MaybeUninit,
    pin::Pin,
    slice,
    task::{Context, Poll},
};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;

use crate::{
    Demand,
    buffer::{
        SegmMut, SegmReclaim, SegmRef,
        TrSegmMut, TrSegmRef, TrSegmView,
    },
    convert::{IntoSegmMut, IntoSegmRef},
};

/// 一个「立即就绪」的 future，产出 [`SomeOf<S, E>`]。
///
/// 本类型作为**公开工具**提供给实现者：任何自定义 `TrInput` / `TrOutput`
/// 都可以在同步就绪的场合把它当作 `ReadAsync<'f>` / `WriteAsync<'f>` 的具体
/// 类型，而不必自己再写一个 `Future`。
///
/// # Panics
///
/// [`Future::poll`] 在同一个实例上第二次被调用时会 panic：它只承载「一次就绪
/// 结果」，被 poll 一次后内部值已被取走。正常使用（`await` 一次）不会触发。
pub struct ReadySegm<S, E>(Option<SomeOf<S, E>>);

impl<S, E> ReadySegm<S, E> {
    /// 用一个已经就绪的结果构造本 future。
    ///
    /// # Examples
    ///
    /// ```
    /// use abs_buff::{ReadySegm, x_deps::anylr::SomeOf};
    ///
    /// let ready: ReadySegm<usize, ()> = ReadySegm::new(SomeOf::new_left(3usize));
    /// ```
    pub fn new(value: SomeOf<S, E>) -> Self {
        ReadySegm(Option::Some(value))
    }
}

impl<S, E> Future for ReadySegm<S, E> {
    type Output = SomeOf<S, E>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        Poll::Ready(this.0.take().expect("a ready future must be polled once"))
    }
}

impl<'a, S, E> TrMayCancel<'a> for ReadySegm<S, E>
where
    S: 'a,
    E: 'a,
{
    type MayCancelFuture<'f, C> = ReadySegm<S, E>
    where
        'f: 'a,
        Self: 'f,
        C: 'f + TrCancellationToken;

    type MayCancelOutput = SomeOf<S, E>;

    fn may_cancel_with<C>(self, _: C) -> Self::MayCancelFuture<'a, C>
    where
        C: 'a + TrCancellationToken,
    {
        self
    }
}

// ---------------------------------------------------------------------------
// 按值借入切片的段类型
//
// `SliceSegmRef` / `SliceSegmMut` 按值**拥有**切片引用：消费进度只记录在段
// 自身的 `offset_` 上，段结束即结束，不回写调用方的引用。这正好适配
// `IntoSegmRef` / `IntoSegmMut` 的“按值转换”语义。
// ---------------------------------------------------------------------------

/// 拥有一个只读切片引用的读段。
///
/// 由 `&[T]`、`&mut [T]`（`T: Copy`）或 `&[MaybeUninit<T>]`（由调用方保证
/// 已初始化）经 [`IntoSegmRef`] 转换而来。消费进度记录在段自身，不会回写
/// 调用方的切片引用。
///
/// # Examples
///
/// ```
/// use abs_buff::{
///     Demand,
///     buffer::{TrSegmRef, TrSegmView},
///     convert::IntoSegmRef,
/// };
///
/// let data: &[u8] = b"abc";
/// let mut segm = data.into_segm_ref();
/// assert_eq!(segm.least_count(), 3);
/// let mut child = segm.take_segm_ref(&Demand::no_more_than(2)).unwrap();
/// assert_eq!(child.least_count(), 2);
/// ```
pub struct SliceSegmRef<'a, T> {
    source_: &'a [T],
    offset_: usize,
}

impl<'a, T> SliceSegmRef<'a, T> {
    fn new_(source: &'a [T]) -> Self {
        SliceSegmRef {
            source_: source,
            offset_: 0,
        }
    }
}

impl<'a, T> TrSegmView for SliceSegmRef<'a, T> {
    type SlicesIter<'f> = Option<&'f [T]> where Self: 'f, T: 'f;
    type Item = T;

    #[inline]
    fn is_empty(&self) -> bool {
        self.offset_ >= self.source_.len()
    }

    #[inline]
    fn least_count(&self) -> usize {
        self.source_.len() - self.offset_
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let data = &self.source_[self.offset_..];
        if data.is_empty() {
            Option::None
        } else {
            Option::Some(data)
        }
    }
}

impl<'a, T> TrSegmRef<'a, T> for SliceSegmRef<'a, T> {
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmRef<'f> = Option<SegmRef<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmRef<'f> {
        let c = self.least_count();
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let data = &self.source_[self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmRef::new(data, reclaim))
    }

    fn as_segm_ref<'f>(&'f mut self) -> SegmRef<'f, T, Self::Reclaim<'f>> {
        let data = &self.source_[self.offset_..];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        SegmRef::new(data, reclaim)
    }
}

/// 拥有一个可写 `MaybeUninit` 切片引用的写段。
///
/// 由 `&mut [MaybeUninit<T>]` 或 `&mut [T]`（`T: Copy`）经 [`IntoSegmMut`]
/// 转换而来。消费进度记录在段自身，不会回写调用方的切片引用。
///
/// # Examples
///
/// ```
/// use core::mem::MaybeUninit;
///
/// use abs_buff::{
///     Demand,
///     buffer::{TrSegmMut, TrSegmView},
///     convert::IntoSegmMut,
/// };
///
/// let mut storage = [MaybeUninit::<u8>::uninit(); 2];
/// let mut segm = IntoSegmMut::<u8>::into_segm_mut(storage.as_mut_slice());
/// assert_eq!(segm.least_count(), 2);
/// let child = segm.take_segm_mut(&Demand::no_more_than(1)).unwrap();
/// assert_eq!(child.least_count(), 1);
/// ```
pub struct SliceSegmMut<'a, T> {
    target_: &'a mut [MaybeUninit<T>],
    offset_: usize,
}

impl<'a, T> SliceSegmMut<'a, T> {
    fn new_(target: &'a mut [MaybeUninit<T>]) -> Self {
        SliceSegmMut {
            target_: target,
            offset_: 0,
        }
    }
}

impl<'a, T> TrSegmView for SliceSegmMut<'a, T> {
    type SlicesIter<'f> = Option<&'f [MaybeUninit<T>]>
    where
        Self: 'f,
        T: 'f;
    type Item = MaybeUninit<T>;

    #[inline]
    fn is_empty(&self) -> bool {
        self.offset_ >= self.target_.len()
    }

    #[inline]
    fn least_count(&self) -> usize {
        self.target_.len() - self.offset_
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let data = &self.target_[self.offset_..];
        if data.is_empty() {
            Option::None
        } else {
            Option::Some(data)
        }
    }
}

impl<'a, T> TrSegmMut<'a, T> for SliceSegmMut<'a, T> {
    type Reclaimer<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmMut<'f> = Option<SegmMut<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    fn as_segm_mut<'f>(&'f mut self) -> SegmMut<'f, T, Self::Reclaimer<'f>> {
        let data = &mut self.target_[self.offset_..];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        SegmMut::new(data, reclaim)
    }

    fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmMut<'f> {
        let c = self.least_count();
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let data = &mut self.target_[self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmMut::new(data, reclaim))
    }
}

/// 把 `&[MaybeUninit<T>]` 视为已初始化的 `T` 切片。
///
/// # 安全前提
///
/// `MaybeUninit<T>` 只描述存储布局，不保证初始化状态。调用方必须保证切片中
/// **即将被读取的**元素已经初始化，并且每个已初始化的槽位只被搬出一次；这与
/// [`MaybeUninit::assume_init_read`] 的契约一致。`MaybeUninit<T>` 自身不会
/// drop 其内部值，因此搬出后由目标端接管该值的 drop 责任。
///
/// [`MaybeUninit::assume_init_read`]: core::mem::MaybeUninit::assume_init_read
impl<'a, T> IntoSegmRef<'a, T> for &'a [MaybeUninit<T>] {
    type IntoSegmRef = SliceSegmRef<'a, T>;

    fn into_segm_ref(self) -> Self::IntoSegmRef {
        let len = self.len();
        let ptr = self.as_ptr().cast::<T>();
        // SAFETY:
        // - `MaybeUninit<T>` 与 `T` 具有相同的大小和对齐，指针来自有效切片，
        //   长度不变，故范围有效；
        // - 调用方按 impl 文档保证元素已初始化且只搬出一次。
        let source: &'a [T] = unsafe { slice::from_raw_parts(ptr, len) };
        SliceSegmRef::new_(source)
    }
}

impl<'a, T> IntoSegmRef<'a, T> for &'a [T]
where
    T: Copy,
{
    type IntoSegmRef = SliceSegmRef<'a, T>;

    fn into_segm_ref(self) -> Self::IntoSegmRef {
        SliceSegmRef::new_(self)
    }
}

impl<'a, T> IntoSegmRef<'a, T> for &'a mut [T]
where
    T: Copy,
{
    type IntoSegmRef = SliceSegmRef<'a, T>;

    fn into_segm_ref(self) -> Self::IntoSegmRef {
        let source: &'a [T] = self;
        SliceSegmRef::new_(source)
    }
}

impl<'a, T> IntoSegmMut<'a, T> for &'a mut [MaybeUninit<T>] {
    type IntoSegmMut = SliceSegmMut<'a, T>;

    fn into_segm_mut(self) -> Self::IntoSegmMut {
        SliceSegmMut::new_(self)
    }
}

impl<'a, T> IntoSegmMut<'a, T> for &'a mut [T]
where
    T: Copy,
{
    type IntoSegmMut = SliceSegmMut<'a, T>;

    fn into_segm_mut(self) -> Self::IntoSegmMut {
        let len = self.len();
        let ptr = self.as_mut_ptr().cast::<MaybeUninit<T>>();
        // SAFETY:
        // - `MaybeUninit<T>` 与 `T` 具有相同的大小和对齐，且任意位模式对
        //   `MaybeUninit<T>` 都有效，因此把 `&mut [T]` 重新解释为
        //   `&mut [MaybeUninit<T>]` 不会产生无效值；
        // - 指针来自刚被独占借出的 `&'a mut [T]`，长度不变，故范围有效；
        // - 向这些槽位写入会覆盖原有的 `T`；`T: Copy` 不含 `Drop`，因此覆盖
        //   不会造成资源泄漏或重复释放。
        let target: &'a mut [MaybeUninit<T>] =
            unsafe { slice::from_raw_parts_mut(ptr, len) };
        SliceSegmMut::new_(target)
    }
}

#[cfg(test)]
mod tests_ {
    use std::{string::String, vec::Vec};

    use super::*;

    /// 验证 `&[T]` 可直接作为 `IntoSegmRef` 源，把元素搬进 `&mut [MaybeUninit<T>]`。
    /// Verify that `&[T]` can be used directly as an `IntoSegmRef` source to move
    /// items into a `&mut [MaybeUninit<T>]` target.
    ///
    /// - 测试目标 / Goal：`IntoSegmRef for &[T]` 生成的段在 `move_items_to` 中按序
    ///   搬出，并推进自身消费量。 / The segment produced by `IntoSegmRef for &[T]`
    ///   moves items in order through `move_items_to` and advances its own
    ///   consumption.
    /// - 测试手段 / Method：以 `[1u16, 2, 3, 4, 5]` 为源、8 个空槽为目标调用
    ///   `move_items_to`。 / Call `move_items_to` with `[1u16, 2, 3, 4, 5]` as the
    ///   source and 8 empty slots as the target.
    /// - 判定标准 / Criteria：返回 5，源段剩余 0，目标前 5 个槽位恰好是源序列。
    ///   / It returns 5, the source has 0 items left, and the first 5 target slots
    ///   equal the source sequence.
    #[test]
    fn slice_ref_intosegm_ref_moves_into_uninit_target() {
        let src = [1u16, 2, 3, 4, 5];
        let mut dst = [MaybeUninit::<u16>::uninit(); 8];

        let mut segm = src.as_slice().into_segm_ref();
        let moved = segm.move_items_to(&mut dst[..]);

        assert_eq!(moved, 5);
        assert_eq!(TrSegmView::least_count(&segm), 0);
        let mut got = [0u16; 5];
        for (slot, out) in dst[..5].iter().zip(got.iter_mut()) {
            // SAFETY: `move_items_to` 已初始化前 5 个槽位。
            *out = unsafe { slot.assume_init() };
        }
        assert_eq!(got, src);
    }

    /// 验证 `&mut [T]` 可直接作为 `IntoSegmRef` 源使用。
    /// Verify that `&mut [T]` can also be used directly as an `IntoSegmRef` source.
    ///
    /// - 测试目标 / Goal：可变切片被按只读源消费，元素按序搬出。
    ///   / A mutable slice can be consumed as a read-only source in order.
    /// - 测试手段 / Method：以 `&mut [1u8, 2, 3]` 为源、3 个空槽为目标调用
    ///   `move_items_to`。 / Call `move_items_to` with `&mut [1u8, 2, 3]` as the
    ///   source and 3 empty slots as the target.
    /// - 判定标准 / Criteria：返回 3，源段剩余 0，目标内容为 `[1, 2, 3]`。
    ///   / It returns 3, the source has 0 items left, and the target is `[1, 2, 3]`.
    #[test]
    fn slice_mut_intosegm_ref_moves_into_uninit_target() {
        let mut src = [1u8, 2, 3];
        let mut dst = [MaybeUninit::<u8>::uninit(); 3];

        let mut segm = src.as_mut_slice().into_segm_ref();
        let moved = segm.move_items_to(&mut dst[..]);

        assert_eq!(moved, 3);
        assert_eq!(TrSegmView::least_count(&segm), 0);
        let mut got = [0u8; 3];
        for (slot, out) in dst.iter().zip(got.iter_mut()) {
            // SAFETY: `move_items_to` 已初始化全部 3 个槽位。
            *out = unsafe { slot.assume_init() };
        }
        assert_eq!(got, [1u8, 2, 3]);
    }

    /// 验证 `&mut [T]`（`T: Copy`）可直接作为 `IntoSegmMut` 目标。
    /// Verify that `&mut [T]` (`T: Copy`) can be used directly as an
    /// `IntoSegmMut` target.
    ///
    /// - 测试目标 / Goal：从 `&[T]` 源搬入普通 `T` 切片（目标容量不足时只搬部分）。
    ///   / Move from a `&[T]` source into a plain `T` slice, stopping when the
    ///   target is full.
    /// - 测试手段 / Method：目标为 2 个 `u8`，源为 3 个 `u8`，调用
    ///   `move_items_from`。 / Call `move_items_from` with a 2-slot `u8` target and
    ///   a 3-item `u8` source.
    /// - 判定标准 / Criteria：返回 2，目标段剩余 0，底层两个 `u8` 为 `[10, 20]`。
    ///   / It returns 2, the target has 0 free slots, and the two `u8` values are
    ///   `[10, 20]`.
    #[test]
    fn slice_mut_intosegm_mut_moves_from_slice() {
        let src = [10u8, 20, 30];
        let mut dst = [0u8; 2];

        {
            let mut segm = dst.as_mut_slice().into_segm_mut();
            let moved = segm.move_items_from(&src[..]);
            assert_eq!(moved, 2);
            assert_eq!(TrSegmView::least_count(&segm), 0);
        }

        assert_eq!(dst, [10u8, 20]);
    }

    /// 验证 `&mut [MaybeUninit<T>]` 可直接作为 `IntoSegmMut` 目标。
    /// Verify that `&mut [MaybeUninit<T>]` can be used directly as an
    /// `IntoSegmMut` target.
    ///
    /// - 测试目标 / Goal：从 `&[T]` 源搬入 `MaybeUninit<T>` 槽位，剩余槽位保持未初始化。
    ///   / Move from a `&[T]` source into `MaybeUninit<T>` slots, leaving the
    ///   extra slots uninitialized.
    /// - 测试手段 / Method：4 个槽位的目标、3 个 `u32` 的源，调用
    ///   `move_items_from`。 / Call `move_items_from` with a 4-slot target and a
    ///   3-item `u32` source.
    /// - 判定标准 / Criteria：返回 3，目标段剩余 1，前 3 个槽位为 `[7, 8, 9]`。
    ///   / It returns 3, the target has 1 free slot, and the first 3 slots are
    ///   `[7, 8, 9]`.
    #[test]
    fn slice_mut_uninit_intosegm_mut_moves_from_slice() {
        let src = [7u32, 8, 9];
        let mut storage = [MaybeUninit::<u32>::uninit(); 4];

        {
            let mut segm = <&mut [MaybeUninit<u32>] as IntoSegmMut<
                '_,
                u32,
            >>::into_segm_mut(storage.as_mut_slice());
            let moved = segm.move_items_from(&src[..]);
            assert_eq!(moved, 3);
            assert_eq!(TrSegmView::least_count(&segm), 1);
        }

        let mut got = [0u32; 3];
        for (slot, out) in storage[..3].iter().zip(got.iter_mut()) {
            // SAFETY: 上面已确认前 3 个槽位被初始化。
            *out = unsafe { slot.assume_init() };
        }
        assert_eq!(got, [7u32, 8, 9]);
    }

    /// 验证 `&[MaybeUninit<T>]` 可直接作为 `IntoSegmRef` 源。
    /// Verify that `&[MaybeUninit<T>]` can be used directly as an
    /// `IntoSegmRef` source.
    ///
    /// - 测试目标 / Goal：`&[MaybeUninit<T>]` 经 `IntoSegmRef` 适配后，其已初始化
    ///   的前缀可以搬入 `&mut [MaybeUninit<T>]` 目标。
    ///   / An initialized prefix of `&[MaybeUninit<T>]` can be moved into a
    ///   `&mut [MaybeUninit<T>]` target through the `IntoSegmRef` adaptation.
    /// - 测试手段 / Method：源为 3 个 `MaybeUninit::new(String)` 槽位（`String`
    ///   非 `Copy`，用于确认该实现不要求 `T: Copy`），目标为 4 个空槽，调用
    ///   `move_items_from`。 / Call `move_items_from` with 3 initialized
    ///   `MaybeUninit::new(String)` source slots (`String` is not `Copy`, which
    ///   confirms this impl does not require `T: Copy`) and 4 empty target slots.
    /// - 判定标准 / Criteria：返回 3，目标剩余 1，前 3 个槽位为 `"a"`、`"b"`、
    ///   `"c"`。 / It returns 3, the target has 1 free slot, and the first 3 slots
    ///   are `"a"`, `"b"`, and `"c"`.
    #[test]
    fn slice_maybeuninit_intosegm_ref_moves_into_uninit_target() {
        let src = [
            MaybeUninit::new(String::from("a")),
            MaybeUninit::new(String::from("b")),
            MaybeUninit::new(String::from("c")),
        ];
        let mut dst: [MaybeUninit<String>; 4] =
            core::array::from_fn(|_| MaybeUninit::uninit());

        {
            let mut target = <&mut [MaybeUninit<String>] as IntoSegmMut<
                '_,
                String,
            >>::into_segm_mut(dst.as_mut_slice());
            let moved = target.move_items_from(src.as_slice());
            assert_eq!(moved, 3);
            assert_eq!(TrSegmView::least_count(&target), 1);
        }

        let mut got = Vec::new();
        for slot in &dst[..3] {
            // SAFETY: 上面已确认前 3 个槽位被初始化。
            got.push(unsafe { slot.assume_init_read() });
        }
        assert_eq!(got, ["a", "b", "c"]);
    }

    /// 验证切片适配段支持 `take_segm_ref` / `take_segm_mut` 的部分借出。
    /// Verify that slice-backed segments support partial borrowing through
    /// `take_segm_ref` / `take_segm_mut`.
    ///
    /// - 测试目标 / Goal：`take_segm_*` 按需求上限截取子段，并在子段 drop 后把
    ///   消费量写回父段。 / `take_segm_*` truncates a child segment to the demand
    ///   limit and writes the consumed amount back to the parent when the child is
    ///   dropped.
    /// - 测试手段 / Method：读段与写段各取 `no_more_than(2)` 的子段，子段消费 2 个
    ///   元素后 drop。 / Take a `no_more_than(2)` child from a read segment and a
    ///   write segment, consume 2 items, then drop the children.
    /// - 判定标准 / Criteria：子段长度为 2，父段从 4 个剩余减为 2 个。
    ///   / Each child has length 2, and each parent goes from 4 remaining items to 2.
    #[test]
    fn slice_segm_take_advances_parent() {
        let data = [1u8, 2, 3, 4];
        let mut read_segm = data.as_slice().into_segm_ref();
        {
            let mut child = read_segm
                .take_segm_ref(&Demand::no_more_than(2))
                .expect("读段应能借出子段");
            assert_eq!(TrSegmView::least_count(&child), 2);
            let mut dst = [MaybeUninit::<u8>::uninit(); 2];
            assert_eq!(child.move_items_to(&mut dst[..]), 2);
        }
        assert_eq!(TrSegmView::least_count(&read_segm), 2);

        let mut storage = [MaybeUninit::<u8>::uninit(); 4];
        let mut write_segm = <&mut [MaybeUninit<u8>] as IntoSegmMut<
            '_,
            u8,
        >>::into_segm_mut(storage.as_mut_slice());
        {
            let mut child = write_segm
                .take_segm_mut(&Demand::no_more_than(2))
                .expect("写段应能借出子段");
            assert_eq!(TrSegmView::least_count(&child), 2);
            assert_eq!(child.move_items_from(&[5u8, 6][..]), 2);
        }
        assert_eq!(TrSegmView::least_count(&write_segm), 2);
    }

}
