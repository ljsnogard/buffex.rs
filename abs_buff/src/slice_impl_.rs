use core::{
    borrow::{Borrow, BorrowMut},
    error::Error,
    fmt,
    future::Future,
    marker::{PhantomData, PhantomPinned},
    mem::MaybeUninit,
    pin::Pin,
    slice,
    task::{Context, Poll},
};

use abs_cancel::{TrCancellationToken, TrMayCancel};
use anylr::SomeOf;

use crate::{
    Demand, TrBuffFlush, TrBuffRead, TrBuffTryFlush, TrBuffTryRead, TrBuffTryWrite, TrBuffWrite,
    buffer::{
        SegmMut, SegmReclaim, SegmRef,
        TrSegmMut, TrSegmRef, TrSegmView,
        TrConsumerState, TrProducerState,
    },
    convert::{IntoSegmMut, IntoSegmRef},
    error::{ReadErrTag, TrErrTag, TrTaggedError, WriteErrTag},
};

/// Error returned when a borrowed byte slice is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BorrowedSliceError<TyTag>
where
    TyTag: TrErrTag,
{
    Empty(TyTag),
}

impl<TyTag> fmt::Display for BorrowedSliceError<TyTag>
where
    TyTag: TrErrTag,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BorrowedSliceError::Empty(tag) => {
                write!(f, "{}: borrowed byte slice is empty", tag)
            }
        }
    }
}

impl<TyTag: TrErrTag> Error for BorrowedSliceError<TyTag> {}

impl<TyTag> TrTaggedError<TyTag> for BorrowedSliceError<TyTag>
where
    TyTag: TrErrTag,
{
    fn err_tag(&self) -> TyTag {
        match self {
            BorrowedSliceError::Empty(tag) => *tag,
        }
    }
}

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
// 段被回收（drop）时对借入的切片引用做推进。
//
// 语义与 `std::io::Read for &[u8]` / `std::io::Write for &mut [u8]` 一致：
// 已消费/已写入的前缀会在段 drop 时从**调用方持有的那个引用**里摘除，而不
// 只是在段内部记录偏移。因此承载切片的段必须记住调用方的引用本身，并在
// drop 时把推进后的后缀写回——这正是下面两个 trait 需要对切片引用做特化、
// 且段需要额外携带「容器类型参数 `C`」的原因。
// ---------------------------------------------------------------------------

/// 段回收时把「读源引用」推进到未消费的后缀。
///
/// blanket 实现覆盖所有类型并默认为空操作（例如 `Vec<T>`、`Box<[T]>` 之类
/// 不支持借出后再推进的容器）；对 `&[T]` / `&mut [T]` 两个切片引用特化出
/// 与 `std::io::Read for &[u8]` 一致的推进语义。
pub trait TrReadAdvance {
    /// 从引用头部移除 `amount` 个元素。
    fn advance_(&mut self, amount: usize);
}

impl<C> TrReadAdvance for C {
    default fn advance_(&mut self, _amount: usize) {}
}

impl<T> TrReadAdvance for &[T] {
    fn advance_(&mut self, amount: usize) {
        let old = *self;
        *self = &old[amount..];
    }
}

impl<T> TrReadAdvance for &mut [T] {
    fn advance_(&mut self, amount: usize) {
        let old = core::mem::take(self);
        *self = &mut old[amount..];
    }
}

/// 段回收时把「写目标引用」推进到尚未写入的后缀。
///
/// 语义与 `std::io::Write for &mut [u8]` 一致；blanket 实现默认为空操作。
pub trait TrWriteAdvance {
    /// 从引用头部移除 `amount` 个已写入的槽位。
    fn advance_(&mut self, amount: usize);
}

impl<C> TrWriteAdvance for C {
    default fn advance_(&mut self, _amount: usize) {}
}

impl<T> TrWriteAdvance for &mut [T] {
    fn advance_(&mut self, amount: usize) {
        let old = core::mem::take(self);
        *self = &mut old[amount..];
    }
}

// ---------------------------------------------------------------------------
// 读段：借入一个「切片引用」容器 `C`（`&[T]` 或 `&mut [T]`）
// ---------------------------------------------------------------------------

/// 借入切片引用容器 `C` 的读段。
///
/// `C` 是调用方持有的那个切片引用（`&'x [T]` 或 `&'x mut [T]`）；段自身只
/// 记录已消费长度，真正的推进发生在 [`Drop`]：把 `C` 改写为剩余后缀，从而
/// 与 `std::io::Read for &[u8]` 的行为保持一致。
///
/// 本类型服务 `TrBuffRead` 的「切片作为可重复读取设备」语义；一次性把切片
/// 转成读段请用按值拥有切片的 [`SliceSegmRef`]。
pub struct BorrowedReadSegm<'a, T, C>
where
    C: Borrow<[T]> + TrReadAdvance,
{
    source_: &'a mut C,
    offset_: usize,
    end_: usize,
    _item_: PhantomData<T>,
    _pinned_: PhantomPinned,
}

impl<'a, T, C> BorrowedReadSegm<'a, T, C>
where
    C: Borrow<[T]> + TrReadAdvance,
{
    fn with_limit(source: &'a mut C, max: Option<usize>) -> Self {
        let len = Borrow::<[T]>::borrow(&*source).len();
        let end_ = match max {
            Option::Some(m) if m < len => m,
            _ => len,
        };
        BorrowedReadSegm {
            source_: source,
            offset_: 0,
            end_,
            _item_: PhantomData,
            _pinned_: PhantomPinned,
        }
    }

    fn remaining(&self) -> &[T] {
        &Borrow::<[T]>::borrow(&*self.source_)[self.offset_..self.end_]
    }

    fn as_segm_ref<'f>(&'f mut self) -> SegmRef<'f, T, SegmReclaim<'f>> {
        let data =
            &Borrow::<[T]>::borrow(&*self.source_)[self.offset_..self.end_];
        SegmRef::new(
            data,
            SegmReclaim::new(Pin::new(&mut self.offset_))
        )
    }

    fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Option<SegmRef<'f, T, SegmReclaim<'f>>> {
        let c = self.end_ - self.offset_;
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let data = &Borrow::<[T]>::borrow(&*self.source_)
            [self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmRef::new(data, reclaim))
    }
}

impl<T, C> Drop for BorrowedReadSegm<'_, T, C>
where
    C: Borrow<[T]> + TrReadAdvance,
{
    fn drop(&mut self) {
        // 把已消费的前缀写回调用方的引用。`advance_` 只做切片取子集，不会
        // panic；即便此前已 panic 展开，也只是「未推进」，不存在悬垂。
        self.source_.advance_(self.offset_);
    }
}

impl<T, C> TrSegmView for BorrowedReadSegm<'_, T, C>
where
    C: Borrow<[T]> + TrReadAdvance,
{
    type SlicesIter<'f> = Option<&'f [T]> where Self: 'f;
    type Item = T;

    #[inline]
    fn is_empty(&self) -> bool {
        self.remaining().is_empty()
    }

    #[inline]
    fn least_count(&self) -> usize {
        self.remaining().len()
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let data = self.remaining();
        if data.is_empty() {
            Option::None
        } else {
            Option::Some(data)
        }
    }
}

impl<'a, T, C> TrSegmRef<'a, T> for BorrowedReadSegm<'a, T, C>
where
    C: Borrow<[T]> + TrReadAdvance,
{
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmRef<'f> = Option<SegmRef<'f, T, SegmReclaim<'f>>>
        where Self: 'f;

    #[inline]
    fn take_segm_ref<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmRef<'f> {
        BorrowedReadSegm::take_segm_ref(self, demand)
    }

    #[inline]
    fn as_segm_ref<'f>(&'f mut self) -> SegmRef<'f, T, Self::Reclaim<'f>> {
        BorrowedReadSegm::as_segm_ref(self)
    }
}

// ---------------------------------------------------------------------------
// 写段：借入一个 `&mut [T]` 引用容器 `C`
// ---------------------------------------------------------------------------

/// 借入 `&mut [T]` 引用容器 `C` 的写段。
///
/// `C` 是调用方持有的那个可变切片引用；段在 [`Drop`] 时把已写入的前缀从
/// `C` 中摘除，从而与 `std::io::Write for &mut [u8]` 的行为保持一致。
///
/// 本类型服务 `TrBuffWrite` 的「切片作为可重复写入设备」语义；一次性把切片
/// 转成写段请用按值拥有切片的 [`SliceSegmMut`]。
pub struct BorrowedWriteSegm<'a, T, C>
where
    C: BorrowMut<[T]> + TrWriteAdvance,
{
    target_: &'a mut C,
    offset_: usize,
    end_: usize,
    _item_: PhantomData<T>,
    _pinned_: PhantomPinned,
}

impl<'a, T, C> BorrowedWriteSegm<'a, T, C>
where
    C: BorrowMut<[T]> + TrWriteAdvance,
{
    fn with_limit(target: &'a mut C, max: Option<usize>) -> Self {
        let len = Borrow::<[T]>::borrow(&*target).len();
        let end_ = match max {
            Option::Some(m) if m < len => m,
            _ => len,
        };
        BorrowedWriteSegm {
            target_: target,
            offset_: 0,
            end_,
            _item_: PhantomData,
            _pinned_: PhantomPinned,
        }
    }

    fn remaining(&self) -> &[MaybeUninit<T>] {
        let bytes =
            &Borrow::<[T]>::borrow(&*self.target_)[self.offset_..self.end_];
        // SAFETY: `MaybeUninit<T>` has the same layout as `T`, and the
        // slice lifetime is tied to the underlying borrowed bytes.
        unsafe {
            slice::from_raw_parts(
                bytes.as_ptr().cast::<MaybeUninit<T>>(),
                bytes.len(),
            )
        }
    }

    fn as_segm_mut<'f>(&'f mut self) -> SegmMut<'f, T, SegmReclaim<'f>> {
        let bytes = &mut BorrowMut::<[T]>::borrow_mut(&mut *self.target_)
            [self.offset_..self.end_];
        // SAFETY: `MaybeUninit<T>` has the same layout as `T`, and the
        // mutable slice is exclusively borrowed from `T`.
        let data = unsafe {
            slice::from_raw_parts_mut(
                bytes.as_mut_ptr().cast::<MaybeUninit<T>>(),
                bytes.len(),
            )
        };
        let p_offs = Pin::new(&mut self.offset_);
        SegmMut::new(data, SegmReclaim::new(p_offs))
    }

    fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Option<SegmMut<'f, T, SegmReclaim<'f>>> {
        let c = self.end_ - self.offset_;
        if c == 0 {
            return Option::None;
        }
        let available = Demand::no_more_than(c);
        let agreement = demand.compromise(&available)?;
        let max_len = agreement.max()?;
        let data = &mut BorrowMut::<[T]>::borrow_mut(&mut *self.target_)
            [self.offset_..self.offset_ + max_len];
        let data = unsafe {
            slice::from_raw_parts_mut(
                data.as_mut_ptr().cast::<MaybeUninit<T>>(),
                data.len(),
            )
        };
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        Option::Some(SegmMut::new(data, reclaim))
    }
}

impl<T, C> Drop for BorrowedWriteSegm<'_, T, C>
where
    C: BorrowMut<[T]> + TrWriteAdvance,
{
    fn drop(&mut self) {
        // 把已写入的前缀写回调用方的可变引用，与
        // `std::io::Write for &mut [u8]` 一致。
        self.target_.advance_(self.offset_);
    }
}

impl<T, C> TrSegmView for BorrowedWriteSegm<'_, T, C>
where
    C: BorrowMut<[T]> + TrWriteAdvance,
{
    type SlicesIter<'f> = Option<&'f [MaybeUninit<T>]> where Self: 'f;
    type Item = MaybeUninit<T>;

    #[inline]
    fn is_empty(&self) -> bool {
        self.remaining().is_empty()
    }

    #[inline]
    fn least_count(&self) -> usize {
        self.remaining().len()
    }

    fn iter_slices(&self) -> Self::SlicesIter<'_> {
        let data = self.remaining();
        if data.is_empty() {
            Option::None
        } else {
            Option::Some(data)
        }
    }
}

impl<'a, T, C> TrSegmMut<'a, T> for BorrowedWriteSegm<'a, T, C>
where
    C: BorrowMut<[T]> + TrWriteAdvance,
{
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmMut<'f> = Option<SegmMut<'f, T, SegmReclaim<'f>>> where Self: 'f;

    #[inline]
    fn take_segm_mut<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::TakeSegmMut<'f> {
        BorrowedWriteSegm::take_segm_mut(self, demand)
    }

    #[inline]
    fn as_segm_mut<'f>(&'f mut self) -> SegmMut<'f, T, Self::Reclaim<'f>> {
        BorrowedWriteSegm::as_segm_mut(self)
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
    type Reclaim<'f> = SegmReclaim<'f> where Self: 'f;

    type TakeSegmMut<'f> = Option<SegmMut<'f, T, SegmReclaim<'f>>>
    where
        Self: 'f,
        T: 'f;

    fn as_segm_mut<'f>(&'f mut self) -> SegmMut<'f, T, Self::Reclaim<'f>> {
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

// ---------------------------------------------------------------------------
// Blanket impls
// ---------------------------------------------------------------------------

impl<T> TrConsumerState for &[T] {
    fn consumer_state(&self) -> Option<(usize, bool)> {
        Option::Some((self.len(), self.is_empty()))
    }
}

impl<T> TrBuffTryRead<T> for &[T] {
    type SegmRef<'f> = BorrowedReadSegm<'f, T, Self> where Self: 'f;

    type Err = BorrowedSliceError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        // 空需求（`less_than(0)`）的取值集合为空集，任何可用量都满足不了它；
        // 它的 `min()` / `max()` 都是 `None`，所以必须显式判空，否则会被当成
        // "至少 0 个、无上界"而借出整段。下面各实现同理。
        if demand.is_empty() || len == 0 || len < min_len {
            let err = BorrowedSliceError::Empty(ReadErrTag::Closing);
            return SomeOf::new_right(err);
        }
        let max_len = demand.max();
        SomeOf::new_left(BorrowedReadSegm::with_limit(self, max_len))
    }
}

impl<T> TrBuffRead<T> for &[T] {
    type ReadAsync<'f> = ReadySegm<Self::SegmRef<'f>, Self::Err> where Self: 'f;

    fn read_async<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::ReadAsync<'f> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || len == 0 || len < min_len {
            return ReadySegm::new(SomeOf::new_right(
                BorrowedSliceError::Empty(ReadErrTag::Closing),
            ));
        }
        let max_len = demand.max();
        ReadySegm::new(SomeOf::new_left(BorrowedReadSegm::with_limit(
            self, max_len,
        )))
    }
}

// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<T> TrConsumerState for &mut [T] {
    fn consumer_state(&self) -> Option<(usize, bool)> {
        Option::Some((self.len(), self.is_empty()))
    }
}

impl<T> TrBuffTryRead<T> for &mut [T] {
    type SegmRef<'f> = BorrowedReadSegm<'f, T, Self> where Self: 'f;

    type Err = BorrowedSliceError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || len == 0 || len < min_len {
            let err = BorrowedSliceError::Empty(ReadErrTag::Closing);
            return SomeOf::new_right(err);
        }
        let max_len = demand.max();
        SomeOf::new_left(BorrowedReadSegm::with_limit(self, max_len))
    }
}

impl<T> TrBuffRead<T> for &mut [T] {
    type ReadAsync<'f> = ReadySegm<Self::SegmRef<'f>, Self::Err> where Self: 'f;

    fn read_async<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::ReadAsync<'f> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || len == 0 || len < min_len {
            return ReadySegm::new(SomeOf::new_right(
                BorrowedSliceError::Empty(ReadErrTag::Closing),
            ));
        }
        let max_len = demand.max();
        ReadySegm::new(SomeOf::new_left(BorrowedReadSegm::with_limit(
            self, max_len,
        )))
    }
}

// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

impl<T> TrProducerState for &mut [T] {
    fn producer_state(&self) -> Option<(usize, bool)> {
        Option::Some((self.len(), self.is_empty()))
    }
}

impl<T> TrBuffTryWrite<T> for &mut [T] {
    type SegmMut<'f> = BorrowedWriteSegm<'f, T, Self> where Self: 'f;

    type Err = BorrowedSliceError<WriteErrTag>;

    fn try_write<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || len == 0 || len < min_len {
            let err = BorrowedSliceError::Empty(WriteErrTag::Closing);
            return SomeOf::new_right(err);
        }
        let max_len = demand.max();
        SomeOf::new_left(BorrowedWriteSegm::with_limit(self, max_len))
    }
}

impl<T> TrBuffWrite<T> for &mut [T] {
    type WriteAsync<'f> = ReadySegm<Self::SegmMut<'f>, Self::Err>
    where
        Self: 'f;

    fn write_async<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::WriteAsync<'f> {
        let len = self.len();
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || len == 0 || len < min_len {
            return ReadySegm::new(SomeOf::new_right(
                BorrowedSliceError::Empty(WriteErrTag::Closing),
            ));
        }
        let max_len = demand.max();
        ReadySegm::new(SomeOf::new_left(BorrowedWriteSegm::with_limit(
            self, max_len,
        )))
    }
}

impl<T> TrBuffTryFlush<T> for &mut [T] {
    /// 恒等成功：借用切片本身就是最终落点，提交即"已交给下游"。
    fn try_flush(&mut self) -> Result<(), Self::Err> {
        Result::Ok(())
    }

    /// 封口：把借用到的长度**推进到零**，从而让后续 `try_write` 得到
    /// [`BorrowedSliceError::Empty`]（这正是本类型表达"写端已关闭"的方式）。
    ///
    /// 幂等：第二次调用时长度已是 0，仍是同一个结果。
    fn close(&mut self) -> Result<(), Self::Err> {
        *self = &mut [];
        Result::Ok(())
    }
}

impl<T> TrBuffFlush<T> for &mut [T] {
    /// 立即就绪：没有"还在路上"的字节。
    type FlushAsync<'f> = core::future::Ready<Result<(), Self::Err>>
    where
        Self: 'f;

    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        core::future::ready(Result::Ok(()))
    }

    type CloseAsync<'f>
        = core::future::Ready<Result<(), Self::Err>>
    where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        let _ = TrBuffTryFlush::close(self);
        core::future::ready(Result::Ok(()))
    }
}


#[cfg(test)]
mod tests_ {
    use std::{string::String, vec::Vec};

    use super::*;
    use crate::convert::{IntoBuffFlush, IntoBuffRead, IntoBuffWrite};

    /// 验证 `&[T]` 作为读源时，段被回收后会像 `std::io::Read for &[u8]` 一样
    /// 推进调用方持有的切片引用。
    /// Verify that a `&[T]` read source advances the caller's slice reference
    /// on segment drop, matching `std::io::Read for &[u8]`.
    ///
    /// - 测试手段 / Method：以 `b"hello"` 构造 `&[u8]`，经 `try_read` 借出段并
    ///   搬走 2 个元素，随后依次 drop 子段与父段。 / Build `&[u8]` from
    ///   `b"hello"`, borrow a segment via `try_read`, move 2 items, then drop the
    ///   child and parent segments.
    /// - 判定标准 / Criteria：`data` 应推进为 `b"llo"`，且 `consumer_state` 报告
    ///   的长度非零、未关闭。 / `data` becomes `b"llo"` and `consumer_state`
    ///   reports a non-zero, non-closed length.
    #[test]
    fn read_borrowed_slice_advances_like_std() {
        let mut data: &[u8] = b"hello";

        let demand = Demand::no_more_than(5);
        let mut segm = data
            .try_read(&demand)
            .pick_left()
            .expect("read should return a segment");
        let mut child = segm.as_segm_ref();
        let mut dst = [MaybeUninit::<u8>::uninit(); 2];
        let n = unsafe { child.move_items_to_buff(&mut dst) };
        assert_eq!(n, 2);
        drop(child);
        drop(segm);

        assert_eq!(data, b"llo");
        assert!(!data.consumer_state().is_none_or(|(c, b)| c == 0 && b));
    }

    /// 验证 `&mut [T]` 作为读源时，段被回收后同样推进调用方的可变切片引用。
    /// Verify that a `&mut [T]` read source also advances the caller's mutable
    /// slice reference on segment drop.
    ///
    /// - 测试手段 / Method：以 `[1, 2, 3, 4]` 构造 `&mut [u8]`，经 `try_read`
    ///   借出段并搬走前 3 个元素，随后依次 drop 子段与父段。 / Build
    ///   `&mut [u8]` from `[1, 2, 3, 4]`, borrow a segment via `try_read`, move
    ///   the first 3 items, then drop the child and parent.
    /// - 判定标准 / Criteria：`data` 应只剩下第 4 个元素 `[4]`。 / `data` is left
    ///   with only the fourth item `[4]`.
    #[test]
    fn read_borrowed_mut_slice_advances() {
        let mut storage = [1u8, 2, 3, 4];
        let mut data: &mut [u8] = &mut storage;

        let demand = Demand::no_more_than(4);
        let mut segm = data
            .try_read(&demand)
            .pick_left()
            .expect("read should return a segment");
        let mut child = segm.as_segm_ref();
        let mut dst = [MaybeUninit::<u8>::uninit(); 3];
        let n = unsafe { child.move_items_to_buff(&mut dst) };
        assert_eq!(n, 3);
        drop(child);
        drop(segm);

        assert_eq!(data, &[4u8][..]);
    }

    /// 验证 `&mut [T]` 作为写目标时，段被回收后会像
    /// `std::io::Write for &mut [u8]` 一样推进调用方的可变切片引用。
    /// Verify that a `&mut [T]` write target advances the caller's mutable slice
    /// reference on segment drop, matching `std::io::Write for &mut [u8]`.
    ///
    /// - 测试手段 / Method：以 5 字节零数组构造 `&mut [u8]`，经 `try_write`
    ///   借出段并写入 `b"abc"`，随后依次 drop 子段与父段。 / Build `&mut [u8]`
    ///   from a 5-byte zero array, borrow a segment via `try_write`, write
    ///   `b"abc"`, then drop the child and parent.
    /// - 判定标准 / Criteria：`data` 应推进为剩余的两个未写槽位 `[0, 0]`，底层
    ///   `storage` 的前 3 字节应为 `b"abc"`。 / `data` advances to the two unwritten
    ///   slots `[0, 0]`, and the first 3 bytes of `storage` are `b"abc"`.
    #[test]
    fn write_borrowed_mut_slice_advances_like_std() {
        let mut storage = [0u8; 5];
        {
            let mut data: &mut [u8] = &mut storage;
            let demand = Demand::no_more_than(5);
            let mut segm = data
                .try_write(&demand)
                .pick_left()
                .expect("write should return a segment");
            let mut child = segm.as_segm_mut();
            let src = [
                MaybeUninit::new(b'a'),
                MaybeUninit::new(b'b'),
                MaybeUninit::new(b'c'),
            ];
            let n = unsafe { child.move_items_from_buff(&src.clone()) };
            assert_eq!(n, 3);
            drop(child);
            drop(segm);

            // `&mut [u8]` advances past the written prefix, exactly like
            // `std::io::Write for &mut [u8]`.
            assert_eq!(data, [0u8, 0]);
        }
        assert_eq!(&storage[..3], b"abc");
    }

    /// 验证空需求（`less_than(0)`）会被拒绝，而不是被当成"至少 0 个、无上界"借出整段。
    /// Verify that an empty demand (`less_than(0)`) is rejected instead of being
    /// treated as "at least 0, no upper bound" and lending the whole slice.
    ///
    /// - 测试目标 / Goal：空需求的取值集合是空集，任何可用量都满足不了它；它的
    ///   `min()` / `max()` 都是 `None`。 / An empty demand denotes an empty value
    ///   set that no available amount can satisfy; both `min()` and `max()` are
    ///   `None`.
    /// - 测试手段 / Method：`&[u8]` 读源与 `&mut [u8]` 写目标各传入
    ///   `Demand::less_than(0)`，取右侧错误；随后再传 `no_more_than(1)` 作对照。
    ///   / Pass `less_than(0)` to a `&[u8]` reader and a `&mut [u8]` writer, collect
    ///   the right-side error, then use `no_more_than(1)` as a control.
    /// - 判定标准 / Criteria：两次都得到 `BorrowedSliceError::Empty(Closing)`，
    ///   对照需求仍能借出段。 / Both calls return
    ///   `BorrowedSliceError::Empty(Closing)`, while the control still yields a
    ///   segment.
    #[test]
    fn empty_demand_is_rejected_by_borrowed_slice() {
        let demand = Demand::less_than(0);
        assert!(demand.is_empty(), "less_than(0) 是空集");
        assert_eq!((demand.min(), demand.max()), (Option::None, Option::None));

        let mut data: &[u8] = b"hello";
        let err = data
            .try_read(&demand)
            .pick_right()
            .expect("空需求必须报错，而不是借出整段");
        assert!(matches!(err, BorrowedSliceError::Empty(ReadErrTag::Closing)));

        let mut storage = [0u8; 4];
        let mut sink: &mut [u8] = &mut storage;
        let err = sink
            .try_write(&demand)
            .pick_right()
            .expect("空需求必须报错，而不是借出整段");
        assert!(matches!(err, BorrowedSliceError::Empty(WriteErrTag::Closing)));

        // 对照：非空需求照常借出段。
        let ok = Demand::no_more_than(1);
        assert!(data.try_read(&ok).pick_left().is_some());
    }


    /// 验证切片直接实现 `IntoBuffRead` / `IntoBuffWrite` / `IntoBuffFlush`。
    /// Verify that slices implement `IntoBuffRead` / `IntoBuffWrite` /
    /// `IntoBuffFlush` directly.
    ///
    /// - 测试目标 / Goal：`&[u8]` 可转换为读缓冲，`&mut [u8]` 可转换为写缓冲和
    ///   可刷新缓冲，且转换后能实际读写。 / `&[u8]` converts to a readable buffer,
    ///   `&mut [u8]` converts to a writable and flushable buffer, and the
    ///   converted values can actually read and write.
    /// - 测试手段 / Method：`&[u8]` 调用 `into_buff_read`，`&mut [u8]` 调用
    ///   `into_buff_write` 写入 3 字节，另一个 `&mut [u8]` 调用
    ///   `into_buff_flush` 后 `try_flush`。 / Call `into_buff_read` on `&[u8]`,
    ///   `into_buff_write` on `&mut [u8]` and write 3 bytes, then call
    ///   `into_buff_flush` on another `&mut [u8]` followed by `try_flush`.
    /// - 判定标准 / Criteria：读端状态为 `(3, false)`，写入 3 字节后底层存储为
    ///   `[1, 2, 3]`，flush 返回 `Ok`。 / The reader state is `(3, false)`, the
    ///   target storage becomes `[1, 2, 3]` after writing 3 bytes, and flush
    ///   returns `Ok`.
    #[test]
    fn slice_implements_into_buff_read_write() {
        let source: &[u8] = b"abc";
        let reader: &[u8] = source.into_buff_read();
        assert_eq!(reader.consumer_state(), Option::Some((3, false)));

        let mut storage = [0u8; 3];
        let sink: &mut [u8] = &mut storage;
        let mut writer: &mut [u8] = sink.into_buff_write();
        let demand = Demand::no_more_than(3);
        {
            let mut segm = writer
                .try_write(&demand)
                .pick_left()
                .expect("写端应能借出段");
            assert_eq!(segm.move_items_from(&[1u8, 2, 3][..]), 3);
        }
        assert_eq!(&storage[..3], &[1u8, 2, 3]);

        let mut other = [0u8; 1];
        let flushable: &mut [u8] = &mut other;
        let mut flushable = flushable.into_buff_flush();
        flushable.try_flush().expect("切片写端应可 flush");
    }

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
