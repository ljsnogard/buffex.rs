use core::{
    error::Error,
    fmt,
    future::Future,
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
    convert::{
        IntoBuffFlush, IntoBuffRead, IntoBuffTryFlush, IntoBuffTryRead,
        IntoBuffTryWrite, IntoBuffWrite, IntoSegmMut, IntoSegmRef,
    },
    error::{ReadErrTag, TrErrTag, TrTaggedError, WriteErrTag},
};

/// 切片缓冲设备在无法继续读写时返回的错误。
/// Error returned by a slice-backed buffer when no more data can be moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SliceBuffError<TyTag>
where
    TyTag: TrErrTag,
{
    Empty(TyTag),
}

impl<TyTag> fmt::Display for SliceBuffError<TyTag>
where
    TyTag: TrErrTag,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SliceBuffError::Empty(tag) => {
                write!(f, "{}: slice buffer is empty", tag)
            }
        }
    }
}

impl<TyTag: TrErrTag> Error for SliceBuffError<TyTag> {}

impl<TyTag> TrTaggedError<TyTag> for SliceBuffError<TyTag>
where
    TyTag: TrErrTag,
{
    fn err_tag(&self) -> TyTag {
        match self {
            SliceBuffError::Empty(tag) => *tag,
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
// 切片缓冲设备：显式包装类型承载 cursor
// ---------------------------------------------------------------------------

/// 把只读切片包装成可重复读取的 [`TrBuffRead`] 设备。
///
/// 包装类型自己持有 `&[T]` 与读取偏移；每次 `try_read` 返回一个
/// [`SegmRef`]，段 drop 时通过 [`SegmReclaim`] 把已消费量写回本类型的
/// `offset_`。相比直接为 `&[T]` 实现 `TrBuffRead`，这里不需要
/// `&mut &[T]` 这种双层引用。
///
/// 通常经 [`IntoBuffRead`] / [`IntoBuffTryRead`] 从切片构造。
///
/// # Examples
///
/// ```
/// use abs_buff::{SliceBuffRead, buffer::TrConsumerState};
///
/// let data: &[u8] = b"abc";
/// let reader = SliceBuffRead::new(data);
/// assert_eq!(reader.consumer_state(), Option::Some((3, false)));
/// ```
pub struct SliceBuffRead<'a, T> {
    data_: &'a [T],
    offset_: usize,
}

impl<'a, T> SliceBuffRead<'a, T> {
    /// 用一段只读切片构造读设备，初始读取偏移为 0。
    pub fn new(data: &'a [T]) -> Self {
        SliceBuffRead {
            data_: data,
            offset_: 0,
        }
    }
}

impl<'a, T> TrConsumerState for SliceBuffRead<'a, T> {
    fn consumer_state(&self) -> Option<(usize, bool)> {
        let left = self.data_.len() - self.offset_;
        Option::Some((left, left == 0))
    }
}

impl<'a, T> TrBuffTryRead<T> for SliceBuffRead<'a, T>
where
    T: Copy,
{
    type SegmRef<'f> = SegmRef<'f, T, SegmReclaim<'f>> where Self: 'f;
    type Err = SliceBuffError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        let c = self.data_.len() - self.offset_;
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || c == 0 || c < min_len {
            return SomeOf::new_right(SliceBuffError::Empty(ReadErrTag::Closing));
        }
        let max_len = match demand.max() {
            Option::Some(m) => core::cmp::min(m, c),
            Option::None => c,
        };
        let data = &self.data_[self.offset_..self.offset_ + max_len];
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        SomeOf::new_left(SegmRef::new(data, reclaim))
    }
}

impl<'a, T> TrBuffRead<T> for SliceBuffRead<'a, T>
where
    T: Copy,
{
    type ReadAsync<'f> = ReadySegm<Self::SegmRef<'f>, Self::Err> where Self: 'f;

    fn read_async<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::ReadAsync<'f> {
        ReadySegm::new(<Self as TrBuffTryRead<T>>::try_read(self, demand))
    }
}

/// 把可变切片包装成可重复写入的 [`TrBuffWrite`] 设备。
///
/// 包装类型自己持有 `&mut [T]` 与写入偏移；每次 `try_write` 返回一个
/// [`SegmMut`]，段 drop 时通过 [`SegmReclaim`] 把已写入量写回本类型的
/// `offset_`。`close` 把偏移推到末尾，随后 `try_write` 返回 `Closing`。
///
/// 通常经 [`IntoBuffWrite`] / [`IntoBuffTryWrite`] / [`IntoBuffFlush`]
/// / [`IntoBuffTryFlush`] 从可变切片构造。
///
/// # Examples
///
/// ```
/// use abs_buff::{SliceBuffWrite, buffer::TrProducerState};
///
/// let mut storage = [0u8; 2];
/// let writer = SliceBuffWrite::new(&mut storage);
/// assert_eq!(writer.producer_state(), Option::Some((2, false)));
/// ```
pub struct SliceBuffWrite<'a, T> {
    data_: &'a mut [T],
    offset_: usize,
}

impl<'a, T> SliceBuffWrite<'a, T> {
    /// 用一段可变切片构造写设备，初始写入偏移为 0。
    pub fn new(data: &'a mut [T]) -> Self {
        SliceBuffWrite {
            data_: data,
            offset_: 0,
        }
    }
}

impl<'a, T> TrProducerState for SliceBuffWrite<'a, T> {
    fn producer_state(&self) -> Option<(usize, bool)> {
        let left = self.data_.len() - self.offset_;
        Option::Some((left, left == 0))
    }
}

impl<'a, T> TrBuffTryWrite<T> for SliceBuffWrite<'a, T>
where
    T: Copy,
{
    type SegmMut<'f> = SegmMut<'f, T, SegmReclaim<'f>> where Self: 'f;
    type Err = SliceBuffError<WriteErrTag>;

    fn try_write<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        let c = self.data_.len() - self.offset_;
        let min_len = demand.min().unwrap_or(0);
        if demand.is_empty() || c == 0 || c < min_len {
            return SomeOf::new_right(SliceBuffError::Empty(WriteErrTag::Closing));
        }
        let max_len = match demand.max() {
            Option::Some(m) => core::cmp::min(m, c),
            Option::None => c,
        };
        let target = &mut self.data_[self.offset_..self.offset_ + max_len];
        let len = target.len();
        let ptr = target.as_mut_ptr().cast::<MaybeUninit<T>>();
        // SAFETY:
        // - `MaybeUninit<T>` 与 `T` 同布局同对齐，指针范围来自有效切片；
        // - `T: Copy` 表示这些槽位没有 drop 资源，覆盖旧值不会造成泄漏或
        //   重复释放。
        let target: &'f mut [MaybeUninit<T>] =
            unsafe { slice::from_raw_parts_mut(ptr, len) };
        let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
        SomeOf::new_left(SegmMut::new(target, reclaim))
    }
}

impl<'a, T> TrBuffWrite<T> for SliceBuffWrite<'a, T>
where
    T: Copy,
{
    type WriteAsync<'f> = ReadySegm<Self::SegmMut<'f>, Self::Err>
    where
        Self: 'f;

    fn write_async<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> Self::WriteAsync<'f> {
        ReadySegm::new(<Self as TrBuffTryWrite<T>>::try_write(self, demand))
    }
}

impl<'a, T> TrBuffTryFlush<T> for SliceBuffWrite<'a, T>
where
    T: Copy,
{
    fn try_flush(&mut self) -> Result<(), Self::Err> {
        Result::Ok(())
    }

    fn close(&mut self) -> Result<(), Self::Err> {
        self.offset_ = self.data_.len();
        Result::Ok(())
    }
}

impl<'a, T> TrBuffFlush<T> for SliceBuffWrite<'a, T>
where
    T: Copy,
{
    type FlushAsync<'f> = core::future::Ready<Result<(), Self::Err>>
    where
        Self: 'f;

    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        core::future::ready(Result::Ok(()))
    }

    type CloseAsync<'f> = core::future::Ready<Result<(), Self::Err>>
    where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        let _ = <Self as TrBuffTryFlush<T>>::close(self);
        core::future::ready(Result::Ok(()))
    }
}

// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 切片 → 缓冲设备的转换
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

// `&str` 是只读的字节来源：按 UTF-8 字节借出连续段。
impl<'a> IntoBuffTryRead<u8> for &'a str {
    type Buff = SliceBuffRead<'a, u8>;
    type Into = Self::Buff;

    fn into_buff_try_read(self) -> Self::Into {
        SliceBuffRead::new(self.as_bytes())
    }
}

impl<'a> IntoBuffRead<u8> for &'a str {
    type Buff = SliceBuffRead<'a, u8>;
    type Into = Self::Buff;

    fn into_buff_read(self) -> Self::Into {
        SliceBuffRead::new(self.as_bytes())
    }
}

impl<'a, T> IntoBuffTryRead<T> for &'a [T]
where
    T: Copy,
{
    type Buff = SliceBuffRead<'a, T>;
    type Into = Self::Buff;

    fn into_buff_try_read(self) -> Self::Into {
        SliceBuffRead::new(self)
    }
}

impl<'a, T> IntoBuffRead<T> for &'a [T]
where
    T: Copy,
{
    type Buff = SliceBuffRead<'a, T>;
    type Into = Self::Buff;

    fn into_buff_read(self) -> Self::Into {
        SliceBuffRead::new(self)
    }
}

impl<'a, T> IntoBuffTryRead<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffRead<'a, T>;
    type Into = Self::Buff;

    fn into_buff_try_read(self) -> Self::Into {
        let data: &'a [T] = self;
        SliceBuffRead::new(data)
    }
}

impl<'a, T> IntoBuffRead<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffRead<'a, T>;
    type Into = Self::Buff;

    fn into_buff_read(self) -> Self::Into {
        let data: &'a [T] = self;
        SliceBuffRead::new(data)
    }
}

impl<'a, T> IntoBuffTryWrite<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffWrite<'a, T>;
    type Into = Self::Buff;

    fn into_buff_try_write(self) -> Self::Buff {
        SliceBuffWrite::new(self)
    }
}

impl<'a, T> IntoBuffWrite<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffWrite<'a, T>;
    type Into = Self::Buff;

    fn into_buff_write(self) -> Self::Into {
        SliceBuffWrite::new(self)
    }
}

impl<'a, T> IntoBuffTryFlush<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffWrite<'a, T>;
    type Into = Self::Buff;

    fn into_buff_try_flush(self) -> Self::Into {
        SliceBuffWrite::new(self)
    }
}

impl<'a, T> IntoBuffFlush<T> for &'a mut [T]
where
    T: Copy,
{
    type Buff = SliceBuffWrite<'a, T>;
    type Into = Self::Buff;

    fn into_buff_flush(self) -> Self::Into {
        SliceBuffWrite::new(self)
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

    fn first_segm_ref<'f>(
        &'f mut self,
    ) -> Option<SegmRef<'f, T, Self::Reclaim<'f>>> {
        if self.is_empty() {
            Option::None
        } else {
            let data = &self.source_[self.offset_..];
            let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
            Option::Some(SegmRef::new(data, reclaim))
        }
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

    fn first_segm_mut<'f>(
        &'f mut self,
    ) -> Option<SegmMut<'f, T, Self::Reclaim<'f>>> {
        if self.is_empty() {
            Option::None
        } else {
            let data = &mut self.target_[self.offset_..];
            let reclaim = SegmReclaim::new(Pin::new(&mut self.offset_));
            Option::Some(SegmMut::new(data, reclaim))
        }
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
    type Segm = SliceSegmRef<'a, T>;
    type Into = Self::Segm;

    fn into_segm_ref(self) -> Self::Into {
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
    type Segm = SliceSegmRef<'a, T>;
    type Into = Self::Segm;

    fn into_segm_ref(self) -> Self::Into {
        SliceSegmRef::new_(self)
    }
}

impl<'a, T> IntoSegmRef<'a, T> for &'a mut [T]
where
    T: Copy,
{
    type Segm = SliceSegmRef<'a, T>;
    type Into = Self::Segm;

    fn into_segm_ref(self) -> Self::Into {
        let source: &'a [T] = self;
        SliceSegmRef::new_(source)
    }
}

impl<'a, T> IntoSegmMut<'a, T> for &'a mut [MaybeUninit<T>] {
    type Segm = SliceSegmMut<'a, T>;
    type Into = Self::Segm;

    fn into_segm_mut(self) -> Self::Into {
        SliceSegmMut::new_(self)
    }
}

impl<'a, T> IntoSegmMut<'a, T> for &'a mut [T]
where
    T: Copy,
{
    type Segm = SliceSegmMut<'a, T>;
    type Into = Self::Segm;

    fn into_segm_mut(self) -> Self::Into {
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
    use std::{borrow::BorrowMut, string::String, vec::Vec};

    use super::*;
    use crate::convert::{IntoBuffFlush, IntoBuffRead, IntoBuffWrite};

    /// 验证 `SliceBuffRead` 在段被回收后推进自己的 cursor。
    /// Verify that `SliceBuffRead` advances its own cursor when a segment is
    /// dropped.
    ///
    /// - 测试目标 / Goal：包装类型自己持有读取偏移，连续两次 `try_read` 从上次
    ///   消费结束处继续。 / The wrapper owns the read offset, so a second
    ///   `try_read` continues where the previous consumption stopped.
    /// - 测试手段 / Method：以 4 字节切片构造读设备，先消费 2 字节，再读剩余
    ///   2 字节。 / Build a reader over a 4-byte slice, consume 2 bytes, then read
    ///   the remaining 2 bytes.
    /// - 判定标准 / Criteria：第一次剩余 `(2, false)`，第二次 `(0, true)`，两次
    ///   搬出的内容按序为 `[1, 2]`、`[3, 4]`。 / The remaining counts are
    ///   `(2, false)` and `(0, true)`, and the moved bytes are `[1, 2]` then
    ///   `[3, 4]`.
    #[test]
    fn slice_buff_read_advances_cursor() {
        let data = [1u8, 2, 3, 4];
        let mut reader = (&data[..]).into_buff_read();

        let mut first = [MaybeUninit::<u8>::uninit(); 2];
        {
            let demand = Demand::no_more_than(2);
            let mut segm = reader
                .try_read(&demand)
                .pick_left()
                .expect("第一次读应能借出段");
            // SAFETY: 源是 `u8`，目标槽位数量足够。
            assert_eq!(unsafe { segm.move_items_to_buff(&mut first) }, 2);
        }
        assert_eq!(reader.consumer_state(), Option::Some((2, false)));

        let mut second = [MaybeUninit::<u8>::uninit(); 4];
        {
            let demand = Demand::no_more_than(4);
            let mut segm = reader
                .try_read(&demand)
                .pick_left()
                .expect("第二次读应继续借出剩余段");
            // SAFETY: 剩余 2 个 `u8` 已初始化。
            assert_eq!(unsafe { segm.move_items_to_buff(&mut second) }, 2);
        }
        assert_eq!(reader.consumer_state(), Option::Some((0, true)));

        let got_first = [unsafe { first[0].assume_init() }, unsafe {
            first[1].assume_init()
        }];
        let got_second = [
            unsafe { second[0].assume_init() },
            unsafe { second[1].assume_init() },
        ];
        assert_eq!(got_first, [1u8, 2]);
        assert_eq!(got_second, [3u8, 4]);
    }

    /// 验证 `&mut [T]` 也可经 `IntoBuffRead` 作为读设备。
    /// Verify that `&mut [T]` also works as a read device via `IntoBuffRead`.
    ///
    /// - 测试目标 / Goal：可变切片被包装成读设备后按只读方式消费。
    ///   / A mutable slice is wrapped as a read device and consumed read-only.
    /// - 测试手段 / Method：以 `&mut [5, 6, 7]` 构造读设备并消费全部 3 字节。
    ///   / Build a reader from `&mut [5, 6, 7]` and consume all 3 bytes.
    /// - 判定标准 / Criteria：读端状态变为 `(0, true)`，底层存储不变。
    ///   / The reader state becomes `(0, true)` and the backing storage is
    ///   unchanged.
    #[test]
    fn slice_buff_read_from_mut_slice() {
        let mut storage = [5u8, 6, 7];
        let mut reader = (&mut storage[..]).into_buff_read();
        let mut dst = [MaybeUninit::<u8>::uninit(); 3];
        {
            let demand = Demand::no_more_than(3);
            let mut segm = reader
                .try_read(&demand)
                .pick_left()
                .expect("可变切片读设备应能借出段");
            // SAFETY: 源与目标都是 `u8`。
            assert_eq!(unsafe { segm.move_items_to_buff(&mut dst) }, 3);
        }
        assert_eq!(reader.consumer_state(), Option::Some((0, true)));
        assert_eq!(storage, [5u8, 6, 7]);
    }

    /// 验证 `SliceBuffWrite` 在段被回收后推进自己的 cursor，并支持 `close`。
    /// Verify that `SliceBuffWrite` advances its own cursor when a segment is
    /// dropped and supports `close`.
    ///
    /// - 测试目标 / Goal：连续 `try_write` 从上次写入结束处继续；`close` 后
    ///   不再能借出写段。 / Consecutive `try_write` calls continue after the
    ///   previous write, and `close` prevents further writes.
    /// - 测试手段 / Method：4 字节缓冲分两次写 2 + 2 字节，然后 `close`。
    ///   / Write 2 + 2 bytes into a 4-byte buffer in two rounds, then `close`.
    /// - 判定标准 / Criteria：两次写入后底层为 `[1, 2, 3, 4]`，状态从
    ///   `(2, false)` 变为 `(0, true)`，`close` 后 `try_write` 无左值。
    ///   / The buffer becomes `[1, 2, 3, 4]`, the state goes from `(2, false)` to
    ///   `(0, true)`, and `try_write` has no left value after `close`.
    #[test]
    fn slice_buff_write_advances_cursor() {
        let mut storage = [0u8; 4];
        {
            let mut writer = storage.as_mut_slice().into_buff_write();
            {
                let mut segm = writer
                    .try_write(&Demand::no_more_than(2))
                    .pick_left()
                    .expect("第一次写应能借出段");
                assert_eq!(segm.move_items_from(&[1u8, 2][..]), 2);
            }
            assert_eq!(writer.producer_state(), Option::Some((2, false)));

            {
                let mut segm = writer
                    .try_write(&Demand::no_more_than(4))
                    .pick_left()
                    .expect("第二次写应继续借出剩余段");
                assert_eq!(segm.move_items_from(&[3u8, 4][..]), 2);
            }
            assert_eq!(writer.producer_state(), Option::Some((0, true)));

            TrBuffTryFlush::close(&mut writer).expect("close 应成功");
            assert!(
                writer
                    .try_write(&Demand::no_more_than(1))
                    .pick_left()
                    .is_none(),
                "close 后不应再借出写段"
            );
        }
        assert_eq!(storage, [1u8, 2, 3, 4]);
    }

    /// 验证空需求（`less_than(0)`）在切片包装设备上被拒绝。
    /// Verify that an empty demand (`less_than(0)`) is rejected by slice-backed
    /// buffer devices.
    ///
    /// - 测试目标 / Goal：空需求的取值集合为空集，读/写两侧都不能把“无可用量”
    ///   解释成整段可用。 / An empty demand denotes an empty value set; neither
    ///   side may interpret it as the whole slice being available.
    /// - 测试手段 / Method：`&[u8]` 读设备与 `&mut [u8]` 写设备各传
    ///   `less_than(0)`，再传 `no_more_than(1)` 作对照。 / Pass `less_than(0)`
    ///   to a slice reader and writer, then use `no_more_than(1)` as a control.
    /// - 判定标准 / Criteria：两次右侧错误均为 `SliceBuffError::Empty`，对照
    ///   需求仍能借出段。 / Both right-side errors are `SliceBuffError::Empty`,
    ///   and the control still yields a segment.
    #[test]
    fn empty_demand_is_rejected_by_slice_buff() {
        let data = [1u8, 2];
        let mut reader = (&data[..]).into_buff_read();
        let err = reader
            .try_read(&Demand::less_than(0))
            .pick_right()
            .expect("空需求必须报错");
        assert!(matches!(err, SliceBuffError::Empty(ReadErrTag::Closing)));

        let mut storage = [0u8; 2];
        let mut writer = storage.as_mut_slice().into_buff_write();
        let err = writer
            .try_write(&Demand::less_than(0))
            .pick_right()
            .expect("空需求必须报错");
        assert!(matches!(err, SliceBuffError::Empty(WriteErrTag::Closing)));

        assert!(reader
            .try_read(&Demand::no_more_than(1))
            .pick_left()
            .is_some()
        );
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
        let reader = source.into_buff_read();
        assert_eq!(reader.consumer_state(), Option::Some((3, false)));

        let mut storage = [0u8; 3];
        let sink: &mut [u8] = &mut storage;
        let mut writer = sink.into_buff_write();
        {
            let mut segm = writer
                .try_write(&Demand::no_more_than(3))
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

    /// 验证 `impl IntoBuffRead<u8>` 参数位同时接受 `&str`、`&[u8]` 与设备。
    /// Verify that an `impl IntoBuffRead<u8>` parameter accepts `&str`, `&[u8]`
    /// and devices at the same time.
    ///
    /// - 测试目标 / Goal：设备与切片/字符串来源都能作为同一个泛型参数传入。
    ///   / Devices and slice/string sources can be passed to the same generic
    ///   parameter.
    /// - 测试手段 / Method：定义 `remaining(r: impl IntoBuffRead<u8>)` 并分别传入
    ///   `"ab"`、`&[u8]` 与 `SliceBuffRead`。 / Define
    ///   `remaining(r: impl IntoBuffRead<u8>)` and pass `"ab"`, `&[u8]` and
    ///   `SliceBuffRead` to it.
    /// - 判定标准 / Criteria：三者剩余的字节数分别为 2、3、4。
    ///   / The remaining byte counts are 2, 3 and 4 respectively.
    #[test]
    fn generic_into_buff_read_param_accepts_str_and_devices() {
        fn remaining(r: impl IntoBuffRead<u8>) -> usize {
            let mut buff = r.into_buff_read();
            let opt_segm = buff
                .borrow_mut()
                .try_read(&Demand::no_more_than(usize::MAX));
            let Option::Some(segm) = opt_segm.pick_left() else {
                return 0;
            };
            TrSegmView::least_count(&segm)
        }

        assert_eq!(remaining("ab"), 2);
        assert_eq!(remaining(&b"abc"[..]), 3);
        assert_eq!(remaining(&mut SliceBuffRead::new(b"abcd")), 4);
    }

    /// 验证 `&str` 作为 `IntoBuffRead<u8>` 来源时按字节借出。
    /// Verify that `&str` borrows its bytes when used as an
    /// `IntoBuffRead<u8>` source.
    ///
    /// - 测试目标 / Goal：`&str` 转换出的读设备能消费全部 UTF-8 字节。
    ///   / The reader converted from `&str` consumes all UTF-8 bytes.
    /// - 测试手段 / Method：把 `"abc"` 转成读设备并搬出 3 字节。
    ///   / Convert `"abc"` into a reader and move out 3 bytes.
    /// - 判定标准 / Criteria：搬出的内容为 `[b'a', b'b', b'c']`，读端状态为
    ///   `(0, true)`。 / The moved bytes are `[b'a', b'b', b'c']` and the reader
    ///   state becomes `(0, true)`.
    #[test]
    fn str_into_buff_read_consumes_bytes() {
        let mut reader = "abc".into_buff_read();
        let mut dst = [MaybeUninit::<u8>::uninit(); 3];
        {
            let mut segm = reader
                .try_read(&Demand::no_more_than(3))
                .pick_left()
                .expect("str 读设备应能借出段");
            // SAFETY: 源与目标都是 `u8`。
            assert_eq!(unsafe { segm.move_items_to_buff(&mut dst) }, 3);
        }
        assert_eq!(reader.consumer_state(), Option::Some((0, true)));
        let got = [
            unsafe { dst[0].assume_init() },
            unsafe { dst[1].assume_init() },
            unsafe { dst[2].assume_init() },
        ];
        assert_eq!(got, *b"abc");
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
