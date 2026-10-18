use abs_cancel::TrMayCancel;
use anylr::SomeOf;

use crate::{
    Demand, ReadySegm,
    buffer::{NoopReclaim, SegmRef, TrBuffSegmRef, TrReclaim},
    error::{ReadErrTag, TrTaggedError},
};

pub trait TrBuffTryRead<T = u8> {
    type SegmRef<'f>: TrBuffSegmRef<'f, T>
    where
        Self: 'f;

    type Err: TrTaggedError<ReadErrTag>;

    fn try_read<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err>;
}

/// A kind of buffer that owns the memory for reading data by lending some
/// segments to the consumer.
///
/// This design is to keep compatible with `io_uring` and polling model.
pub trait TrBuffRead<T = u8>
where
    Self: TrBuffTryRead<T>,
{
    type ReadAsync<'f>: TrMayCancel<'f, MayCancelOutput = SomeOf<Self::SegmRef<'f>, Self::Err>>
    where
        Self: 'f;

    /// Emits borrowed segment which carries the buffered items. The amount of items
    /// can be specified by the parameter `demand`.
    fn read_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadAsync<'f>;
}

/// 同步版本：尝试借出与 `'de` 同寿的连续段。
///
/// 普通 [`TrBuffRead`] 的段寿命绑定在 `&mut self` 上，因此段一旦被回收，
/// 底层缓冲就可能被复用；这不足以安全地返回 `&'de str` / `&'de [u8]`。
/// 本 trait 要求实现者保证：借出的段所引用的内存在 `'de` 内不会被覆盖。
///
/// 返回 [`SegmRef`] 而不是裸 `&'de [u8]`，调用方通过段接口消费数据，
/// `SegmRef::into_borrowed_slice` 再安全地取出与段同寿的切片。
///
/// 不满足稳定性保证的读端（例如可复用的环形缓冲）应使用 [`OwnedRead`] 包装，
/// 让解码器走 owned 回退路径。
///
/// # Safety
///
/// 实现者必须保证：借出的段所引用的内存在 `'de` 内保持有效，不会被底层
/// 缓冲复用、覆盖或释放。仅当读端能提供稳定内存时才实现本 trait。
///
/// # Examples
///
/// ```
/// use abs_buff::{Demand, TrBuffTryReadBorrowed};
///
/// let data = b"hello";
/// let mut src: &[u8] = data;
/// let segm = src
///     .try_read_borrowed(&Demand::exactly(5))
///     .expect("stable slice");
/// let borrowed = segm.into_borrowed_slice();
/// assert_eq!(borrowed, b"hello");
/// assert!(src.is_empty());
/// ```
pub unsafe trait TrBuffTryReadBorrowed<'de>: TrBuffRead<u8> {
    /// 借出段时使用的回收器。
    type Reclaimer: TrReclaim + 'de;

    /// 同步借出最多 `demand.max()` 个连续字节对应的段。
    ///
    /// 返回 `None` 表示该读端不支持零拷贝借用，或当前可用量无法满足
    /// `demand`；调用方应回退到 [`TrBuffRead::read_async`]。
    fn try_read_borrowed(
        &mut self,
        demand: &Demand<usize>,
    ) -> Option<SegmRef<'de, u8, Self::Reclaimer>>;
}

/// 异步版本：等待并借出与 `'de` 同寿的连续段。
///
/// `read_borrowed` 的输出左侧是 `Option<SegmRef>`：
///
/// - `Some(Some(segm))`：成功借出；
/// - `Some(None)`：该读端不支持借用（例如 [`OwnedRead`]），调用方应回退到
///   [`TrBuffRead::read_async`]；
/// - 右侧：底层读错误。
///
/// # Safety
///
/// 与 [`TrBuffTryReadBorrowed`] 相同：异步借出的段所引用的内存在 `'de` 内
/// 必须保持有效，不会被底层缓冲复用、覆盖或释放。
pub unsafe trait TrBuffReadBorrowed<'de>: TrBuffTryReadBorrowed<'de> {
    type ReadBorrowedAsync<'f>: TrMayCancel<
            'f,
            MayCancelOutput = SomeOf<Option<SegmRef<'de, u8, Self::Reclaimer>>, Self::Err>,
        >
    where
        Self: 'f,
        'de: 'f,
        Self::Reclaimer: 'f,
        Self::Err: 'f;

    /// 异步等待并借出段；语义同 [`TrBuffTryReadBorrowed::try_read_borrowed`]。
    fn read_borrowed<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadBorrowedAsync<'f>
    where
        'de: 'f,
        Self::Reclaimer: 'f,
        Self::Err: 'f;
}

/// 一个显式关闭零拷贝借用的读端包装。
///
/// 它把 [`TrBuffTryRead`] / [`TrBuffRead`] 原样转发给内层读端，但
/// [`TrBuffTryReadBorrowed::try_read_borrowed`] 恒返回 `None`，从而让解码器
/// 使用 `read_async` + owned 路径。适用于环形缓冲等「段回收后可复用」的读端。
///
/// # Examples
///
/// ```
/// use abs_buff::{Demand, OwnedRead, TrBuffTryRead, TrBuffTryReadBorrowed};
///
/// let data = b"hello";
/// let src: &[u8] = data;
/// let mut owned = OwnedRead::new(src);
/// assert!(owned.try_read_borrowed(&Demand::exactly(5)).is_none());
/// assert!(owned.try_read(&Demand::exactly(5)).pick_left().is_some());
/// ```
pub struct OwnedRead<R> {
    reader_: R,
}

impl<R> OwnedRead<R> {
    /// 包装 `reader`，禁用零拷贝借用。
    pub const fn new(reader: R) -> Self {
        Self { reader_: reader }
    }

    /// 取回内层读端。
    pub fn into_inner(self) -> R {
        self.reader_
    }
}

impl<R> TrBuffTryRead<u8> for OwnedRead<R>
where
    R: TrBuffTryRead<u8>,
{
    type SegmRef<'f>
        = R::SegmRef<'f>
    where
        Self: 'f;

    type Err = R::Err;

    fn try_read<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        self.reader_.try_read(demand)
    }
}

impl<R> TrBuffRead<u8> for OwnedRead<R>
where
    R: TrBuffRead<u8>,
{
    type ReadAsync<'f>
        = R::ReadAsync<'f>
    where
        Self: 'f;

    fn read_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::ReadAsync<'f> {
        self.reader_.read_async(demand)
    }
}

unsafe impl<'de, R> TrBuffTryReadBorrowed<'de> for OwnedRead<R>
where
    R: TrBuffRead<u8>,
{
    type Reclaimer = NoopReclaim;

    fn try_read_borrowed(
        &mut self,
        _demand: &Demand<usize>,
    ) -> Option<SegmRef<'de, u8, Self::Reclaimer>> {
        Option::None
    }
}

unsafe impl<'de, R> TrBuffReadBorrowed<'de> for OwnedRead<R>
where
    R: TrBuffRead<u8>,
{
    type ReadBorrowedAsync<'f>
        = ReadySegm<Option<SegmRef<'de, u8, Self::Reclaimer>>, Self::Err>
    where
        Self: 'f,
        'de: 'f,
        Self::Reclaimer: 'f,
        Self::Err: 'f;

    fn read_borrowed<'f>(&'f mut self, _demand: &'f Demand<usize>) -> Self::ReadBorrowedAsync<'f>
    where
        'de: 'f,
        Self::Reclaimer: 'f,
        Self::Err: 'f,
    {
        ReadySegm::new(SomeOf::new_left(Option::None))
    }
}
