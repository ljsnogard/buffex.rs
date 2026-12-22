//! PEBB 读写错误类型。

use core::{convert::Infallible, fmt};

use abs_buff::error::{ReadErrTag, TrTaggedError, WriteErrTag};

use super::page_::PageNo;

/// PEBB 读端错误。
///
/// 泛型参数 `E` 用来容纳真实 hibernator 自身的错误；没有实质 hibernator
/// （`Blackhole`）时取 [`Infallible`]。数据被黑洞丢弃（或某个 hibernator
/// 层已不再保留）时，由 PEBB 自己产生 [`Lost`](Self::Lost)，游标已经自动
/// 前移到 `next_page` 对应的页边界。
///
/// # Examples
///
/// ```
/// use pebb_mq::PebbConsumerError;
/// let err: PebbConsumerError =
///     PebbConsumerError::Lost { next_page: 3 };
/// assert!(matches!(
///     err,
///     PebbConsumerError::Lost { next_page: 3 },
/// ));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PebbConsumerError<E = Infallible> {
    /// 当前没有可读数据（或同步 `try_read` 需要走异步冷页路径）。
    Drained,
    /// 生产端已关闭且没有更多数据。
    Closing,
    /// 调用方主动取消。
    Cancelled,
    /// 请求的下限超过单页容量，单段永远无法满足。
    Unsatisfiable,
    /// 目标页的活跃 reader 计数达到 30 位上限。
    TooManyReaders {
        /// 触发上限的页号。
        page: PageNo,
    },
    /// 页已不可用；reader 已自动前移到 `next_page` 的页首，下一次读取可继续。
    Lost {
        /// 可以继续读取的下一页页号。
        next_page: PageNo,
    },
    /// 为读者状态分配控制结构时内存不足。
    OutOfMemory,
    /// 真实 hibernator 报告的自身错误。
    Hibernator(E),
}

impl<E: fmt::Display> fmt::Display for PebbConsumerError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Drained => write!(f, "PEBB read side is drained"),
            Self::Closing => write!(f, "PEBB producer is closed"),
            Self::Cancelled => write!(f, "PEBB read cancelled"),
            Self::Unsatisfiable => {
                write!(f, "PEBB read demand cannot fit in one page")
            }
            Self::TooManyReaders { page } => {
                write!(f, "PEBB page {page} reached its reader limit")
            }
            Self::Lost { next_page } => {
                write!(f, "PEBB data before page {next_page} was lost")
            }
            Self::OutOfMemory => write!(f, "PEBB metadata allocation failed"),
            Self::Hibernator(err) => {
                write!(f, "PEBB hibernator read error: {err}")
            }
        }
    }
}

impl<E: fmt::Debug + fmt::Display> core::error::Error for PebbConsumerError<E> {}

impl<E: fmt::Debug + fmt::Display> TrTaggedError<ReadErrTag> for PebbConsumerError<E> {
    fn err_tag(&self) -> ReadErrTag {
        match self {
            Self::Drained => ReadErrTag::Drained,
            Self::Closing => ReadErrTag::Closing,
            Self::Cancelled => ReadErrTag::Cancelled,
            Self::Unsatisfiable
            | Self::TooManyReaders { .. }
            | Self::Lost { .. }
            | Self::OutOfMemory
            | Self::Hibernator(_) => ReadErrTag::Unknown,
        }
    }
}

/// PEBB 写端错误。
///
/// 与 [`PebbConsumerError`] 对称，`E` 容纳真实 hibernator 的错误；黑洞场景
/// 取 [`Infallible`]。
///
/// # Examples
///
/// ```
/// use pebb_mq::PebbProducerError;
/// let err: PebbProducerError = PebbProducerError::Stuffed;
/// assert!(matches!(err, PebbProducerError::Stuffed));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PebbProducerError<E = Infallible> {
    /// 暂时没有可写空间或可分配的页帧，需要稍后重试（异步路径会等待）。
    Stuffed,
    /// 写端已关闭。
    Closing,
    /// 调用方主动取消。
    Cancelled,
    /// 请求的下限超过单页容量。
    Unsatisfiable,
    /// 页帧分配器返回内存不足。
    OutOfMemory,
    /// 真实 hibernator 报告的自身错误。
    Hibernator(E),
}

impl<E: fmt::Display> fmt::Display for PebbProducerError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stuffed => write!(f, "PEBB write side is full or pending"),
            Self::Closing => write!(f, "PEBB writer is closed"),
            Self::Cancelled => write!(f, "PEBB write cancelled"),
            Self::Unsatisfiable => {
                write!(f, "PEBB write demand cannot fit in one page")
            }
            Self::OutOfMemory => write!(f, "PEBB page allocation failed"),
            Self::Hibernator(err) => {
                write!(f, "PEBB hibernator write error: {err}")
            }
        }
    }
}

impl<E: fmt::Debug + fmt::Display> core::error::Error for PebbProducerError<E> {}

impl<E: fmt::Debug + fmt::Display> TrTaggedError<WriteErrTag> for PebbProducerError<E> {
    fn err_tag(&self) -> WriteErrTag {
        match self {
            Self::Stuffed => WriteErrTag::Stuffed,
            Self::Closing => WriteErrTag::Closing,
            Self::Cancelled => WriteErrTag::Cancelled,
            Self::Unsatisfiable | Self::OutOfMemory | Self::Hibernator(_) => WriteErrTag::Unknown,
        }
    }
}
