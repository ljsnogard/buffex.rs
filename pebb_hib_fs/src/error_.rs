//! Hibernator 自身错误。

use std::{convert::Infallible, fmt, io};

use pebb_mq::PageNo;

use buffex::x_deps::abs_buff::{
    IncompleteError, SliceBuffError,
    error::{ReadErrTag, TrTaggedError, WriteErrTag},
};

/// Hibernator 的读写错误。
///
/// 错误本身不持有堆分配的消息字符串，只保存可复制的错误类别；这样同一个
/// I/O 失败可以直接报告给多个等待中的读者，也不会在错误路径产生小块分配。
///
/// # Examples
///
/// ```
/// use pebb_hib_fs::HibernatorError;
///
/// let err = HibernatorError::Closed;
/// assert_eq!(err.to_string(), "hibernator writer is closed");
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HibernatorError {
    /// 底层文件 I/O 失败。
    Io {
        /// 操作系统错误类别。
        kind: io::ErrorKind,
    },
    /// 写端已经关闭。
    Closed,
    /// 操作被取消。
    Cancelled,
    /// 当前配置或页规格不足以容纳 hibernator 自己的页布局。
    PageTooSmall {
        /// 配置的整页字节数。
        page_size: usize,
        /// 至少需要的字节数。
        needed: usize,
    },
    /// 元素是零大小类型；PEBB 构造与 hibernator 创建路径都会拒绝。
    ZeroSizedItem,
    /// 内存页分配失败。
    AllocationFailed,
    /// 页规格尚未设置或无法计算字节布局。
    InvalidLayout,
    /// 写入的页数据元素数与上游页元素容量不一致。
    InvalidPageLength {
        /// 上游页元素容量。
        expected: usize,
        /// 实际传入的元素数。
        got: usize,
    },
    /// 页号不连续。
    UnexpectedPage {
        /// 按写入顺序期望的页号。
        expected: PageNo,
        /// 实际传入的页号。
        got: PageNo,
    },
    /// 一次返回无法连续提供 `Demand.min()` 要求的元素数。
    DemandTooLarge {
        /// 需要连续提供的元素数。
        required: usize,
        /// 单个 hibernator 内存页能提供的元素数。
        capacity: usize,
    },
    /// 编解码器或编码数据不满足当前格式。
    Codec,
    /// 变长编码的单个元素超过切片载荷容量。
    EncodedItemTooLarge {
        /// 单个切片可保存的最大载荷字节数。
        capacity: usize,
    },
    /// 编码器实际写出的字节数与固定步长契约不一致。
    EncodedLengthMismatch {
        /// 按固定步长与元素数计算出的期望字节数。
        expected: usize,
        /// 编码器实际写出的字节数。
        got: usize,
    },
    /// 解码器实际恢复的元素数与请求不一致。
    InvalidDecodedCount {
        /// 期望恢复的元素数。
        expected: usize,
        /// 实际恢复的元素数。
        got: usize,
    },
    /// 文件头、切片头或切片顺序不满足格式约束。
    InvalidFileData,
    /// 页号到文件偏移的转换溢出。
    OffsetOverflow,
    /// 内部状态不满足预期。
    Internal,
    /// I/O 工作线程意外终止。
    WorkerPanicked,
}

impl From<io::Error> for HibernatorError {
    fn from(err: io::Error) -> Self {
        HibernatorError::Io { kind: err.kind() }
    }
}

impl fmt::Display for HibernatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HibernatorError::Io { kind } => {
                write!(f, "hibernator I/O error ({kind:?})")
            }
            HibernatorError::Closed => write!(f, "hibernator writer is closed"),
            HibernatorError::Cancelled => write!(f, "hibernator operation cancelled"),
            HibernatorError::PageTooSmall { page_size, needed } => write!(
                f,
                "hibernator page size {page_size} is too small for its layout ({needed} bytes needed)"
            ),
            HibernatorError::ZeroSizedItem => {
                write!(f, "hibernator does not support zero-sized items")
            }
            HibernatorError::AllocationFailed => {
                write!(f, "hibernator could not allocate a memory page")
            }
            HibernatorError::InvalidLayout => {
                write!(f, "hibernator page layout is not available")
            }
            HibernatorError::InvalidPageLength { expected, got } => {
                write!(
                    f,
                    "hibernator page length mismatch: expected {expected}, got {got}"
                )
            }
            HibernatorError::UnexpectedPage { expected, got } => {
                write!(
                    f,
                    "hibernator page order mismatch: expected {expected}, got {got}"
                )
            }
            HibernatorError::DemandTooLarge { required, capacity } => write!(
                f,
                "hibernator cannot provide {required} contiguous items, one memory page holds {capacity}"
            ),
            HibernatorError::Codec => write!(f, "hibernator codec failed"),
            HibernatorError::EncodedItemTooLarge { capacity } => write!(
                f,
                "hibernator encoded item exceeds slice payload capacity {capacity}"
            ),
            HibernatorError::EncodedLengthMismatch { expected, got } => write!(
                f,
                "hibernator encoder wrote {got} bytes, expected {expected}"
            ),
            HibernatorError::InvalidDecodedCount { expected, got } => write!(
                f,
                "hibernator decoder produced {got} items, expected {expected}"
            ),
            HibernatorError::InvalidFileData => {
                write!(f, "hibernator file data does not match its declared format")
            }
            HibernatorError::OffsetOverflow => {
                write!(f, "hibernator page offset overflow")
            }
            HibernatorError::Internal => write!(f, "hibernator internal state error"),
            HibernatorError::WorkerPanicked => {
                write!(f, "hibernator I/O worker terminated unexpectedly")
            }
        }
    }
}

impl std::error::Error for HibernatorError {}

impl From<Infallible> for HibernatorError {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl From<SliceBuffError<ReadErrTag>> for HibernatorError {
    fn from(_: SliceBuffError<ReadErrTag>) -> Self {
        HibernatorError::Codec
    }
}

impl From<SliceBuffError<WriteErrTag>> for HibernatorError {
    fn from(_: SliceBuffError<WriteErrTag>) -> Self {
        HibernatorError::Codec
    }
}

impl From<IncompleteError<SliceBuffError<ReadErrTag>>> for HibernatorError {
    fn from(err: IncompleteError<SliceBuffError<ReadErrTag>>) -> Self {
        match err {
            IncompleteError::Io { err, .. } => err.into(),
            IncompleteError::Unsatisfied { .. } => HibernatorError::Codec,
        }
    }
}

impl From<IncompleteError<SliceBuffError<WriteErrTag>>> for HibernatorError {
    fn from(err: IncompleteError<SliceBuffError<WriteErrTag>>) -> Self {
        match err {
            IncompleteError::Io { err, .. } => err.into(),
            IncompleteError::Unsatisfied { .. } => HibernatorError::Codec,
        }
    }
}

impl From<IncompleteError<HibernatorError>> for HibernatorError {
    fn from(err: IncompleteError<HibernatorError>) -> Self {
        match err {
            IncompleteError::Io { err, .. } => err,
            IncompleteError::Unsatisfied { .. } => HibernatorError::Codec,
        }
    }
}

impl TrTaggedError<WriteErrTag> for HibernatorError {
    fn err_tag(&self) -> WriteErrTag {
        match self {
            HibernatorError::Cancelled => WriteErrTag::Cancelled,
            HibernatorError::Closed => WriteErrTag::Closing,
            _ => WriteErrTag::Propagated,
        }
    }
}
