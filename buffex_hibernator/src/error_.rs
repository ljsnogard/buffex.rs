//! Hibernator 自身错误。

use std::{fmt, io};

use pebb_mq::PageNo;

/// Hibernator 的读写错误。
///
/// 错误本身不持有堆分配的消息字符串，只保存可复制的错误类别；这样同一个
/// I/O 失败可以直接报告给多个等待中的读者，也不会在错误路径产生小块分配。
///
/// # Examples
///
/// ```
/// use buffex_hibernator::HibernatorError;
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
    /// 被暂存的元素是零大小类型。
    ZeroSizedItem,
    /// 内存页分配失败。
    AllocationFailed,
    /// 页规格尚未设置或无法计算字节布局。
    InvalidLayout,
    /// 写入的页元素数与上游页容量不一致。
    InvalidPageLength {
        /// 上游页容量。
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
    /// 一次返回无法连续提供 `Demand.min()` 要求的数量。
    DemandTooLarge {
        /// 需要连续提供的元素数。
        required: usize,
        /// 单个 hibernator 内存页能提供的元素数。
        capacity: usize,
    },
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
