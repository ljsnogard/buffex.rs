//! Hibernator 的内存页配置。

use std::fmt;

use pebb_mq::PageSize;

/// Hibernator 的内存预算配置。
///
/// `page_size` 是 hibernator **自己的**整页字节数：它与上游 PEBB 的
/// [`PageSize`] 使用同一个类型，但指的是 hibernator 的页布局（含它自己的页头），
/// 不必与上游 PEBB 页大小相同。一个 hibernator 内存页只用一次标准大小的页分配
/// 申请，页内的缓存元数据、空闲链表和 LRU 链表都放在页头里。
///
/// `memory_pages` 是 hibernator 的全部内存页数量，**包含**：
///
/// * 1 页控制页（共享状态、等待队列和缓存链表的页头）；
/// * 1 页写端暂存页；
/// * 其余页用于读端缓存；返回值 `Page` 借出的窗口仍占着这些页，直到读者释放。
///
/// 因此至少需要 3 页。`page_size` 必须是 1KiB..=4GiB 之间且为 2 的幂。
///
/// # Examples
///
/// ```
/// use pebb_mq::PageSize;
/// use buffex_hibernator::HibernatorConfig;
///
/// let cfg = HibernatorConfig::new(PageSize::Z4KB, 8).unwrap();
/// assert_eq!(cfg.page_size(), PageSize::Z4KB);
/// assert_eq!(cfg.memory_pages(), 8);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HibernatorConfig {
    page_size_: PageSize,
    memory_pages_: usize,
}

impl HibernatorConfig {
    /// 以 hibernator 页大小与总页数构造配置。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageSize;
    /// use buffex_hibernator::HibernatorConfig;
    ///
    /// assert!(HibernatorConfig::new(PageSize::Z1KB, 2).is_err());
    /// assert!(HibernatorConfig::new(PageSize::new(1000), 4).is_err());
    /// assert!(HibernatorConfig::new(PageSize::Z1KB, 4).is_ok());
    /// ```
    pub const fn new(
        page_size: PageSize,
        memory_pages: usize,
    ) -> Result<Self, HibernatorConfigError> {
        let bytes = page_size.bytes();
        if bytes < PageSize::MIN_BYTES
            || (bytes as u64) > PageSize::MAX_BYTES
            || !bytes.is_power_of_two()
        {
            return Result::Err(HibernatorConfigError::InvalidPageSize { bytes });
        }
        if memory_pages < 3 {
            return Result::Err(HibernatorConfigError::TooFewMemoryPages { memory_pages });
        }
        Result::Ok(HibernatorConfig {
            page_size_: page_size,
            memory_pages_: memory_pages,
        })
    }

    /// Hibernator 自有的整页大小（含 hibernator 页头）。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageSize;
    /// use buffex_hibernator::HibernatorConfig;
    ///
    /// let cfg = HibernatorConfig::new(PageSize::Z4KB, 4).unwrap();
    /// assert_eq!(cfg.page_size(), PageSize::Z4KB);
    /// ```
    pub const fn page_size(self) -> PageSize {
        self.page_size_
    }

    /// 内存页总数（含控制页、写端暂存页与已借出的缓存页）。
    ///
    /// # Examples
    ///
    /// ```
    /// use pebb_mq::PageSize;
    /// use buffex_hibernator::HibernatorConfig;
    ///
    /// let cfg = HibernatorConfig::new(PageSize::Z4KB, 4).unwrap();
    /// assert_eq!(cfg.memory_pages(), 4);
    /// ```
    pub const fn memory_pages(self) -> usize {
        self.memory_pages_
    }
}

/// Hibernator 配置错误。
///
/// # Examples
///
/// ```
/// use pebb_mq::PageSize;
/// use buffex_hibernator::HibernatorConfig;
///
/// let err = HibernatorConfig::new(PageSize::Z1KB, 2).unwrap_err();
/// assert!(err.to_string().contains("at least 3"));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HibernatorConfigError {
    /// 页大小不在 1KiB..=4GiB 范围内或不是 2 的幂。
    InvalidPageSize {
        /// 传入的字节数。
        bytes: usize,
    },
    /// 总内存页数少于 3。
    TooFewMemoryPages {
        /// 传入的页数。
        memory_pages: usize,
    },
}

impl fmt::Display for HibernatorConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HibernatorConfigError::InvalidPageSize { bytes } => {
                write!(f, "invalid hibernator page size: {bytes} bytes")
            }
            HibernatorConfigError::TooFewMemoryPages { memory_pages } => write!(
                f,
                "hibernator needs at least 3 memory pages, got {memory_pages}"
            ),
        }
    }
}

impl std::error::Error for HibernatorConfigError {}
