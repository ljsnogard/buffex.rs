//! PEBB 配置：页大小、页数上限与警戒水位。

use core::fmt;

/// 单页分配的字节数，必须是 1KiB..=4GiB 之间的 2 的幂。
///
/// 该大小**包含页头**；页头之后的数据区按元素类型对齐划分。
///
/// # Examples
///
/// ```
/// use buffex::pebb::PageSize;
///
/// let size = PageSize::try_new(1024).expect("valid page size");
/// assert_eq!(size.bytes(), 1024);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSize(usize);

impl PageSize {
    /// 允许的最小页大小（1KiB）。
    pub const MIN_BYTES: usize = 1024;
    /// 允许的最大页大小（4GiB，按 `u64` 表示以便 32 位平台也能编译）。
    pub const MAX_BYTES: u64 = 1u64 << 32;

    /// 从字节数构造页大小。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    ///
    /// let size = PageSize::try_new(4096usize).expect("4KiB 是合法的页大小");
    /// assert_eq!(size.bytes(), 4096usize);
    /// assert!(PageSize::try_new(1000usize).is_err());
    /// ```
    pub fn try_new(bytes: usize) -> Result<Self, PebbConfigError> {
        if bytes < Self::MIN_BYTES || (bytes as u64) > Self::MAX_BYTES || !bytes.is_power_of_two() {
            return Result::Err(PebbConfigError::InvalidPageSize { bytes });
        }
        Result::Ok(PageSize(bytes))
    }

    /// 返回页大小（字节，含页头）。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    /// let size = PageSize::try_new(2048).unwrap();
    /// assert_eq!(size.bytes(), 2048);
    /// ```
    pub const fn bytes(self) -> usize {
        self.0
    }
}

/// PEBB 的构造配置。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{PageSize, PebbConfig};
/// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 4).unwrap();
/// let _ = cfg;
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PebbConfig {
    page_size_: PageSize,
    max_pages_: usize,
    high_water_: usize,
}

impl PebbConfig {
    /// 以页大小和页数上限构造配置，水位默认取 `max_pages / 2`。
    ///
    /// 至少需要 2 页，保证高水位与硬上限之间留有一页余量。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::{PageSize, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8).unwrap();
    /// assert!(cfg.with_high_water(4).is_ok());
    /// ```
    pub fn new(page_size: PageSize, max_pages: usize) -> Result<Self, PebbConfigError> {
        if max_pages < 2 {
            return Result::Err(PebbConfigError::MaxPagesTooSmall { max_pages });
        }
        Ok(Self {
            page_size_: page_size,
            max_pages_: max_pages,
            high_water_: max_pages / 2,
        })
    }

    /// 覆盖警戒水位。水位必须满足 `1 <= high_water < max_pages`。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::{PageSize, PebbConfig};
    ///
    /// let cfg = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8)
    ///     .unwrap()
    ///     .with_high_water(6);
    /// assert!(cfg.is_ok());
    /// let bad = PebbConfig::new(PageSize::try_new(1024).unwrap(), 8)
    ///     .unwrap()
    ///     .with_high_water(8);
    /// assert!(bad.is_err());
    /// ```
    pub fn with_high_water(mut self, high_water: usize) -> Result<Self, PebbConfigError> {
        if high_water == 0 || high_water >= self.max_pages_ {
            return Result::Err(PebbConfigError::InvalidHighWater {
                high_water,
                max_pages: self.max_pages_,
            });
        }
        self.high_water_ = high_water;
        Ok(self)
    }

    pub(crate) const fn page_size_(self) -> PageSize {
        self.page_size_
    }

    pub(crate) const fn max_pages_(self) -> usize {
        self.max_pages_
    }

    pub(crate) const fn high_water_(self) -> usize {
        self.high_water_
    }
}

/// PEBB 配置或构造错误。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{PageSize, PebbConfigError};
/// assert!(matches!(
///     PageSize::try_new(1000),
///     Err(PebbConfigError::InvalidPageSize { .. }),
/// ));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PebbConfigError {
    /// 页大小不是 1KiB..=4GiB 之间的 2 的幂。
    InvalidPageSize {
        /// 调用方给出的字节数。
        bytes: usize,
    },
    /// `max_pages` 小于 2。
    MaxPagesTooSmall {
        /// 调用方给出的页数上限。
        max_pages: usize,
    },
    /// 水位为 0，或不小于页数上限。
    InvalidHighWater {
        /// 调用方给出的水位。
        high_water: usize,
        /// 配置中的页数上限。
        max_pages: usize,
    },
    /// 元素类型是零大小类型，无法按页存放。
    ZeroSizedItem,
    /// 元素对齐要求大于整页分配大小。
    AlignmentTooLarge {
        /// `align_of::<T>()`。
        align: usize,
        /// 页字节数。
        page_size: usize,
    },
    /// 一页连一个元素都放不下。
    ItemTooLarge {
        /// `size_of::<T>()`。
        item_size: usize,
        /// 页字节数。
        page_size: usize,
    },
    /// 单页元素数超出页头 `AtomicU32` 的计数范围。
    CapacityOverflow,
}

impl fmt::Display for PebbConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPageSize { bytes } => {
                write!(f, "invalid PEBB page size: {bytes} bytes")
            }
            Self::MaxPagesTooSmall { max_pages } => {
                write!(f, "PEBB max_pages must be at least 2, got {max_pages}")
            }
            Self::InvalidHighWater {
                high_water,
                max_pages,
            } => write!(
                f,
                "PEBB high_water must be in 1..{max_pages}, got {high_water}"
            ),
            Self::ZeroSizedItem => {
                write!(f, "PEBB does not support zero-sized item types")
            }
            Self::AlignmentTooLarge { align, page_size } => write!(
                f,
                "item alignment {align} is larger than PEBB page size {page_size}"
            ),
            Self::ItemTooLarge {
                item_size,
                page_size,
            } => write!(
                f,
                "item size {item_size} does not fit in PEBB page size {page_size}"
            ),
            Self::CapacityOverflow => {
                write!(f, "PEBB page capacity exceeds u32 counter range")
            }
        }
    }
}

impl core::error::Error for PebbConfigError {}
