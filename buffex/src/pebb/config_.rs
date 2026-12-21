//! PEBB 配置：页大小、页数上限与警戒水位。

use core::{
    fmt,
    ops::{Shl, ShlAssign, Shr, ShrAssign},
};

/// 单页分配的字节数（包含页头）。
///
/// `PageSize` 只是字节数的轻量包装；页大小是否落在 1KiB..=4GiB 之间、是否为
/// 2 的幂，由 PEBB 的工厂方法在构造时校验。预定义常量、[`new`](Self::new) 和
/// 左移/右移操作都可用于构造或缩放页大小。
/// `<<`/`>>` 运算符用于运行时；需要在常量上下文中位移时使用
/// [`shl`](Self::shl)/[`shr`](Self::shr)。
///
/// # Examples
///
/// ```
/// use buffex::pebb::PageSize;
///
/// assert_eq!(PageSize::Z1KB.bytes(), 1024);
/// assert_eq!(PageSize::Z1MB.bytes(), 1 << 20);
/// assert_eq!(PageSize::Z1KB << 1, PageSize::Z2KB);
/// assert_eq!(PageSize::Z2KB >> 1, PageSize::Z1KB);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSize(usize);

impl PageSize {
    /// PEBB 工厂接受的最小页大小（1KiB）。
    pub const MIN_BYTES: usize = 1024;
    /// PEBB 工厂接受的最大页大小（4GiB，按 `u64` 表示以便 32 位平台也能编译）。
    pub const MAX_BYTES: u64 = 1u64 << 32;

    /// 1KiB 页大小。
    pub const Z1KB: Self = Self(1usize << 10);
    /// 2KiB 页大小。
    pub const Z2KB: Self = Self(1usize << 11);
    /// 4KiB 页大小。
    pub const Z4KB: Self = Self(1usize << 12);
    /// 8KiB 页大小。
    pub const Z8KB: Self = Self(1usize << 13);
    /// 16KiB 页大小。
    pub const Z16KB: Self = Self(1usize << 14);
    /// 32KiB 页大小。
    pub const Z32KB: Self = Self(1usize << 15);
    /// 64KiB 页大小。
    pub const Z64KB: Self = Self(1usize << 16);
    /// 128KiB 页大小。
    pub const Z128KB: Self = Self(1usize << 17);
    /// 256KiB 页大小。
    pub const Z256KB: Self = Self(1usize << 18);
    /// 512KiB 页大小。
    pub const Z512KB: Self = Self(1usize << 19);
    /// 1MiB 页大小。
    pub const Z1MB: Self = Self(1usize << 20);
    /// 2MiB 页大小。
    pub const Z2MB: Self = Self(1usize << 21);
    /// 4MiB 页大小。
    pub const Z4MB: Self = Self(1usize << 22);
    /// 8MiB 页大小。
    pub const Z8MB: Self = Self(1usize << 23);
    /// 16MiB 页大小。
    pub const Z16MB: Self = Self(1usize << 24);
    /// 32MiB 页大小。
    pub const Z32MB: Self = Self(1usize << 25);
    /// 64MiB 页大小。
    pub const Z64MB: Self = Self(1usize << 26);
    /// 128MiB 页大小。
    pub const Z128MB: Self = Self(1usize << 27);
    /// 256MiB 页大小。
    pub const Z256MB: Self = Self(1usize << 28);
    /// 512MiB 页大小。
    pub const Z512MB: Self = Self(1usize << 29);
    /// 1GiB 页大小。
    pub const Z1GB: Self = Self(1usize << 30);
    /// 2GiB 页大小。
    pub const Z2GB: Self = Self(1usize << 31);
    /// 4GiB 页大小（仅 64 位平台可表示）。
    #[cfg(target_pointer_width = "64")]
    pub const Z4GB: Self = Self(1usize << 32);

    /// 从字节数构造页大小，不做合法性校验。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    ///
    /// let size = PageSize::new(4096);
    /// assert_eq!(size.bytes(), 4096);
    /// assert_eq!(PageSize::new(1000).bytes(), 1000);
    /// ```
    pub const fn new(bytes: usize) -> Self {
        PageSize(bytes)
    }

    /// 返回页大小（字节，含页头）。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    /// assert_eq!(PageSize::Z1KB.bytes(), 1024);
    /// ```
    pub const fn bytes(self) -> usize {
        self.0
    }

    /// 左移 `bits` 位（乘以 2 的 `bits` 次方），可在常量上下文中使用。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    /// assert_eq!(PageSize::Z1KB.shl(2), PageSize::Z4KB);
    /// ```
    pub const fn shl(self, bits: u32) -> Self {
        PageSize(self.0 << bits)
    }

    /// 右移 `bits` 位（除以 2 的 `bits` 次方），可在常量上下文中使用。
    ///
    /// # Examples
    ///
    /// ```
    /// use buffex::pebb::PageSize;
    /// assert_eq!(PageSize::Z4KB.shr(2), PageSize::Z1KB);
    /// ```
    pub const fn shr(self, bits: u32) -> Self {
        PageSize(self.0 >> bits)
    }
}

impl Shl<u32> for PageSize {
    type Output = Self;

    fn shl(self, rhs: u32) -> Self::Output {
        PageSize(self.0 << rhs)
    }
}

impl Shr<u32> for PageSize {
    type Output = Self;

    fn shr(self, rhs: u32) -> Self::Output {
        PageSize(self.0 >> rhs)
    }
}

impl ShlAssign<u32> for PageSize {
    fn shl_assign(&mut self, rhs: u32) {
        *self = PageSize(self.0 << rhs);
    }
}

impl ShrAssign<u32> for PageSize {
    fn shr_assign(&mut self, rhs: u32) {
        *self = PageSize(self.0 >> rhs);
    }
}

/// 校验 PEBB 工厂收到的页大小。
///
/// `PageSize` 本身允许表示任意 `usize`；1KiB..=4GiB 与 2 的幂约束只在这里检查。
pub(crate) fn validate_page_size_(page_size: PageSize) -> Result<(), PebbConfigError> {
    let bytes = page_size.bytes();
    if bytes < PageSize::MIN_BYTES
        || (bytes as u64) > PageSize::MAX_BYTES
        || !bytes.is_power_of_two()
    {
        return Result::Err(PebbConfigError::InvalidPageSize { bytes });
    }
    Result::Ok(())
}

/// PEBB 的构造配置。
///
/// `PebbConfig::new` 只校验页数上限；页大小是否满足 1KiB..=4GiB 且为 2 的幂
/// 由 [`Pebb`](super::Pebb) 的工厂方法在构造时校验。
///
/// # Examples
///
/// ```
/// use buffex::pebb::{PageSize, PebbConfig};
/// let cfg = PebbConfig::new(PageSize::Z1KB, 4).unwrap();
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
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8).unwrap();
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
    /// let cfg = PebbConfig::new(PageSize::Z1KB, 8)
    ///     .unwrap()
    ///     .with_high_water(6);
    /// assert!(cfg.is_ok());
    /// let bad = PebbConfig::new(PageSize::Z1KB, 8)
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
/// use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig, PebbConfigError};
/// let cfg = PebbConfig::new(PageSize::new(1000), 2).expect("max_pages 合法");
/// assert!(matches!(
///     Pebb::<u8>::new(cfg, Blackhole::new()),
///     Err(PebbConfigError::InvalidPageSize { bytes: 1000 }),
/// ));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PebbConfigError {
    /// Pebb 工厂方法收到的页大小不是 1KiB..=4GiB 之间的 2 的幂。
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
