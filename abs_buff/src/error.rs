use core::fmt;

pub trait TrErrTag
where
    Self: Clone + Copy + Eq + Ord + PartialEq + PartialOrd
        + fmt::Debug + fmt::Display,
{}

pub trait TrReadErrTag<T>
where
    Self: TrErrTag,
    T: TrErrTag,
{
    fn into_read_err_tag(self) -> T;
}

pub trait TrWriteErrTag<T>
where
    Self: TrErrTag,
    T: TrErrTag,
{
    fn into_write_err_tag(self) -> T;
}

pub trait TrErrorWrapper<E, T>
where
    Self: core::error::Error
        + AsRef<Self::PropagatedError>
        + AsMut<Self::PropagatedError>,
    E: TrTaggedError<T>,
    T: TrErrTag,
{
    type PropagatedError: core::error::Error;

    fn propagated_err(self) -> Result<Self::PropagatedError, Self>
    where
        Self: Sized;
}

pub trait TrTaggedError<TyTag>
where
    Self: core::error::Error,
    TyTag: TrErrTag,
{
    fn err_tag(&self) -> TyTag;
}

/// 「全量读写」未完成时返回的错误。
///
/// [`TrBuffRead::read_all_async`](crate::TrBuffRead::read_all_async) 与
/// [`TrBuffWrite::write_all_async`](crate::TrBuffWrite::write_all_async) 的契约是
/// **要么把目标的全部容量读满 / 写满，要么报错**。底层设备自己的错误与「设备没有
/// 报错、但无法再按要求推进」都收敛到本类型，并统一携带**实际完成的元素数**。
///
/// 标签映射：
///
/// - [`IncompleteError::Unsatisfied`] → [`ReadErrTag::Unsatisfied`] /
///   [`WriteErrTag::Unsatisfied`]；
/// - [`IncompleteError::Io`] → 透传内部设备错误的标签。
///
/// # Examples
///
/// ```
/// use core::convert::Infallible;
///
/// use abs_buff::error::{
///     IncompleteError,
///     ReadErrTag,
///     TaggedError,
///     TrTaggedError,
/// };
///
/// let err = IncompleteError::<TaggedError<Infallible, ReadErrTag>>::Unsatisfied {
///     done: 3usize,
///     expected: 8usize,
/// };
/// assert_eq!(err.done(), 3usize);
/// assert_eq!(err.expected(), Option::Some(8usize));
/// assert_eq!(err.err_tag(), ReadErrTag::Unsatisfied);
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IncompleteError<E> {
    /// 设备没有报错，但全量 IO 无法再推进：`done` 已完成，`expected` 是要求的总量。
    Unsatisfied {
        /// 实际完成的元素数。
        done: usize,
        /// 要求完成的元素总数。
        expected: usize,
    },

    /// 底层设备报错：`done` 是报错前已完成的元素数。
    Io {
        /// 实际完成的元素数。
        done: usize,
        /// 底层设备错误。
        err: E,
    },
}

impl<E> IncompleteError<E> {
    /// 实际完成的元素数。
    ///
    /// # Examples
    ///
    /// ```
    /// use abs_buff::error::IncompleteError;
    ///
    /// let err = IncompleteError::<()>::Io { done: 2usize, err: () };
    /// assert_eq!(err.done(), 2usize);
    /// ```
    pub const fn done(&self) -> usize {
        match self {
            Self::Unsatisfied { done, .. } | Self::Io { done, .. } => *done,
        }
    }

    /// 要求完成的元素总数；只有 [`IncompleteError::Unsatisfied`] 记录该值。
    pub const fn expected(&self) -> Option<usize> {
        match self {
            Self::Unsatisfied { expected, .. } => Option::Some(*expected),
            Self::Io { .. } => Option::None,
        }
    }

    /// 底层设备错误；[`IncompleteError::Unsatisfied`] 返回 `None`。
    pub const fn io_err(&self) -> Option<&E> {
        match self {
            Self::Unsatisfied { .. } => Option::None,
            Self::Io { err, .. } => Option::Some(err),
        }
    }
}

impl<E> core::fmt::Display for IncompleteError<E>
where
    E: core::fmt::Display,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Unsatisfied { done, expected } => {
                write!(f, "incomplete buffered IO: {done} of {expected} elements")
            }
            Self::Io { done, err } => {
                write!(f, "buffered IO failed after {done} elements: {err}")
            }
        }
    }
}

impl<E> core::error::Error for IncompleteError<E>
where
    E: core::error::Error,
{
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Unsatisfied { .. } => Option::None,
            Self::Io { err, .. } => err.source(),
        }
    }
}

impl<E> TrTaggedError<ReadErrTag> for IncompleteError<E>
where
    E: core::error::Error + TrTaggedError<ReadErrTag>,
{
    fn err_tag(&self) -> ReadErrTag {
        match self {
            Self::Unsatisfied { .. } => ReadErrTag::Unsatisfied,
            Self::Io { err, .. } => err.err_tag(),
        }
    }
}

impl<E> TrTaggedError<WriteErrTag> for IncompleteError<E>
where
    E: core::error::Error + TrTaggedError<WriteErrTag>,
{
    fn err_tag(&self) -> WriteErrTag {
        match self {
            Self::Unsatisfied { .. } => WriteErrTag::Unsatisfied,
            Self::Io { err, .. } => err.err_tag(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum IoErrTag {
    Read(ReadErrTag),
    Write(WriteErrTag),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ReadErrTag {
    /// No more data availale and the read end is closed
    Closing,

    /// Temporarily no available data in buffer, should retry later
    Drained,

    /// There is data to read but cannot satisfy the demand.
    Unsatisfied,

    /// Operation cancelled by token during async task running.
    Cancelled,

    /// Error is from propagated.
    Propagated,

    /// Error exists but we don't know it
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum WriteErrTag {
    /// The more space available for writing and the write end is closed.
    Closing,

    /// Operation cancelled by token during async task running.
    Cancelled,

    /// Error is propagated.
    Propagated,

    /// Error exists but we don't know it, should no longer trying.
    Unknown,

    /// Temporarily no available space in buffer to write, should retry later.
    Stuffed,

    /// There is data to read but cannot satisfy the demand.
    Unsatisfied,
}

impl IoErrTag {
    pub const fn should_terminate(&self) -> bool {
        match self {
            IoErrTag::Read(r) => r.should_terminate(),
            IoErrTag::Write(w) => w.should_terminate(),
        }
    }
}
impl TrErrTag for IoErrTag {}
impl From<ReadErrTag> for IoErrTag {
    fn from(value: ReadErrTag) -> Self {
        IoErrTag::Read(value)
    }
}
impl From<WriteErrTag> for IoErrTag {
    fn from(value: WriteErrTag) -> Self {
        IoErrTag::Write(value)
    }
}

impl core::fmt::Display for IoErrTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IoErrTag::Read(r) => r.fmt(f),
            IoErrTag::Write(w) => w.fmt(f),
        }
    }
}

impl ReadErrTag {
    pub const fn should_terminate(&self) -> bool {
        matches!(
            self,
            Self::Closing | Self::Cancelled | Self::Propagated | Self::Unknown
        )
    }
}
impl TrErrTag for ReadErrTag {}
impl TrReadErrTag<Self> for ReadErrTag  {
    fn into_read_err_tag(self) -> Self {
        self
    }
}
impl core::fmt::Display for ReadErrTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadErrTag::Closing     => write!(f, "ReadErrTag::Closing"),
            ReadErrTag::Cancelled   => write!(f, "ReadErrTag::Cancelled"),
            ReadErrTag::Propagated  => write!(f, "ReadErrTag::Propagated"),
            ReadErrTag::Unknown     => write!(f, "ReadErrTag::Unknown"),
            // retriable
            ReadErrTag::Drained     => write!(f, "ReadErrTag::Drained"),
            ReadErrTag::Unsatisfied => write!(f, "ReadErrTag::Unsatisfied"),
        }
    }
}

impl WriteErrTag {
    pub const fn should_terminate(&self) -> bool {
        matches!(
            self,
            Self::Closing | Self::Cancelled | Self::Propagated | Self::Unknown
        )
    }
}
impl TrErrTag for WriteErrTag {}
impl TrWriteErrTag<Self> for WriteErrTag {
    fn into_write_err_tag(self) -> Self {
        self
    }
}
impl core::fmt::Display for WriteErrTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteErrTag::Closing     => write!(f, "WriteErrTag::Closing"),
            WriteErrTag::Cancelled   => write!(f, "WriteErrTag::Cancelled"),
            WriteErrTag::Propagated  => write!(f, "WriteErrTag::Propagated"),
            WriteErrTag::Unknown     => write!(f, "WriteErrTag::Unknown"),
            // -- retriable
            WriteErrTag::Stuffed     => write!(f, "WriteErrTag::Stuffed"),
            WriteErrTag::Unsatisfied => write!(f, "WriteErrTag::Unsatisfied"),
        }
    }
}

#[derive(Debug)]
pub struct TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    err_: TyErr,
    tag_: TyTag,
}

impl<TyErr, TyTag> TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    pub const fn new(err: TyErr, tag: TyTag) -> Self {
        TaggedError { err_: err, tag_: tag }
    }

    pub const fn tag(&self) -> TyTag {
        self.tag_
    }

    pub const fn err(&self) -> &TyErr {
        &self.err_
    }
}

impl<TyErr, TyTag> From<(TyErr, TyTag)> for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn from(value: (TyErr, TyTag)) -> Self {
        let (err, tag) = value;
        TaggedError { err_: err, tag_: tag }
    }
}

impl<TyErr, TyTag> core::fmt::Display for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Display::fmt(&self.err_, f)
    }
}

impl<TyErr, TyTag> core::error::Error for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        self.err_.source()
    }
}

impl<TyErr, TyTag> TrTaggedError<TyTag> for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn err_tag(&self) -> TyTag {
        self.tag_
    }
}

impl<TyErr, TyTag> AsRef<TyErr> for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn as_ref(&self) -> &TyErr {
        &self.err_
    }
}

impl<TyErr, TyTag> AsMut<TyErr> for TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    fn as_mut(&mut self) -> &mut TyErr {
        &mut self.err_
    }
}

impl<TyErr, TyTag> TrErrorWrapper<TaggedError<TyErr, TyTag>, TyTag> for
    TaggedError<TyErr, TyTag>
where
    TyErr: core::error::Error,
    TyTag: TrErrTag,
{
    type PropagatedError = TyErr;

    fn propagated_err(self) -> Result<Self::PropagatedError, Self>
    where
        Self: Sized
    {
        Result::Ok(self.err_)
    }
}
