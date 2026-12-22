//! `pebb_hib_fs` 数据文件的落盘格式定义。
//!
//! 文件由一个固定 64 字节的文件头、以及其后的数据区组成：
//!
//! * 等长格式：数据区是连续的固定大小上游页，页内按元素固定步长直接寻址；
//! * 变长格式：数据区按固定槽位切成切片，每个切片由 32 字节切片头与固定
//!   载荷容量组成；切片头记录上游页号、起始元素下标、元素数量与载荷长度。

use pebb_mq::PageNo;

use crate::error_::HibernatorError;

/// 文件头固定字节数。
pub(crate) const FILE_HEADER_BYTES_: usize = 64;

/// 文件头魔数。
pub(crate) const FILE_MAGIC_: [u8; 8] = *b"PEBBHIB\0";

/// 当前文件格式版本。
pub(crate) const FILE_VERSION_: u32 = 1;

/// 变长格式切片头的固定字节数。
pub(crate) const SLICE_HEADER_BYTES_: usize = 32;

/// 单页元素编码后的布局模式。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FileFormat_ {
    /// 每个元素编码为固定 `stride_` 字节；单页数据占 `page_bytes_` 字节。
    Fixed {
        /// 单个元素编码后的固定字节数。
        stride_: usize,
        /// 单个上游页编码后的字节数。
        page_bytes_: usize,
    },
    /// 元素编码长度可变；单页数据按固定槽位切片保存。
    Variable {
        /// 每个切片可用于载荷的最大字节数。
        slice_payload_bytes_: usize,
        /// 每个切片头的字节数。
        slice_header_bytes_: usize,
    },
}

impl FileFormat_ {
    /// 编码为 64 字节文件头。
    pub(crate) fn encode_header_(
        self,
        items_per_page: usize,
        item_size: usize,
    ) -> Result<[u8; FILE_HEADER_BYTES_], HibernatorError> {
        let mode = match self {
            FileFormat_::Fixed { .. } => 0u32,
            FileFormat_::Variable { .. } => 1u32,
        };
        let (stride, page_bytes, slice_payload, slice_header) = match self {
            FileFormat_::Fixed {
                stride_,
                page_bytes_,
            } => (stride_, page_bytes_, 0usize, 0usize),
            FileFormat_::Variable {
                slice_payload_bytes_,
                slice_header_bytes_,
            } => (0usize, 0usize, slice_payload_bytes_, slice_header_bytes_),
        };
        let mut out = [0u8; FILE_HEADER_BYTES_];
        out[0..8].copy_from_slice(&FILE_MAGIC_);
        out[8..12].copy_from_slice(&FILE_VERSION_.to_le_bytes());
        out[12..16].copy_from_slice(&mode.to_le_bytes());
        out[16..24].copy_from_slice(&to_u64_(items_per_page)?);
        out[24..32].copy_from_slice(&to_u64_(stride)?);
        out[32..40].copy_from_slice(&to_u64_(page_bytes)?);
        out[40..48].copy_from_slice(&to_u64_(slice_payload)?);
        out[48..56].copy_from_slice(&to_u64_(slice_header)?);
        out[56..64].copy_from_slice(&to_u64_(item_size)?);
        Result::Ok(out)
    }

    /// 当前模式是否为等长格式。
    pub(crate) const fn is_fixed_(self) -> bool {
        matches!(self, FileFormat_::Fixed { .. })
    }
}

fn to_u64_(value: usize) -> Result<[u8; 8], HibernatorError> {
    let value = u64::try_from(value).map_err(|_| HibernatorError::OffsetOverflow)?;
    Result::Ok(value.to_le_bytes())
}

/// 变长格式切片头。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SliceHeader_ {
    /// 切片所属上游页号。
    pub(crate) page_: PageNo,
    /// 切片首元素在页内的下标。
    pub(crate) first_item_: u64,
    /// 切片包含的完整元素数量。
    pub(crate) item_count_: u64,
    /// 切片载荷实际使用的字节数。
    pub(crate) payload_len_: u64,
}

impl SliceHeader_ {
    /// 把切片头编码为 32 字节。
    pub(crate) fn encode_(self) -> [u8; SLICE_HEADER_BYTES_] {
        let mut out = [0u8; SLICE_HEADER_BYTES_];
        out[0..8].copy_from_slice(&self.page_.to_le_bytes());
        out[8..16].copy_from_slice(&self.first_item_.to_le_bytes());
        out[16..24].copy_from_slice(&self.item_count_.to_le_bytes());
        out[24..32].copy_from_slice(&self.payload_len_.to_le_bytes());
        out
    }

    /// 从 32 字节解码切片头。
    pub(crate) fn decode_(bytes: &[u8; SLICE_HEADER_BYTES_]) -> Self {
        SliceHeader_ {
            page_: u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]),
            first_item_: u64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ]),
            item_count_: u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
            payload_len_: u64::from_le_bytes([
                bytes[24], bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30],
                bytes[31],
            ]),
        }
    }
}
