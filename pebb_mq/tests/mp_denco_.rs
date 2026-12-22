//! 使用 `mp_denco` 编解码变长字段、并验证多个慢读者共享同一变长文件的冒烟测试。

#![feature(impl_trait_in_assoc_type)]
#![feature(unboxed_closures)]

use core::{fmt, mem::MaybeUninit};
use std::{
    alloc::Global,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use abs_denco::driver::{
    DriverError,
    buffex::{XtBuffReadDecode, XtBuffWriteEncode},
};
use buffex::x_deps::{
    abs_buff::{
        Demand, IncompleteError, TrBuffFlush, TrBuffRead, TrBuffTryRead, TrBuffTryWrite,
        TrBuffWrite,
        buffer::{TrSegmMut, TrSegmRef, TrSegmView},
    },
    abs_cancel,
    abs_cancel::{TrCancellationToken, TrMayCancel},
    gen_mcf2::gen_may_cancel_future,
};
use mp_denco::{
    de::{BytesDecoder, StrDecoder},
    en::{BytesEncoder, StrEncoder},
};
use pebb_hib_fs::{Hibernator, HibernatorConfig, HibernatorError};
use pebb_mq::{
    PageLayout, PageSize, Pebb, PebbConfig, PebbConsumerError, PebbReader, PebbWriter,
    TrHibernatorDecoder, TrHibernatorEncoder,
};

static NEXT_ID_: AtomicU64 = AtomicU64::new(0);

struct TempFile_ {
    path_: PathBuf,
}

impl TempFile_ {
    fn new_(tag: &str) -> Self {
        let id = NEXT_ID_.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "pebb_hib_fs_mp_denco_{tag}_{}_{id}.bin",
            std::process::id()
        ));
        TempFile_ { path_: path }
    }

    fn path_(&self) -> &Path {
        &self.path_
    }
}

impl Drop for TempFile_ {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path_);
    }
}

/// 测试用 PEBB 元素：名称和字节载荷都是变长内容。
///
/// 编码时会把 `name` 作为 `&str`、把 `body` 作为 `&[u8]` 交给 `mp_denco` 的
/// leaf codec；解码时使用 `mp_denco` 的 owned 解码器恢复这两个字段。
#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    name_: String,
    body_: Vec<u8>,
}

struct RecordEncoder;
struct RecordDecoder;

#[derive(Debug)]
enum CodecError_ {
    Encode(mp_denco::MpEncodeError),
    Decode(mp_denco::MpDecodeError),
    Cancelled,
    UnexpectedEof { sum: usize },
    Contract,
}

impl fmt::Display for CodecError_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Encode(err) => write!(f, "mp_denco encode error: {err}"),
            Self::Decode(err) => write!(f, "mp_denco decode error: {err}"),
            Self::Cancelled => f.write_str("codec operation cancelled"),
            Self::UnexpectedEof { sum } => {
                write!(f, "codec input ended early after consuming {sum} bytes")
            }
            Self::Contract => f.write_str("codec driver contract violation"),
        }
    }
}

impl std::error::Error for CodecError_ {}

impl From<CodecError_> for HibernatorError {
    fn from(_: CodecError_) -> Self {
        HibernatorError::Codec
    }
}

fn map_encode_error_<E, IOErr>(err: DriverError<mp_denco::MpEncodeError, IOErr>) -> E
where
    E: From<CodecError_> + From<IOErr>,
{
    match err {
        DriverError::Machine(err) => E::from(CodecError_::Encode(err)),
        DriverError::Io(err) => E::from(err),
        DriverError::Cancelled => E::from(CodecError_::Cancelled),
        DriverError::UnexpectedEof { sum } => E::from(CodecError_::UnexpectedEof { sum }),
        DriverError::Contract => E::from(CodecError_::Contract),
    }
}

fn map_decode_error_<E, IOErr>(err: DriverError<mp_denco::MpDecodeError, IOErr>) -> E
where
    E: From<CodecError_> + From<IOErr>,
{
    match err {
        DriverError::Machine(err) => E::from(CodecError_::Decode(err)),
        DriverError::Io(err) => E::from(err),
        DriverError::Cancelled => E::from(CodecError_::Cancelled),
        DriverError::UnexpectedEof { sum } => E::from(CodecError_::UnexpectedEof { sum }),
        DriverError::Contract => E::from(CodecError_::Contract),
    }
}

/// `RecordEncoder` 的异步编码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(RecordEncode, pub)]
async fn record_encode_impl_<'a, W, E, K>(
    _encoder: &'a mut RecordEncoder,
    data: &'a [Record],
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    W: TrBuffWrite<u8> + 'a,
    E: From<CodecError_>
        + From<<W as TrBuffTryWrite<u8>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    for record in data {
        let mut name = StrEncoder::new(record.name_.as_str());
        let _ = writer
            .encode_async(&mut name)
            .may_cancel_with(cancel.child_token())
            .await
            .map_err(|err| map_encode_error_::<E, _>(err))?;
        let mut body = BytesEncoder::new(record.body_.as_slice());
        let _ = writer
            .encode_async(&mut body)
            .may_cancel_with(cancel.child_token())
            .await
            .map_err(|err| map_encode_error_::<E, _>(err))?;
    }
    Result::Ok(())
}

/// `RecordDecoder` 的异步解码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(RecordDecode, pub)]
async fn record_decode_impl_<'a, R, W, E, K>(
    _decoder: &'a mut RecordDecoder,
    reader: &'a mut R,
    skip: usize,
    count: usize,
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    R: TrBuffRead<u8> + 'a,
    W: TrBuffWrite<Record> + 'a,
    E: From<CodecError_>
        + From<<R as TrBuffTryRead<u8>>::Err>
        + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
        + From<<W as TrBuffTryWrite<Record>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<Record>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    let total = skip.saturating_add(count);
    for index in 0..total {
        let name_src = reader
            .decode_async(StrDecoder::new())
            .may_cancel_with(cancel.child_token())
            .await
            .map_err(|err| map_decode_error_::<E, _>(err))?;
        let name: String = name_src.into();
        let body: Vec<u8> = reader
            .decode_async(BytesDecoder::new())
            .may_cancel_with(cancel.child_token())
            .await
            .map_err(|err| map_decode_error_::<E, _>(err))?;
        if index < skip {
            continue;
        }
        let record = Record {
            name_: name,
            body_: body,
        };
        let slot = [MaybeUninit::new(record)];
        let _ = writer
            .write_all_async(&slot[..])
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl TrHibernatorEncoder<Record> for RecordEncoder {
    type Error = CodecError_;

    fn encode<'a, W, E>(
        &'a mut self,
        data: &'a [Record],
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        Record: 'a,
    {
        RecordEncodeAsync::<'a, 'a, W, E>::new(self, data, writer)
    }
}

impl TrHibernatorDecoder<Record> for RecordDecoder {
    type Error = CodecError_;

    fn decode<'a, R, W, E>(
        &'a mut self,
        reader: &'a mut R,
        skip: usize,
        count: usize,
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        R: TrBuffRead<u8> + 'a,
        W: TrBuffWrite<Record> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<Record>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<Record>>::Err>>
            + 'a,
        Record: 'a,
    {
        RecordDecodeAsync::<'a, 'a, R, W, E>::new(self, reader, skip, count, writer)
    }
}

type SmokeHib_ = Hibernator<Record, Global, RecordEncoder, RecordDecoder>;
type SmokePebb_ = Pebb<Record, SmokeHib_, Global>;
type SmokeWriter_<'a> = PebbWriter<&'a SmokePebb_, Record, SmokeHib_, Global>;
type SmokeReader_<'a> = PebbReader<&'a SmokePebb_, Record, SmokeHib_, Global>;

fn records_(count: usize) -> Vec<Record> {
    (0..count)
        .map(|index| {
            let name_ = format!("record-{index}-{}", "v".repeat(index % 29));
            let body_len = (index * 37 + 11) % 330;
            let body_ = (0..body_len)
                .map(|byte| ((index * 31 + byte * 17) % 251) as u8)
                .collect();
            Record { name_, body_ }
        })
        .collect()
}

async fn write_records_(writer: &mut SmokeWriter_<'_>, data: &[Record]) {
    let source: Vec<MaybeUninit<Record>> = data.iter().cloned().map(MaybeUninit::new).collect();
    let mut offset = 0usize;
    while offset < source.len() {
        let demand = Demand::no_more_than(source.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("PEBB writer should produce a writable segment");
        let moved = segm.move_items_from(&source[offset..]);
        assert!(moved > 0, "writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

async fn read_one_(reader: &mut SmokeReader_<'_>) -> Record {
    let demand = Demand::no_more_than(1);
    let some = reader.read_async(&demand).await;
    let mut segm = some
        .pick_left()
        .expect("PEBB reader should produce a readable segment");
    let take = segm.least_count();
    assert_eq!(take, 1, "one-item demand should expose one item");
    let mut staging = MaybeUninit::<Record>::uninit();
    let moved = segm.move_items_to(core::slice::from_mut(&mut staging));
    assert_eq!(moved, 1, "read segment should copy the item");
    drop(segm);
    // SAFETY: `move_items_to` 已把唯一槽位初始化为合法 `Record`。
    unsafe { staging.assume_init() }
}

async fn read_n_(reader: &mut SmokeReader_<'_>, count: usize) -> Vec<Record> {
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(read_one_(reader).await);
    }
    out
}

struct ReaderState_<'a> {
    reader_: SmokeReader_<'a>,
    got_: Vec<Record>,
}

fn assert_variable_file_header_(path: &Path, expected_items_per_page: usize) {
    let bytes = std::fs::read(path).expect("hibernator file should be readable");
    assert!(
        bytes.len() >= 64 + 32,
        "variable file should contain a 64-byte header and at least one slice header"
    );
    assert_eq!(&bytes[..8], b"PEBBHIB\0");
    let version = u32::from_le_bytes(bytes[8..12].try_into().expect("version bytes"));
    assert_eq!(version, 1);
    let mode = u32::from_le_bytes(bytes[12..16].try_into().expect("mode bytes"));
    assert_eq!(
        mode, 1,
        "codec without fixed stride should select variable mode"
    );
    let items_per_page = u64::from_le_bytes(bytes[16..24].try_into().expect("items bytes"));
    assert_eq!(items_per_page as usize, expected_items_per_page);
    assert_eq!(
        u64::from_le_bytes(bytes[24..32].try_into().expect("stride bytes")),
        0
    );
    assert_eq!(
        u64::from_le_bytes(bytes[32..40].try_into().expect("encoded page bytes")),
        0
    );
    let slice_payload_bytes =
        u64::from_le_bytes(bytes[40..48].try_into().expect("slice payload bytes"));
    assert!(slice_payload_bytes > 0);
    assert_eq!(
        u64::from_le_bytes(bytes[48..56].try_into().expect("slice header bytes")),
        32
    );
    assert_eq!(
        u64::from_le_bytes(bytes[56..64].try_into().expect("item size bytes")) as usize,
        core::mem::size_of::<Record>()
    );

    let first_page = u64::from_le_bytes(bytes[64..72].try_into().expect("slice page bytes"));
    let first_item = u64::from_le_bytes(bytes[72..80].try_into().expect("slice first item"));
    let item_count = u64::from_le_bytes(bytes[80..88].try_into().expect("slice item count"));
    let payload_len = u64::from_le_bytes(bytes[88..96].try_into().expect("slice payload length"));
    assert_eq!(first_page, 0);
    assert_eq!(first_item, 0);
    assert!(item_count > 0);
    assert!(payload_len > 0);
    assert!(payload_len <= slice_payload_bytes);
}

/// 测试目标：验证变长字段类型经 `mp_denco` codec 写入 PEBB hibernator 变长文件，
/// 并让处于不同进度的多个慢读者最终读到完全一致的完整元素流。
/// - 手段：构造带 `String` 名称与 `Vec<u8>` 载荷的 `Record`，用 `mp_denco` 的
///   `StrEncoder` / `BytesEncoder` 编码、`StrDecoder` / `BytesDecoder` 解码；
///   PEBB 经 hibernator 写入文件。先写两页，让快/中/慢三个 reader 分别消费
///   不同前缀后暂停，继续写入其余数据并关闭写端；再轮转地从三个 reader
///   逐项读取直到关闭。检查文件头的 variable mode、首切片头，以及
///   三个 reader 各自的完整结果。
/// - 判断：文件头为变长模式且存在有效切片头；三个 reader 收到的完整序列
///   都等于输入，并且最终读到 `Closing`。
///
/// Test goal: encode variable-length records through an `mp_denco` codec into
/// a PEBB hibernator variable-length file, then let multiple slow readers at
/// different progress positions recover the exact same full element stream.
/// - Means: build `Record` values with variable `String` names and `Vec<u8>`
///   payloads, encode them with `mp_denco`'s `StrEncoder` / `BytesEncoder`, and
///   decode them with `StrDecoder` / `BytesDecoder`; PEBB persists pages through
///   the hibernator. Write two pages, let fast/mid/slow readers consume
///   different prefixes, write the rest and close the writer, then round-robin
///   read one item at a time from all three readers. Inspect the file header for
///   variable mode and the first slice header, and compare every reader's full
///   sequence with the input.
/// - Criteria: the file header selects variable mode with a valid first slice,
///   all three readers observe exactly the input sequence, and each then reads
///   `Closing`.
#[compio::test]
async fn mp_denco_variable_length_records_multi_slow_readers_smoke_() {
    let temp = TempFile_::new_("variable");
    let page_size = PageSize::Z1KB;
    let layout = PageLayout::for_pebb::<Record>(page_size).expect("valid record layout");
    let record_capacity = layout.bytes() / core::mem::size_of::<Record>();
    assert!(record_capacity >= 4, "records should fit multiple per page");
    let initial_records = record_capacity * 2;
    let mid_prefix = record_capacity / 3;
    let fast_prefix = record_capacity + 2;
    let total_records = record_capacity * 8;
    assert!(mid_prefix < fast_prefix);
    assert!(fast_prefix < initial_records);
    assert!(initial_records < total_records);
    let data = records_(total_records);

    let hib = Hibernator::<Record, Global, RecordEncoder, RecordDecoder>::create_with_codecs(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z1KB, 6).expect("valid hibernator config"),
        layout,
        RecordEncoder,
        RecordDecoder,
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(page_size, 6)
        .expect("valid PEBB config")
        .with_high_water(2)
        .expect("valid high water mark");
    let mut pebb = Pebb::<Record, SmokeHib_>::new(config, hib).expect("PEBB creation");
    let (mut writer, slow) = pebb.split().expect("PEBB split");
    let mut mid = slow.try_clone().expect("clone mid reader");
    let mut fast = slow.try_clone().expect("clone fast reader");

    write_records_(&mut writer, &data[..initial_records]).await;
    let fast_got = read_n_(&mut fast, fast_prefix).await;
    let mid_got = read_n_(&mut mid, mid_prefix).await;
    assert_eq!(fast_got, data[..fast_prefix]);
    assert_eq!(mid_got, data[..mid_prefix]);

    write_records_(&mut writer, &data[initial_records..]).await;
    writer.close_async().await.expect("close PEBB writer");
    assert_variable_file_header_(temp.path_(), record_capacity);

    let mut states = [
        ReaderState_ {
            reader_: slow,
            got_: Vec::new(),
        },
        ReaderState_ {
            reader_: mid,
            got_: mid_got,
        },
        ReaderState_ {
            reader_: fast,
            got_: fast_got,
        },
    ];
    loop {
        let mut progressed = false;
        for state in &mut states {
            if state.got_.len() < data.len() {
                let item = read_one_(&mut state.reader_).await;
                state.got_.push(item);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    for state in &states {
        assert_eq!(state.got_, data);
    }
    for state in &mut states {
        let demand = Demand::no_more_than(1);
        let tail = state.reader_.read_async(&demand).await;
        assert!(matches!(
            tail.pick_right(),
            Some(PebbConsumerError::Closing)
        ));
    }
}
