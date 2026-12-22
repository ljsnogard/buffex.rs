//! 自定义 encoder/decoder 与等长/变长文件格式的端到端测试。

#![feature(impl_trait_in_assoc_type)]
#![feature(unboxed_closures)]

use std::{
    alloc::Global,
    convert::Infallible,
    mem::MaybeUninit,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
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
use pebb_hib_fs::{Hibernator, HibernatorConfig};
use pebb_mq::{
    PageLayout, PageSize, Pebb, PebbConfig, PebbReader, PebbWriter, TrHibernator,
    TrHibernatorDecoder, TrHibernatorEncoder, TrHibernatorRead, TrHibernatorWrite,
};

static NEXT_ID_: AtomicU64 = AtomicU64::new(0);

struct TempFile_ {
    path_: PathBuf,
}

impl TempFile_ {
    fn new_(tag: &str) -> Self {
        let id = NEXT_ID_.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "pebb_hib_fs_codec_{tag}_{}_{id}.bin",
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

/// 变长 codec 的测试元素：长度不等的字符串。
#[derive(Clone, Debug, PartialEq, Eq)]
struct Word(String);

/// 定长 codec 的测试元素：互不依赖的两个 `u32`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pair {
    left_: u32,
    right_: u32,
}

struct WordEncoder;
struct WordDecoder;
struct PairEncoder;
struct PairDecoder;

/// `WordEncoder` 的异步编码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(WordEncode, pub)]
async fn word_encode_impl_<'a, W, E, K>(
    _encoder: &'a mut WordEncoder,
    data: &'a [Word],
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    W: TrBuffWrite<u8> + 'a,
    E: From<Infallible>
        + From<<W as TrBuffTryWrite<u8>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    for word in data {
        let bytes = word.0.as_bytes();
        let len = (bytes.len() as u32).to_le_bytes();
        writer
            .write_all_async(&len[..])
            .may_cancel_with(cancel.child_token())
            .await?;
        writer
            .write_all_async(bytes)
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl TrHibernatorEncoder<Word> for WordEncoder {
    type Error = Infallible;

    fn encode<'a, W, E>(
        &'a mut self,
        data: &'a [Word],
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        Word: 'a,
    {
        WordEncodeAsync::<'a, 'a, W, E>::new(self, data, writer)
    }
}

/// `WordDecoder` 的异步解码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(WordDecode, pub)]
async fn word_decode_impl_<'a, R, W, E, K>(
    _decoder: &'a mut WordDecoder,
    reader: &'a mut R,
    skip: usize,
    count: usize,
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    R: TrBuffRead<u8> + 'a,
    W: TrBuffWrite<Word> + 'a,
    E: From<Infallible>
        + From<<R as TrBuffTryRead<u8>>::Err>
        + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
        + From<<W as TrBuffTryWrite<Word>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<Word>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    let total = skip.saturating_add(count);
    for index in 0..total {
        let mut len_bytes = [MaybeUninit::<u8>::uninit(); 4];
        reader
            .read_all_async(&mut len_bytes[..])
            .may_cancel_with(cancel.child_token())
            .await?;
        let mut len = [0u8; 4];
        for (dst, src) in len.iter_mut().zip(len_bytes.iter()) {
            // SAFETY: `read_all_async` 已把四个字节全部初始化。
            *dst = unsafe { src.assume_init() };
        }
        let len = u32::from_le_bytes(len) as usize;
        let mut raw = Vec::<MaybeUninit<u8>>::with_capacity(len);
        raw.resize_with(len, MaybeUninit::uninit);
        reader
            .read_all_async(&mut raw[..])
            .may_cancel_with(cancel.child_token())
            .await?;
        if index < skip {
            continue;
        }
        let bytes: Vec<u8> = raw
            .into_iter()
            .map(|byte| {
                // SAFETY: `read_all_async` 已把全部载荷字节初始化。
                unsafe { byte.assume_init() }
            })
            .collect();
        let word = Word(String::from_utf8(bytes).expect("测试 codec 只处理合法 UTF-8"));
        let slot = [MaybeUninit::new(word)];
        writer
            .write_all_async(&slot[..])
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl TrHibernatorDecoder<Word> for WordDecoder {
    type Error = Infallible;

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
        W: TrBuffWrite<Word> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<Word>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<Word>>::Err>>
            + 'a,
        Word: 'a,
    {
        WordDecodeAsync::<'a, 'a, R, W, E>::new(self, reader, skip, count, writer)
    }
}

/// `PairEncoder` 的异步编码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(PairEncode, pub)]
async fn pair_encode_impl_<'a, W, E, K>(
    _encoder: &'a mut PairEncoder,
    data: &'a [Pair],
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    W: TrBuffWrite<u8> + 'a,
    E: From<Infallible>
        + From<<W as TrBuffTryWrite<u8>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    for pair in data {
        let mut bytes = [0u8; 8];
        bytes[..4].copy_from_slice(&pair.left_.to_be_bytes());
        bytes[4..].copy_from_slice(&pair.right_.to_be_bytes());
        writer
            .write_all_async(&bytes[..])
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl TrHibernatorEncoder<Pair> for PairEncoder {
    type Error = Infallible;

    fn fixed_stride(&self) -> Option<usize> {
        Option::Some(8)
    }

    fn encode<'a, W, E>(
        &'a mut self,
        data: &'a [Pair],
        writer: &'a mut W,
    ) -> impl TrMayCancel<'a, MayCancelOutput = Result<(), E>> + 'a
    where
        Self: 'a,
        W: TrBuffWrite<u8> + 'a,
        E: From<Self::Error>
            + From<<W as TrBuffTryWrite<u8>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<u8>>::Err>>
            + 'a,
        Pair: 'a,
    {
        PairEncodeAsync::<'a, 'a, W, E>::new(self, data, writer)
    }
}

/// `PairDecoder` 的异步解码步骤；生成可取消 future 类型。
#[gen_may_cancel_future(PairDecode, pub)]
async fn pair_decode_impl_<'a, R, W, E, K>(
    _decoder: &'a mut PairDecoder,
    reader: &'a mut R,
    skip: usize,
    count: usize,
    writer: &'a mut W,
    cancel: K,
) -> Result<(), E>
where
    R: TrBuffRead<u8> + 'a,
    W: TrBuffWrite<Pair> + 'a,
    E: From<Infallible>
        + From<<R as TrBuffTryRead<u8>>::Err>
        + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
        + From<<W as TrBuffTryWrite<Pair>>::Err>
        + From<IncompleteError<<W as TrBuffTryWrite<Pair>>::Err>>
        + 'a,
    K: TrCancellationToken,
{
    for index in 0..skip.saturating_add(count) {
        let mut raw = [MaybeUninit::<u8>::uninit(); 8];
        reader
            .read_all_async(&mut raw[..])
            .may_cancel_with(cancel.child_token())
            .await?;
        let mut bytes = [0u8; 8];
        for (dst, src) in bytes.iter_mut().zip(raw.iter()) {
            // SAFETY: `read_all_async` 已把八个字节全部初始化。
            *dst = unsafe { src.assume_init() };
        }
        if index < skip {
            continue;
        }
        let pair = Pair {
            left_: u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
            right_: u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
        };
        writer
            .write_all_async(core::slice::from_ref(&pair))
            .may_cancel_with(cancel.child_token())
            .await?;
    }
    Result::Ok(())
}

impl TrHibernatorDecoder<Pair> for PairDecoder {
    type Error = Infallible;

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
        W: TrBuffWrite<Pair> + 'a,
        E: From<Self::Error>
            + From<<R as TrBuffTryRead<u8>>::Err>
            + From<IncompleteError<<R as TrBuffTryRead<u8>>::Err>>
            + From<<W as TrBuffTryWrite<Pair>>::Err>
            + From<IncompleteError<<W as TrBuffTryWrite<Pair>>::Err>>
            + 'a,
        Pair: 'a,
    {
        PairDecodeAsync::<'a, 'a, R, W, E>::new(self, reader, skip, count, writer)
    }
}

type WordHib_ = Hibernator<Word, Global, WordEncoder, WordDecoder>;
type WordPebb_ = Pebb<Word, WordHib_, Global>;
type WordWriter_<'a> = PebbWriter<&'a WordPebb_, Word, WordHib_, Global>;
type WordReader_<'a> = PebbReader<&'a WordPebb_, Word, WordHib_, Global>;

fn word_hib_(temp: &TempFile_, memory_pages: usize) -> WordHib_ {
    let layout = PageLayout::for_pebb::<Word>(PageSize::Z1KB).expect("Word 布局合法");
    Hibernator::<Word, Global, WordEncoder, WordDecoder>::create_with_codecs(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z1KB, memory_pages).expect("配置合法"),
        layout,
        WordEncoder,
        WordDecoder,
    )
    .expect("创建 Word hibernator")
}

async fn write_words_(writer: &mut WordWriter_<'_>, data: &[Word]) {
    let source: Vec<MaybeUninit<Word>> = data.iter().cloned().map(MaybeUninit::new).collect();
    let mut offset = 0usize;
    while offset < source.len() {
        let demand = Demand::no_more_than(source.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some.pick_left().expect("PEBB 写端应给出可写段");
        let moved = segm.move_items_from(&source[offset..]);
        assert!(moved > 0, "写入必须取得进展");
        offset += moved;
        drop(segm);
    }
}

async fn read_words_(reader: &mut WordReader_<'_>, len: usize) -> Vec<Word> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let some = reader.read_async(&demand).await;
        let mut segm = some.pick_left().expect("PEBB 读端应给出可读段");
        let take = segm.least_count();
        let mut staging = Vec::<MaybeUninit<Word>>::with_capacity(take);
        staging.resize_with(take, MaybeUninit::uninit);
        let moved = segm.move_items_to(&mut staging[..]);
        assert_eq!(moved, take, "读段应全部搬出");
        drop(segm);
        let part: Vec<Word> = staging
            .into_iter()
            .map(|item| {
                // SAFETY: `move_items_to` 已把前 `take` 个槽位初始化为 Word。
                unsafe { item.assume_init() }
            })
            .collect();
        assert!(!part.is_empty(), "读取必须取得进展");
        out.extend(part);
    }
    out
}

fn words_(capacity: usize, tag: usize) -> Vec<Word> {
    (0..capacity)
        .map(|index| {
            let len = 8 + ((index * 37 + tag * 17) % 113);
            Word(format!("w{tag}-{index}-{}", "x".repeat(len)))
        })
        .collect()
}

/// 测试目标：验证变长 codec 能跨多个切片写入并用 decoder 的 `skip` 从切片中部读取。
/// - 手段：用 1KiB hibernator 页与 `Word` 变长 codec 写满两页；先读页 1 使页 0
///   的缓存被淘汰，再从页 0 元素偏移 5 读取 10 个元素；另从页尾读取剩余元素。
/// - 判断：两个读取结果分别与源数据的对应切片一致，覆盖跨切片解码与跳过前缀。
///
/// Validate variable-length encoding across slices and decoder `skip`.
/// - Means: write two full pages with a 1KiB hibernator and the variable-length
///   `Word` codec; read page 1 to evict page 0's cache, then read 10 items from
///   page 0 at item offset 5, and additionally read the remaining page tail.
/// - Criteria: both reads match the corresponding source slices, exercising
///   cross-slice decoding and prefix skipping.
#[compio::test]
async fn variable_codec_skips_and_crosses_slices_() {
    let temp = TempFile_::new_("variable-skip");
    let layout = PageLayout::for_pebb::<Word>(PageSize::Z1KB).expect("Word 布局合法");
    let capacity = layout.bytes() / core::mem::size_of::<Word>();
    let hib = word_hib_(&temp, 3);
    let (mut writer, reader) = hib.split(layout);
    let page0 = words_(capacity, 1);
    let page1 = words_(capacity, 2);
    TrHibernatorWrite::<Word>::write_page_async(&mut writer, 0, &page0)
        .await
        .expect("写页 0");
    TrHibernatorWrite::<Word>::write_page_async(&mut writer, 1, &page1)
        .await
        .expect("写页 1");

    // 先读页 1，迫使唯一读缓存页从页 0 切换到页 1。
    let demand = Demand::no_more_than(4);
    let page = TrHibernatorRead::<Word>::read_page_async(&reader, 1, 0, &demand)
        .await
        .pick_left()
        .expect("读页 1");
    assert_eq!(page.as_ref(), &page1[..4]);
    drop(page);

    let demand = Demand::exactly(10);
    let page = TrHibernatorRead::<Word>::read_page_async(&reader, 0, 5, &demand)
        .await
        .pick_left()
        .expect("从页 0 中部读");
    assert_eq!(page.as_ref(), &page0[5..15]);
    drop(page);

    let tail_start = capacity.saturating_sub(3);
    let demand = Demand::no_more_than(10);
    let page = TrHibernatorRead::<Word>::read_page_async(&reader, 0, tail_start, &demand)
        .await
        .pick_left()
        .expect("读页尾");
    assert_eq!(page.as_ref(), &page0[tail_start..]);
}

/// 测试目标：验证 `Pebb<Word>` 与自定义变长 codec 的冷页往返，`Word` 非 `PebbItem`。
/// - 手段：以 `Word` 布局构造 hibernator 与 3 页 PEBB；写入约 4 页数据后关闭，
///   从未登记的热页 0 开始读取完整流。
/// - 判断：读回的 `Word` 序列与写入数据完全一致。
///
/// Validate `Pebb<Word>` cold-page roundtrip with a custom variable codec, where
/// `Word` is not `PebbItem`.
/// - Means: build the hibernator with `Word` layout and a three-page PEBB; write
///   about four pages, close the producer, then read the whole stream starting at
///   cold page 0.
/// - Criteria: the read-back `Word` sequence equals the input exactly.
#[compio::test]
async fn pebb_word_roundtrips_through_variable_codec_() {
    let temp = TempFile_::new_("word-pebb");
    let layout = PageLayout::for_pebb::<Word>(PageSize::Z1KB).expect("Word 布局合法");
    let capacity = layout.bytes() / core::mem::size_of::<Word>();
    let hib = word_hib_(&temp, 4);
    let config = PebbConfig::new(PageSize::Z1KB, 3)
        .expect("有效页数")
        .with_high_water(1)
        .expect("有效水位");
    let mut pebb = Pebb::<Word, WordHib_, Global>::new(config, hib).expect("创建 PEBB");
    let (mut writer, mut reader) = pebb.split().expect("拆分 PEBB");
    let data = words_(capacity * 4, 3);
    write_words_(&mut writer, &data).await;
    writer.close_async().await.expect("关闭 PEBB 写端");
    let got = read_words_(&mut reader, data.len()).await;
    assert_eq!(got, data);
}

/// 测试目标：验证定长自定义 codec 的文件头与元素值往返。
/// - 手段：用 `Pair` 定长 codec 创建保留文件的 hibernator，写入一页；读取文件头与
///   写出的页内容，再通过 `TrHibernatorRead` 读取偏移 3 起的 4 个元素。
/// - 判断：文件头 mode=0、stride=8、encoded_page_bytes=容量*8；读取值与源数据一致。
///
/// Validate the file header and roundtrip of a fixed-stride custom codec.
/// - Means: create a file-retaining hibernator with the fixed `Pair` codec and
///   write one page; inspect the file header and page contents, then read four
///   items starting at offset 3 through `TrHibernatorRead`.
/// - Criteria: the header reports mode=0, stride=8, and
///   `encoded_page_bytes == capacity * 8`; the read items match the source.
#[compio::test]
async fn fixed_codec_header_and_roundtrip_() {
    let temp = TempFile_::new_("fixed");
    let layout = PageLayout::for_pebb::<Pair>(PageSize::Z1KB).expect("Pair 布局合法");
    let capacity = layout.bytes() / core::mem::size_of::<Pair>();
    let config = HibernatorConfig::new(PageSize::Z1KB, 3)
        .expect("配置合法")
        .with_retain_file(true);
    let hib = Hibernator::<Pair, Global, PairEncoder, PairDecoder>::create_with_codecs(
        temp.path_(),
        config,
        layout,
        PairEncoder,
        PairDecoder,
    )
    .expect("创建 Pair hibernator");
    let (mut writer, reader) = hib.split(layout);
    let data: Vec<Pair> = (0..capacity)
        .map(|index| Pair {
            left_: index as u32,
            right_: (index as u32).wrapping_mul(17),
        })
        .collect();
    TrHibernatorWrite::<Pair>::write_page_async(&mut writer, 0, &data)
        .await
        .expect("写 Pair 页");
    let demand = Demand::exactly(4);
    let page = TrHibernatorRead::<Pair>::read_page_async(&reader, 0, 3, &demand)
        .await
        .pick_left()
        .expect("读 Pair 页");
    assert_eq!(page.as_ref(), &data[3..7]);
    drop(page);
    drop(reader);
    drop(writer);

    let bytes = std::fs::read(temp.path_()).expect("读取保留文件");
    assert_eq!(&bytes[0..8], b"PEBBHIB\0");
    assert_eq!(
        u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
        1
    );
    assert_eq!(
        u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
        0
    );
    assert_eq!(
        u64::from_le_bytes(bytes[16..24].try_into().expect("header field")),
        capacity as u64
    );
    assert_eq!(
        u64::from_le_bytes(bytes[24..32].try_into().expect("header field")),
        8
    );
    assert_eq!(
        u64::from_le_bytes(bytes[32..40].try_into().expect("header field")),
        (capacity as u64) * 8
    );
    assert_eq!(
        u64::from_le_bytes(bytes[40..48].try_into().expect("header field")),
        0
    );
    assert_eq!(
        u64::from_le_bytes(bytes[48..56].try_into().expect("header field")),
        0
    );
    assert_eq!(
        u64::from_le_bytes(bytes[56..64].try_into().expect("header field")),
        core::mem::size_of::<Pair>() as u64
    );
}

/// 测试目标：验证变长文件头与首个切片的 page/first_item/item_count 索引。
/// - 手段：用保留文件的 `Word` hibernator 写一页并关闭，读取 64 字节文件头与紧随
///   其后的 32 字节切片头。
/// - 判断：文件头 mode=1、slice_header_bytes=32；首个切片属于页 0、元素下标从 0
///   开始、包含正数个元素且载荷长度不超过文件头声明的切片容量。
///
/// Validate the variable-format file header and first slice index.
/// - Means: write one page with a file-retaining `Word` hibernator, close it, and
///   read the 64-byte file header plus the following 32-byte slice header.
/// - Criteria: the file header reports mode=1 and slice_header_bytes=32; the first
///   slice belongs to page 0, starts at item 0, contains a positive number of
///   items, and its payload length fits the declared slice capacity.
#[compio::test]
async fn variable_header_and_first_slice_index_() {
    let temp = TempFile_::new_("variable-header");
    let layout = PageLayout::for_pebb::<Word>(PageSize::Z1KB).expect("Word 布局合法");
    let capacity = layout.bytes() / core::mem::size_of::<Word>();
    let config = HibernatorConfig::new(PageSize::Z1KB, 3)
        .expect("配置合法")
        .with_retain_file(true);
    let hib = Hibernator::<Word, Global, WordEncoder, WordDecoder>::create_with_codecs(
        temp.path_(),
        config,
        layout,
        WordEncoder,
        WordDecoder,
    )
    .expect("创建 Word hibernator");
    let (mut writer, reader) = hib.split(layout);
    let data = words_(capacity, 7);
    TrHibernatorWrite::<Word>::write_page_async(&mut writer, 0, &data)
        .await
        .expect("写 Word 页");
    drop(reader);
    drop(writer);

    let bytes = std::fs::read(temp.path_()).expect("读取保留文件");
    assert_eq!(&bytes[0..8], b"PEBBHIB\0");
    assert_eq!(
        u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
        1
    );
    assert_eq!(
        u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
        1
    );
    let items_per_page = u64::from_le_bytes(bytes[16..24].try_into().expect("header field"));
    assert_eq!(items_per_page, capacity as u64);
    let slice_payload = u64::from_le_bytes(bytes[40..48].try_into().expect("header field"));
    let slice_header = u64::from_le_bytes(bytes[48..56].try_into().expect("header field"));
    assert_eq!(slice_header, 32);
    assert!(slice_payload > 0);
    assert_eq!(
        u64::from_le_bytes(bytes[56..64].try_into().expect("header field")),
        core::mem::size_of::<Word>() as u64
    );
    let first = &bytes[64..96];
    let page = u64::from_le_bytes(first[0..8].try_into().expect("slice field"));
    let first_item = u64::from_le_bytes(first[8..16].try_into().expect("slice field"));
    let item_count = u64::from_le_bytes(first[16..24].try_into().expect("slice field"));
    let payload_len = u64::from_le_bytes(first[24..32].try_into().expect("slice field"));
    assert_eq!(page, 0);
    assert_eq!(first_item, 0);
    assert!(item_count > 0);
    assert!(payload_len > 0);
    assert!(payload_len <= slice_payload);
}
