//! Hibernator 与 PEBB 的端到端集成测试。

use std::{
    alloc::Global,
    mem::MaybeUninit,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use pebb_mq::{PageLayout, PageSize, Pebb, PebbConfig, PebbConsumerError, PebbReader, PebbWriter};

use buffex::x_deps::abs_buff::{
    Demand, TrBuffFlush, TrBuffRead, TrBuffWrite,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
};
use futures_executor::block_on;
use pebb_hib_fs::{Hibernator, HibernatorConfig};

type TestPebb_ = Pebb<u8, Hibernator, Global>;
type TestWriter_<'a> = PebbWriter<&'a TestPebb_, u8, Hibernator, Global>;
type TestReader_<'a> = PebbReader<&'a TestPebb_, u8, Hibernator, Global>;
type TestPebbU32_ = Pebb<u32, Hibernator<u32>, Global>;
type TestWriterU32_<'a> = PebbWriter<&'a TestPebbU32_, u32, Hibernator<u32>, Global>;
type TestReaderU32_<'a> = PebbReader<&'a TestPebbU32_, u32, Hibernator<u32>, Global>;

static NEXT_ID_: AtomicU64 = AtomicU64::new(0);

struct TempFile_ {
    path_: PathBuf,
}

impl TempFile_ {
    fn new_(tag: &str) -> Self {
        let id = NEXT_ID_.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "buffex_pebb_hib_fs_{tag}_{}_{id}.bin",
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

async fn write_all_(writer: &mut TestWriter_<'_>, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("PEBB writer should produce a writable segment");
        let moved = segm.move_items_from(&data[offset..]);
        assert!(moved > 0, "writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

async fn read_exact_(reader: &mut TestReader_<'_>, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let some = reader.read_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("PEBB reader should produce a readable segment");
        let take = segm.least_count();
        let mut staging = Vec::with_capacity(take);
        staging.resize_with(take, MaybeUninit::<u8>::uninit);
        let moved = segm.move_items_to(&mut staging[..]);
        assert_eq!(moved, take, "segment should consume all reported items");
        drop(segm);
        let part: Vec<u8> = staging
            .into_iter()
            .map(|item| {
                // SAFETY: `move_items_to` 已把前 `take` 个槽位初始化为 u8。
                unsafe { item.assume_init() }
            })
            .collect();
        assert!(!part.is_empty(), "readable segment must make progress");
        out.extend_from_slice(&part);
    }
    out
}

async fn write_all_u32_(writer: &mut TestWriterU32_<'_>, data: &[u32]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("PEBB writer should produce a writable segment");
        let moved = segm.move_items_from(&data[offset..]);
        assert!(moved > 0, "writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

async fn read_exact_u32_(reader: &mut TestReaderU32_<'_>, len: usize) -> Vec<u32> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let some = reader.read_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("PEBB reader should produce a readable segment");
        let take = segm.least_count();
        let mut staging = Vec::with_capacity(take);
        staging.resize_with(take, MaybeUninit::<u32>::uninit);
        let moved = segm.move_items_to(&mut staging[..]);
        assert_eq!(moved, take, "segment should consume all reported items");
        drop(segm);
        let part: Vec<u32> = staging
            .into_iter()
            .map(|item| {
                // SAFETY: `move_items_to` 已把前 `take` 个槽位初始化为 u32。
                unsafe { item.assume_init() }
            })
            .collect();
        assert!(!part.is_empty(), "readable segment must make progress");
        out.extend_from_slice(&part);
    }
    out
}

/// 测试目标：验证 `Pebb` 析构释放 hibernator 句柄后，默认配置删除数据文件。
/// - 手段：创建 hibernator 与 `Pebb`，写入少量数据并关闭写端，drop writer、
///   reader 与 `Pebb` 后轮询文件路径。
/// - 判断：文件在超时前被删除。
///
/// Validate that dropping a Pebb releases its hibernator handles and the
/// default configuration removes the data file.
/// - Means: create a hibernator and a Pebb, write a small payload, close the
///   writer, drop the writer, reader, and Pebb, then poll the file path.
/// - Criteria: the file is removed before the timeout.
#[test]
fn pebb_drop_removes_default_data_file_() {
    let temp = TempFile_::new_("pebb-remove");
    let path = temp.path_().to_path_buf();
    {
        let layout = PageLayout::for_pebb::<u8>(PageSize::Z1KB).expect("valid PEBB layout");
        let hib = Hibernator::create(
            path.clone(),
            HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
            layout,
        )
        .expect("hibernator creation");
        let config = PebbConfig::new(PageSize::Z1KB, 3)
            .expect("valid page count")
            .with_high_water(1)
            .expect("valid high water mark");
        let mut pebb = Pebb::<u8, Hibernator>::new(config, hib).expect("PEBB creation");
        let (mut writer, reader) = pebb.split().expect("PEBB split");
        let data: Vec<u8> = (0..1500u32).map(|value| (value % 251) as u8).collect();
        block_on(async {
            write_all_(&mut writer, &data).await;
            writer.close_async().await.expect("PEBB close");
        });
        drop(writer);
        drop(reader);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while path.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!path.exists(), "Pebb drop should remove the data file");
}

/// 测试目标：验证 PEBB 淘汰出的冷页确实经 hibernator 文件往返，并保持数据一致。
/// - 手段：创建自带 I/O 线程的 hibernator 与 PEBB（3 页、水位 1），split 出
///   写端与读端；读者初始未登记任何页。先写 3000 字节使前两页被淘汰到 hibernator，
///   确认 hibernator 文件非空，再关闭写端并从页 0 读满全部数据。
/// - 判断：读出的 3000 字节与输入逐字节一致；关闭后再次读取返回 `Closing`。
///
/// Validate that pages evicted by PEBB round-trip through the hibernator file
/// without changing the byte stream.
/// - Means: create a hibernator (which owns its I/O thread and compio runtime)
///   and a 3-page PEBB with high-water 1, split a writer and an initially
///   unregistered reader, write 3000
///   bytes so the first two pages are evicted, confirm the hibernator file is
///   non-empty, close the writer, and read all data from page 0.
/// - Criteria: the 3000 read bytes match the written bytes exactly; another read
///   after close reports `Closing`.
#[compio::test]
async fn pebb_unregistered_reader_reads_cold_pages_() {
    let temp = TempFile_::new_("cold");
    let hib = Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
        PageLayout::for_pebb::<u8>(PageSize::Z1KB).expect("valid PEBB layout"),
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(PageSize::Z1KB, 3)
        .expect("valid page count")
        .with_high_water(1)
        .expect("valid high water mark");
    let mut pebb = Pebb::<u8, Hibernator>::new(config, hib).expect("PEBB creation");
    let (mut writer, mut reader) = pebb.split().expect("PEBB split");

    let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
    write_all_(&mut writer, &data).await;
    assert!(
        std::fs::metadata(temp.path_())
            .expect("hibernator file metadata")
            .len()
            > 0,
        "evicted pages must have reached the backing file"
    );
    writer.close_async().await.expect("PEBB close");

    let got = read_exact_(&mut reader, data.len()).await;
    assert_eq!(got, data);
    let demand = Demand::no_more_than(1);
    let tail = reader.read_async(&demand).await;
    assert!(matches!(
        tail.pick_right(),
        Some(PebbConsumerError::Closing)
    ));
}

/// 测试目标：验证已经登记在 hot 页上的慢读者在页被淘汰后仍能从 hibernator 读完该页。
/// - 手段：PEBB 配置为 3 页、水位 1；先写 960 字节，让读者读 1 字节并登记到页 0；
///   再写 2040 字节迫使页 0 被淘汰但由该读者钉住；随后从偏移 1 读满 2999 字节并
///   关闭写端。
/// - 判断：跨过被淘汰页 0 的读取仍得到完整、正确的 3000 字节；最终读取返回
///   `Closing`；hibernator 文件非空证明淘汰页确实写入了外存。
///
/// Validate that a slow reader already registered on a hot page can finish that
/// page after it is evicted and served by the hibernator.
/// - Means: configure PEBB with 3 pages and high-water 1, write 960 bytes, let a
///   reader consume one byte and register on page 0, then write 2040 more bytes
///   so page 0 is evicted while still pinned by that reader; read the remaining
///   2999 bytes from offset 1 and close the writer.
/// - Criteria: the full 3000-byte stream is read correctly across evicted page 0;
///   a final read reports `Closing`; the non-empty backing file proves the
///   evicted page was stored externally.
#[compio::test]
async fn pebb_registered_reader_finishes_evicted_page_() {
    let temp = TempFile_::new_("registered");
    let hib = Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
        PageLayout::for_pebb::<u8>(PageSize::Z1KB).expect("valid PEBB layout"),
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(PageSize::Z1KB, 3)
        .expect("valid page count")
        .with_high_water(1)
        .expect("valid high water mark");
    let mut pebb = Pebb::<u8, Hibernator>::new(config, hib).expect("PEBB creation");
    let (mut writer, mut reader) = pebb.split().expect("PEBB split");

    let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
    write_all_(&mut writer, &data[..960]).await;
    let first = read_exact_(&mut reader, 1).await;
    assert_eq!(first, data[..1]);

    write_all_(&mut writer, &data[960..]).await;
    assert!(
        std::fs::metadata(temp.path_())
            .expect("hibernator file metadata")
            .len()
            > 0,
        "evicted pages must have reached the backing file"
    );
    writer.close_async().await.expect("PEBB close");

    let rest = read_exact_(&mut reader, data.len() - 1).await;
    assert_eq!(&rest[..], &data[1..]);
    let demand = Demand::no_more_than(1);
    let tail = reader.read_async(&demand).await;
    assert!(matches!(
        tail.pick_right(),
        Some(PebbConsumerError::Closing)
    ));
}

/// 测试目标：验证 reader 落后/暂停时大量新页经绕过路径写入 `pebb_hib_fs`，恢复后
/// 仍能完整重放流数据。
/// - 手段：PEBB 6 页上限、水位 2；split 后克隆快读者；先写 3000 字节，让快读者
///   读 1000 字节而慢读者保持不动；继续写到 20000 字节并关闭写端，再分别读完
///   剩余数据。
/// - 判断：两个 reader 读到的字节序列都与源数据逐字节一致；最终都能观察到
///   `Closing`。
///
/// Validate that bypassed pages are written through to `pebb_hib_fs` and can be
/// replayed in full after readers that fell behind resume.
/// - Means: use a 6-page PEBB with high water 2; split a writer and clone a
///   fast reader; write 3000 bytes, let only the fast reader consume 1000
///   bytes, keep writing to 20000 bytes, close the writer, then drain the
///   remaining stream from both readers.
/// - Criteria: both readers observe the exact source byte stream and then
///   `Closing`.
#[compio::test]
async fn bypassed_stream_roundtrips_through_pebb_hib_fs_() {
    let temp = TempFile_::new_("bypass");
    let hib = Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
        PageLayout::for_pebb::<u8>(PageSize::Z1KB).expect("valid PEBB layout"),
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(PageSize::Z1KB, 6)
        .expect("valid page count")
        .with_high_water(2)
        .expect("valid high water mark");
    let mut pebb = Pebb::<u8, Hibernator>::new(config, hib).expect("PEBB creation");
    let (mut writer, mut slow) = pebb.split().expect("PEBB split");
    let mut fast = slow.try_clone().expect("clone reader");

    let data: Vec<u8> = (0..20_000u32).map(|i| (i % 251) as u8).collect();
    write_all_(&mut writer, &data[..3_000]).await;
    let fast_prefix = read_exact_(&mut fast, 1_000).await;
    assert_eq!(fast_prefix, &data[..1_000]);
    write_all_(&mut writer, &data[3_000..]).await;
    writer.close_async().await.expect("PEBB close");

    let slow_all = read_exact_(&mut slow, data.len()).await;
    assert_eq!(slow_all, data);
    let fast_rest = read_exact_(&mut fast, data.len() - 1_000).await;
    assert_eq!(fast_rest, &data[1_000..]);

    let demand = Demand::no_more_than(1);
    let slow_tail = slow.read_async(&demand).await;
    assert!(matches!(
        slow_tail.pick_right(),
        Some(PebbConsumerError::Closing)
    ));
    let fast_tail = fast.read_async(&demand).await;
    assert!(matches!(
        fast_tail.pick_right(),
        Some(PebbConsumerError::Closing)
    ));
}

/// 测试目标：验证非 `u8` 元素在 `Pebb<u32>` 冷页往返中保持值与对齐布局。
/// - 手段：以 `PageLayout::for_pebb::<u32>(PageSize::Z1KB)` 构造 hibernator 与
///   4 页水位 1 的 `Pebb<u32>`，写入 2000 个 `u32` 并关闭写端，再完整读回。
/// - 判断：读回的 `u32` 序列与输入完全一致，说明冷页字节按 `u32` 布局正确重解释。
///
/// Validate non-`u8` element values through the `Pebb<u32>` cold-page path.
/// - Means: create a hibernator with PageLayout::for_pebb::<u32>(PageSize::Z1KB)
///   and a four-page `Pebb<u32>` with high water 1, write 2000 `u32` values,
///   close the writer, and read them all back.
/// - Criteria: the read-back `u32` sequence equals the input exactly.
#[compio::test]
async fn typed_u32_pebb_cold_path_roundtrips_() {
    let temp = TempFile_::new_("typed-u32");
    let layout = PageLayout::for_pebb::<u32>(PageSize::Z1KB).expect("valid PEBB layout");
    let hib = Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
        layout,
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(PageSize::Z1KB, 4)
        .expect("valid page count")
        .with_high_water(1)
        .expect("valid high water mark");
    let mut pebb = Pebb::<u32, Hibernator<u32>>::new(config, hib).expect("PEBB creation");
    let (mut writer, mut reader) = pebb.split().expect("PEBB split");
    let data: Vec<u32> = (0..2000u32)
        .map(|value| value.wrapping_mul(2_654_435_761).rotate_left(7))
        .collect();
    write_all_u32_(&mut writer, &data).await;
    writer.close_async().await.expect("PEBB close");
    let got = read_exact_u32_(&mut reader, data.len()).await;
    assert_eq!(got, data);
}

/// 测试目标：验证带 hibernator 的 PEBB 写端和读端可以在不同线程并发工作。
/// - 手段：创建 PEBB 和 hibernator，`split` 后把写端与读端分别移入两个作用域
///   线程；写线程用 `futures_executor::block_on` 写 3000 字节并关闭，读线程同时在
///   另一个执行器上读满同样的字节数。
/// - 判断：写线程与读线程均正常结束；读出的字节与输入一致；最终再读返回
///   `Closing`；说明 PEBB 与 hibernator 的句柄都不要求调用线程是 compio 线程。
///
/// Validate that a PEBB writer and reader backed by the hibernator can work
/// concurrently on different threads.
/// - Means: create a PEBB and hibernator, split them, move the writer and reader
///   into two scoped threads; the writer uses `futures_executor::block_on` to
///   write 3000 bytes and close, while the reader concurrently drains the same
///   number of bytes on its own executor.
/// - Criteria: both threads finish normally, the bytes match, a final read
///   reports `Closing`, showing neither PEBB nor hibernator requires the caller
///   thread to be a compio thread.
#[test]
fn pebb_writer_and_reader_work_on_different_threads_() {
    let temp = TempFile_::new_("threads");
    let hib = Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 4).expect("valid hibernator config"),
        PageLayout::for_pebb::<u8>(PageSize::Z1KB).expect("valid PEBB layout"),
    )
    .expect("hibernator creation");
    let config = PebbConfig::new(PageSize::Z1KB, 3)
        .expect("valid page count")
        .with_high_water(1)
        .expect("valid high water mark");
    let mut pebb = Pebb::<u8, Hibernator>::new(config, hib).expect("PEBB creation");
    let (mut writer, mut reader) = pebb.split().expect("PEBB split");
    let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
    let write_data = data.clone();
    let read_len = data.len();

    std::thread::scope(|scope| {
        let writer_thread = scope.spawn(move || {
            block_on(async {
                write_all_(&mut writer, &write_data).await;
                writer.close_async().await.expect("PEBB close");
            });
        });
        let reader_thread = scope.spawn(move || {
            let got = block_on(read_exact_(&mut reader, read_len));
            let closing = block_on(async {
                let demand = Demand::no_more_than(1);
                let tail = reader.read_async(&demand).await;
                matches!(tail.pick_right(), Some(PebbConsumerError::Closing))
            });
            (got, closing)
        });
        writer_thread
            .join()
            .expect("writer thread should not panic");
        let (got, closing) = reader_thread
            .join()
            .expect("reader thread should not panic");
        assert_eq!(got, data);
        assert!(closing);
    });
}
