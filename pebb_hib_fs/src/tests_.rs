//! Hibernator 内部单元测试。

use std::{
    alloc::{AllocError, Allocator, Global, Layout},
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use pebb_mq::{
    PageLayout, PageSize, Pebb, PebbConsumerError, TrHibernator, TrHibernatorEncoder,
    TrHibernatorRead, TrHibernatorWrite,
};

use buffex::x_deps::{
    abs_buff::{Demand, IncompleteError, SliceBuffError, error::WriteErrTag},
    abs_cancel::{CancelledToken, TrMayCancel},
    anylr::SomeOf,
};
use futures_executor::block_on;

use crate::{
    Hibernator, HibernatorConfig, HibernatorError, HibernatorPage, HibernatorReader,
    HibernatorWriter,
};

static NEXT_ID_: AtomicUsize = AtomicUsize::new(0);

struct TempFile_ {
    path_: PathBuf,
}

impl TempFile_ {
    fn new_(tag: &str) -> Self {
        let id = NEXT_ID_.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("pebb_hib_fs_{tag}_{}_{id}.bin", std::process::id()));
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

async fn write_page_<T, E>(
    writer: &mut HibernatorWriter<T, E>,
    page: u64,
    data: &[T],
) -> Result<(), HibernatorError>
where
    T: Clone,
    E: TrHibernatorEncoder<T>,
    HibernatorError: From<E::Error>
        + From<SliceBuffError<WriteErrTag>>
        + From<IncompleteError<SliceBuffError<WriteErrTag>>>,
{
    TrHibernatorWrite::write_page_async(writer, page, data).await
}

fn assert_send_<T: Send>(_: &T) {}

async fn read_page_<T>(
    reader: &HibernatorReader<T>,
    page: u64,
    offset: usize,
    demand: &Demand<usize>,
) -> SomeOf<HibernatorPage<T>, PebbConsumerError<HibernatorError>>
where
    T: Clone,
{
    TrHibernatorRead::read_page_async(reader, page, offset, demand).await
}

fn create_hib_(temp: &TempFile_, memory_pages: usize, layout: PageLayout) -> Hibernator {
    Hibernator::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z1KB, memory_pages).expect("valid config"),
        layout,
    )
    .expect("hibernator creation")
}

/// 测试目标：验证句柄与 `Pebb` 类型具备跨线程所需的 `Send`/`Sync` 能力。
/// - 手段：在编译期对 `Hibernator`、读写句柄、`Page` 和 `Pebb<u8, Hibernator>`
///   做 `Send + Sync` 约束断言。
/// - 判断：断言能够编译通过，说明 hibernator 不把整个 PEBB 限制在单一线程。
///
/// Validate that the hibernator handles, pages, and a PEBB parametrized by the
/// hibernator satisfy `Send + Sync`.
/// - Means: compile-time assertions for `Hibernator`, writer/reader handles,
///   `Page`, and `Pebb<u8, Hibernator>`.
/// - Criteria: the assertions compile, showing the PEBB is not constrained to a
///   single thread.
#[test]
fn handles_and_pebb_are_send_sync_() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Hibernator>();
    assert_send_sync::<HibernatorWriter>();
    assert_send_sync::<HibernatorReader>();
    assert_send_sync::<HibernatorPage>();
    assert_send_sync::<Pebb<u8, Hibernator>>();
}

/// 测试目标：验证 `Demand.min`/`max`、页内偏移与页尾短交付在冷页路径上的行为。
/// - 手段：把 2048 个 `u8` 写成第 0 页，hibernator 页为 1KiB；依次请求大上限、
///   精确小上限、超过单个内存页容量的下限，以及页尾只剩 2 个元素时的
///   `exactly(4)`。
/// - 判断：大上限交付 100 个；`exactly(3)` 交付 3 个；`at_least(1024)` 被拒绝；
///   页尾请求交付剩余 2 个；所有返回字节与原文一致。
///
/// Validate `Demand.min`/`max`, in-page offsets, and short page-tail delivery on
/// the cold-page path.
/// - Means: write 2048 `u8` items as page 0 with 1KiB hibernator pages, then
///   request a large upper bound, an exact small bound, a lower bound larger than
///   one hibernator memory page can hold, and `exactly(4)` with 2 items left at
///   the tail.
/// - Criteria: the large upper bound returns 100 items; `exactly(3)` returns 3;
///   `at_least(1024)` is rejected; the page-tail request returns the remaining 2;
///   all returned bytes match the input.
#[compio::test]
async fn demand_offsets_and_page_tail_() {
    let temp = TempFile_::new_("demand");
    let hib = create_hib_(&temp, 3, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(2048, 1));
    let data: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();
    write_page_(&mut writer, 0, &data)
        .await
        .expect("write page");

    let demand = Demand::no_more_than(100);
    let page = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("large max should be served");
    assert_eq!(page.as_ref(), &data[..100]);
    drop(page);

    let demand = Demand::exactly(3);
    let page = read_page_(&reader, 0, 8, &demand)
        .await
        .pick_left()
        .expect("offset read should be served");
    assert_eq!(page.as_ref(), &data[8..11]);
    drop(page);

    let demand = Demand::no_more_than(3);
    let page = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("small demand should be served");
    assert_eq!(page.as_ref(), &data[..3]);
    drop(page);

    let demand = Demand::at_least(1024);
    let err = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_right()
        .expect("min larger than one hibernator page must be rejected");
    match err {
        PebbConsumerError::Hibernator(HibernatorError::DemandTooLarge { required, capacity }) => {
            assert_eq!(required, 1024);
            assert!(capacity < 1024);
        }
        other => panic!("unexpected error: {other:?}"),
    }

    let demand = Demand::exactly(4);
    let page = read_page_(&reader, 0, 2046, &demand)
        .await
        .pick_left()
        .expect("page-tail short read should be served");
    assert_eq!(page.as_ref(), &data[2046..2048]);
    drop(page);

    let (reads, _, _) = reader.shared_().stats_();
    assert!(reads >= 2);
}

/// 测试目标：验证借出的 `Page` 占用 hibernator 的固定内存页，归还后才能继续读取。
/// - 手段：配置 4 个内存页（控制页 1、写暂存页 1、读缓存 2），写入 3 个不同上游
///   页；前两页各保持一个 `Page` 不释放，再用超时请求第 3 页。
/// - 判断：第 3 页请求在前两个 `Page` 持有期间超时（Pending）；释放一个 `Page`
///   后，第 3 页请求完成且内容正确。
///
/// Validate that borrowed `Page` values occupy the fixed hibernator memory pages
/// and must be released before another page can be loaded.
/// - Means: configure 4 memory pages (1 control, 1 writer staging, 2 read cache),
///   write 3 distinct upstream pages, keep one returned `Page` for each of the
///   first two pages, then request the third page with a timeout.
/// - Criteria: the third request remains pending while both pages are held; after
///   dropping one page, the third request completes with the expected content.
#[compio::test]
async fn borrowed_pages_occupy_memory_pages_() {
    let temp = TempFile_::new_("pin");
    let hib = create_hib_(&temp, 4, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(2048, 1));
    let page_data =
        |tag: u8| -> Vec<u8> { (0..2048u32).map(|i| ((i % 251) as u8) ^ tag).collect() };
    let d0 = page_data(1);
    let d1 = page_data(2);
    let d2 = page_data(3);
    write_page_(&mut writer, 0, &d0)
        .await
        .expect("write page 0");
    write_page_(&mut writer, 1, &d1)
        .await
        .expect("write page 1");
    write_page_(&mut writer, 2, &d2)
        .await
        .expect("write page 2");

    let demand = Demand::no_more_than(8);
    let p0 = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("read page 0");
    let p1 = read_page_(&reader, 1, 0, &demand)
        .await
        .pick_left()
        .expect("read page 1");

    let demand3 = Demand::no_more_than(8);
    let third = read_page_(&reader, 2, 0, &demand3);
    let timed_out = compio::time::timeout(Duration::from_millis(100), third)
        .await
        .is_err();
    assert!(timed_out, "third page must wait for a free memory page");

    drop(p0);
    let p2 = read_page_(&reader, 2, 0, &demand3)
        .await
        .pick_left()
        .expect("read page 2 after releasing one page");
    assert_eq!(p2.as_ref(), &d2[..8]);
    drop(p1);
    drop(p2);
}

/// 测试目标：验证写端与读端可以在不同线程上使用，且并发读者共享同一缓存窗口。
/// - 手段：把写端移动到独立作用域线程写入第 0 页并让其结束；再启动 4 个作用域
///   线程，在每个线程上用 `futures_executor::block_on` 请求同一页、同一窗口。
/// - 判断：写端线程正常结束且数据可读；4 个读者都读到相同前缀；调度线程的
///   磁盘读次数为 1、缓存交付次数为 4。
///
/// Validate that writer and readers can be used from different threads and that
/// concurrent readers share one cached window.
/// - Means: move the writer into a scoped thread to write page 0, let it finish,
///   then start 4 scoped threads that each drive one read of the same page/window
///   with `futures_executor::block_on`.
/// - Criteria: the writer thread succeeds and the data is readable; all 4 readers
///   see the same prefix; the scheduler records one disk read and 4 cache
///   deliveries.
#[compio::test]
async fn writer_and_readers_run_on_multiple_threads_() {
    let temp = TempFile_::new_("threads");
    let hib = create_hib_(&temp, 4, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(2048, 1));
    let data: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();
    let write_data = data.clone();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            block_on(write_page_(&mut writer, 0, &write_data))
                .expect("writer should run on a different thread");
        });
    });

    let reader_ref = &reader;
    let mut got = Vec::new();
    std::thread::scope(|scope| {
        let mut joins = Vec::new();
        for _ in 0..4 {
            joins.push(scope.spawn(move || {
                let demand = Demand::no_more_than(64);
                block_on(read_page_(reader_ref, 0, 0, &demand))
                    .pick_left()
                    .expect("reader should be served")
                    .as_ref()
                    .to_vec()
            }));
        }
        for join in joins {
            got.push(join.join().expect("reader thread should not panic"));
        }
    });
    for part in got {
        assert_eq!(part, data[..64]);
    }
    let (reads, _, hits) = reader.shared_().stats_();
    assert_eq!(reads, 1);
    assert_eq!(hits, 4);
}

/// 测试目标：验证非 `u8` 元素布局下的元素偏移与返回页对齐。
/// - 手段：以 `PageLayout::new(1024, 4)` 写入 256 个 `u32` 的一页，hibernator
///   页为 1KiB；分别从元素偏移 0、16、32 读取 16 个元素并检查元素值。
/// - 判断：每次返回的 `u32` 切片与对应数据一致，且返回页地址按
///   `align_of::<u32>()` 对齐。
///
/// Validate alignment and item-index arithmetic for a non-`u8` element type.
/// - Means: write a page of 256 `u32` items with 1KiB hibernator pages, then read
///   at item offsets 0, 16, and 32 and inspect the values.
/// - Criteria: each returned `u32` slice matches the corresponding data, and the
///   returned page address is aligned for `u32`.
#[compio::test]
async fn typed_items_keep_alignment_() {
    let temp = TempFile_::new_("typed");
    let hib = Hibernator::<u32>::create(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z1KB, 3).expect("valid config"),
        PageLayout::new(1024, 4),
    )
    .expect("hibernator creation");
    let (mut writer, reader) = hib.split(PageLayout::new(1024, 4));
    let data: Vec<u32> = (0..256u32).map(|i| 1000 + i).collect();
    write_page_(&mut writer, 0, &data)
        .await
        .expect("write page");

    let demand = Demand::no_more_than(16);
    let page = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("read head");
    assert_eq!(
        page.as_ref().as_ptr() as usize % core::mem::align_of::<u32>(),
        0
    );
    assert_eq!(page.as_ref(), &data[..16]);
    drop(page);

    let page = read_page_(&reader, 0, 16, &demand)
        .await
        .pick_left()
        .expect("read middle");
    assert_eq!(
        page.as_ref().as_ptr() as usize % core::mem::align_of::<u32>(),
        0
    );
    assert_eq!(page.as_ref(), &data[16..32]);
    drop(page);

    let page = read_page_(&reader, 0, 32, &demand)
        .await
        .pick_left()
        .expect("read later offset");
    assert_eq!(
        page.as_ref().as_ptr() as usize % core::mem::align_of::<u32>(),
        0
    );
    assert_eq!(page.as_ref(), &data[32..48]);
    drop(page);
}

/// 测试目标：验证关闭写端后已提交页仍可读，未提交页返回 `Closing`，写端拒绝写入。
/// - 手段：写入第 0 页并关闭写端；分别读取第 0、1 页，再尝试写入第 1 页。
/// - 判断：第 0 页内容仍正确；第 1 页读取返回 `Closing`；关闭后写入返回
///   `HibernatorError::Closed`。
///
/// Validate that closing the writer keeps committed pages readable, reports
/// `Closing` for uncommitted pages, and rejects further writes.
/// - Means: write page 0, close the writer, read pages 0 and 1, then try to write
///   page 1.
/// - Criteria: page 0 still matches; reading page 1 returns `Closing`; writing
///   after close returns `HibernatorError::Closed`.
#[compio::test]
async fn close_keeps_committed_pages_and_rejects_writes_() {
    let temp = TempFile_::new_("close");
    let hib = create_hib_(&temp, 3, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(2048, 1));
    let data: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();
    write_page_(&mut writer, 0, &data)
        .await
        .expect("write page");

    let demand = Demand::no_more_than(8);
    let err = read_page_(&reader, 1, 0, &demand)
        .await
        .pick_right()
        .expect("uncommitted page should not be readable");
    assert_eq!(err, PebbConsumerError::Drained);

    TrHibernatorWrite::close_async(&mut writer)
        .await
        .expect("close should succeed");
    let page = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("committed page remains readable after close");
    assert_eq!(page.as_ref(), &data[..8]);
    drop(page);
    let err = read_page_(&reader, 1, 0, &demand)
        .await
        .pick_right()
        .expect("future page should report closing");
    assert_eq!(err, PebbConsumerError::Closing);
    let err = write_page_(&mut writer, 1, &data)
        .await
        .expect_err("write after close must fail");
    assert_eq!(err, HibernatorError::Closed);
}

/// 测试目标：验证写端页号/长度校验与立即取消路径。
/// - 手段：先以已取消的令牌发起第 0 页写入，再正常写入第 0 页；随后尝试写入
///   长度为 2047 字节的第 1 页与跳过顺序直接写入第 2 页；最后以已取消令牌读取第 0 页。
/// - 判断：取消的写入返回 `Cancelled` 且不提交页；短页返回 `InvalidPageLength`；
///   跳页返回 `UnexpectedPage`；取消的读取返回 `PebbConsumerError::Cancelled`；
///   正常写入后的页可读取。
///
/// Validate writer page/length checks and immediately cancelled operations.
/// - Means: attempt page 0 with a cancelled token, then write page 0 normally;
///   attempt page 1 with 2047 bytes and page 2 out of order; finally read page 0
///   through a cancelled token.
/// - Criteria: the cancelled write returns `Cancelled` and commits nothing; the
///   short page returns `InvalidPageLength`; the skipped page returns
///   `UnexpectedPage`; the cancelled read returns `PebbConsumerError::Cancelled`;
///   the normally written page remains readable.
#[compio::test]
async fn validation_and_immediate_cancellation_() {
    let temp = TempFile_::new_("validate");
    let hib = create_hib_(&temp, 3, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(2048, 1));
    let data: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();

    let write_future =
        TrHibernatorWrite::write_page_async(&mut writer, 0, &data).may_cancel_with(CancelledToken);
    let err = write_future.await.expect_err("cancelled write must fail");
    assert_eq!(err, HibernatorError::Cancelled);

    write_page_(&mut writer, 0, &data)
        .await
        .expect("write page 0");
    let short = vec![0u8; 2047];
    let err = write_page_(&mut writer, 1, &short)
        .await
        .expect_err("short page must fail");
    assert_eq!(
        err,
        HibernatorError::InvalidPageLength {
            expected: 2048,
            got: 2047,
        }
    );
    let err = write_page_(&mut writer, 2, &data)
        .await
        .expect_err("skipped page must fail");
    assert_eq!(
        err,
        HibernatorError::UnexpectedPage {
            expected: 1,
            got: 2,
        }
    );

    let demand = Demand::no_more_than(8);
    let read_future =
        TrHibernatorRead::read_page_async(&reader, 0, 0, &demand).may_cancel_with(CancelledToken);
    assert_send_(&read_future);
    let out = read_future.await;
    let err = out.pick_right().expect("cancelled read must fail");
    assert_eq!(err, PebbConsumerError::Cancelled);
    let page = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_left()
        .expect("page remains readable");
    assert_eq!(page.as_ref(), &data[..8]);
}

/// 测试目标：验证构造布局与 `split` 布局不一致时不会按错误对齐或长度解释字节。
/// - 手段：以 `PageLayout::new(2048, 1)` 构造 hibernator，却用
///   `PageLayout::new(1024, 1)` 拆分；随后分别尝试写入与读取。
/// - 判断：写入返回 `InvalidLayout`，读取返回
///   `PebbConsumerError::Hibernator(InvalidLayout)`。
///
/// Validate that a layout mismatch between construction and split is rejected
/// instead of interpreting bytes with the wrong length or alignment.
/// - Means: construct the hibernator with PageLayout::new(2048, 1) but split
///   it with PageLayout::new(1024, 1), then attempt a write and a read.
/// - Criteria: the write returns InvalidLayout and the read returns
///   PebbConsumerError::Hibernator(InvalidLayout).
#[compio::test]
async fn mismatched_split_layout_reports_invalid_layout_() {
    let temp = TempFile_::new_("layout-mismatch");
    let hib = create_hib_(&temp, 3, PageLayout::new(2048, 1));
    let (mut writer, reader) = hib.split(PageLayout::new(1024, 1));
    let data = vec![0u8; 1024];
    let err = write_page_(&mut writer, 0, &data)
        .await
        .expect_err("mismatched layout write must fail");
    assert_eq!(err, HibernatorError::InvalidLayout);

    let demand = Demand::no_more_than(8);
    let err = read_page_(&reader, 0, 0, &demand)
        .await
        .pick_right()
        .expect("mismatched layout read must fail");
    assert_eq!(
        err,
        PebbConsumerError::Hibernator(HibernatorError::InvalidLayout)
    );
}

fn wait_until_absent_(path: &Path) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    while path.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    !path.exists()
}

/// 测试目标：验证默认配置在最后一个 hibernator 句柄释放后删除数据文件。
/// - 手段：以默认配置创建 hibernator，确认文件已创建，drop 该句柄，等待 I/O
///   线程退出并检查路径。
/// - 判断：文件在超时前消失。
///
/// Validate that the default configuration removes the data file after the
/// last hibernator handle is dropped.
/// - Means: create a hibernator with the default configuration, verify the file
///   exists, drop the handle, and poll the path while the I/O thread exits.
/// - Criteria: the path disappears before the timeout.
#[test]
fn default_config_removes_file_on_exit_() {
    let temp = TempFile_::new_("remove-default");
    let path = temp.path_().to_path_buf();
    let layout = PageLayout::new(2048, 1);
    let hib = Hibernator::<u8>::create(
        path.clone(),
        HibernatorConfig::new(PageSize::Z1KB, 3).expect("valid config"),
        layout,
    )
    .expect("hibernator creation");
    assert!(path.exists(), "file should be created by create");
    drop(hib);
    assert!(
        wait_until_absent_(&path),
        "default config must remove the data file on exit"
    );
}

/// 测试目标：验证 `with_retain_file(true)` 会保留数据文件。
/// - 手段：以保留选项创建 hibernator，drop 句柄后等待 I/O 线程退出窗口，再检查
///   文件路径。
/// - 判断：句柄释放后文件仍然存在。
///
/// Validate that with_retain_file(true) keeps the data file after exit.
/// - Means: create a hibernator with the retain option, drop the handle, wait
///   for the I/O thread exit window, and inspect the path.
/// - Criteria: the file still exists after the handle is released.
#[test]
fn retained_config_keeps_file_on_exit_() {
    let temp = TempFile_::new_("retain");
    let path = temp.path_().to_path_buf();
    let layout = PageLayout::new(2048, 1);
    let hib = Hibernator::<u8>::create(
        path.clone(),
        HibernatorConfig::new(PageSize::Z1KB, 3)
            .expect("valid config")
            .with_retain_file(true),
        layout,
    )
    .expect("hibernator creation");
    assert!(path.exists(), "file should be created by create");
    drop(hib);
    std::thread::sleep(Duration::from_millis(200));
    assert!(path.exists(), "retained config must keep the data file");
}

static PROBE_ALLOCS_: AtomicUsize = AtomicUsize::new(0);
static PROBE_BAD_: AtomicUsize = AtomicUsize::new(0);
static PROBE_PAGE_: AtomicUsize = AtomicUsize::new(0);

struct ProbeAlloc_;

unsafe impl Allocator for ProbeAlloc_ {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        PROBE_ALLOCS_.fetch_add(1, Ordering::SeqCst);
        if layout.size() != PROBE_PAGE_.load(Ordering::SeqCst) {
            PROBE_BAD_.fetch_add(1, Ordering::SeqCst);
        }
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() != PROBE_PAGE_.load(Ordering::SeqCst) {
            PROBE_BAD_.fetch_add(1, Ordering::SeqCst);
        }
        // SAFETY: 调用方保证该分配来自本分配器对 Global 的转发，且只归还一次。
        unsafe {
            Global.deallocate(ptr, layout);
        }
    }
}

/// 测试目标：验证 hibernator 自身只通过传入的 `Allocator` 申请标准整页。
/// - 手段：用会记录每次分配大小的 `ProbeAlloc_` 创建 4KiB 页、5 页内存的
///   hibernator；创建过程中统计分配次数与非页大小分配次数。
/// - 判断：分配次数恰为 5（控制页 1 + 数据页 4），非页大小分配次数为 0。
///
/// Validate that the hibernator only requests standard-size pages from the
/// supplied allocator.
/// - Means: create a hibernator with 4KiB pages and 5 memory pages using a
///   `ProbeAlloc_` that records every allocation size.
/// - Criteria: exactly 5 allocations happen (one control page plus four data
///   pages) and no allocation has a size different from 4KiB.
#[test]
fn allocator_only_receives_full_page_requests_() {
    PROBE_ALLOCS_.store(0, Ordering::SeqCst);
    PROBE_BAD_.store(0, Ordering::SeqCst);
    PROBE_PAGE_.store(4096, Ordering::SeqCst);
    let temp = TempFile_::new_("alloc");
    let _hib = Hibernator::<u8, ProbeAlloc_>::create_in(
        temp.path_(),
        HibernatorConfig::new(PageSize::Z4KB, 5).expect("valid config"),
        PageLayout::new(2048, 1),
        ProbeAlloc_,
    )
    .expect("hibernator creation");
    assert_eq!(PROBE_ALLOCS_.load(Ordering::SeqCst), 5);
    assert_eq!(PROBE_BAD_.load(Ordering::SeqCst), 0);
}
