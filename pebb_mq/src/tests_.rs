//! PEBB 单元测试。
//!
//! 本文件里的异步用例使用 crate 的 [`dual_runtime_test_`] 宏，在 tokio 与
//! compio 两个真实运行时下各跑一遍。

use core::{
    alloc::Layout,
    future::{Future, IntoFuture},
    mem::MaybeUninit,
    pin::pin,
    ptr::NonNull,
    sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use alloc::{
    alloc::{AllocError, Allocator, Global},
    boxed::Box,
    format,
    string::String,
    sync::Arc,
    vec,
    vec::Vec,
};

use std::sync::Mutex;

use abs_buff::{
    Demand, TrBuffFlush, TrBuffRead, TrBuffTryFlush, TrBuffTryRead, TrBuffTryWrite, TrBuffWrite,
    buffer::{TrConsumerState, TrProducerState, TrSegmMut, TrSegmRef, TrSegmView},
    x_deps::abs_cancel::{CancelledToken, TrMayCancel},
};

use super::{
    Blackhole, PageLayout, PageSize, Pebb, PebbConfig, PebbConsumerError, PebbProducerError,
    PebbReader, PebbWriter,
    page_::{AttachError, PageHandle, PageHeader, READER_MASK, STATE_EVICTING, STATE_SEALED},
    park_::ParkAsync,
};
use crate::test_support_::dual_runtime_test_;

type TestPebb = Pebb<u8, Blackhole, Global>;
type TestWriter<'a> = PebbWriter<&'a TestPebb, u8, Blackhole, Global>;
type TestReader<'a> = PebbReader<&'a TestPebb, u8, Blackhole, Global>;
type TestLabelPebb = Pebb<String, Blackhole, Global>;
type TestLabelWriter<'a> = PebbWriter<&'a TestLabelPebb, String, Blackhole, Global>;
type TestLabelReader<'a> = PebbReader<&'a TestLabelPebb, String, Blackhole, Global>;

fn new_test_pebb_(max_pages: usize, high_water: Option<usize>) -> TestPebb {
    let mut cfg = PebbConfig::new(PageSize::Z1KB, max_pages).expect("valid max_pages");
    if let Some(high) = high_water {
        cfg = cfg.with_high_water(high).expect("valid high water mark");
    }
    Pebb::<u8>::new(cfg, Blackhole::new()).expect("valid PEBB config")
}

async fn write_all_(writer: &mut TestWriter<'_>, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("write_async should find a writable segment");
        let moved = segm.move_items_from(&data[offset..]);
        assert!(moved > 0, "a writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

async fn read_segment_(reader: &mut TestReader<'_>, demand: &Demand<usize>) -> Vec<u8> {
    let some = reader.read_async(demand).await;
    let mut segm = some
        .pick_left()
        .expect("read_async should find a readable segment");
    let take = segm.least_count();
    let mut staging = Vec::with_capacity(take);
    staging.resize_with(take, MaybeUninit::<u8>::uninit);
    let moved = segm.move_items_to(&mut staging[..]);
    assert_eq!(moved, take, "segment should release all reported items");
    drop(segm);
    staging
        .into_iter()
        .map(|m| {
            // SAFETY: `move_items_to` 已把前 `take` 个槽位初始化为 `u8`。
            unsafe { m.assume_init() }
        })
        .collect()
}

async fn read_exact_(reader: &mut TestReader<'_>, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let part = read_segment_(reader, &demand).await;
        out.extend_from_slice(&part);
    }
    out
}

async fn write_labels_(writer: &mut TestLabelWriter<'_>, data: &[String]) {
    let source: Vec<MaybeUninit<String>> = data.iter().cloned().map(MaybeUninit::new).collect();
    let mut offset = 0usize;
    while offset < source.len() {
        let demand = Demand::no_more_than(source.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("write_async should find a writable segment");
        let moved = segm.move_items_from(&source[offset..]);
        assert!(moved > 0, "a writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

async fn read_labels_(reader: &mut TestLabelReader<'_>, len: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let some = reader.read_async(&demand).await;
        let mut segm = some
            .pick_left()
            .expect("read_async should find a readable segment");
        let take = segm.least_count();
        let mut staging = Vec::with_capacity(take);
        staging.resize_with(take, MaybeUninit::<String>::uninit);
        let moved = segm.move_items_to(&mut staging[..]);
        assert_eq!(moved, take, "segment should release all reported items");
        drop(segm);
        out.extend(staging.into_iter().map(|item| {
            // SAFETY: `move_items_to` 已把前 `take` 个槽位初始化为 String。
            unsafe { item.assume_init() }
        }));
    }
    out
}

/// 验证 hot 路径的写入、读取以及 `try_clone` 广播语义。
/// - 手段：从最旧 hot page 创建原始 reader，写入一段数据后用 `try_clone`
///   派生第二个 reader，再分别读取同一份数据。
/// - 判断：两个 reader 读到的内容一致，证明每个 reader 有独立游标、共享同一份
///   页数据。
///
/// Validate the hot write/read path and try_clone broadcast semantics.
/// - Means: create the initial reader at the oldest hot page, write a payload,
///   derive a second reader with try_clone, and read the same payload from both.
/// - Criteria: both readers observe identical bytes, proving independent
///   cursors over the same page data.
async fn hot_write_read_and_clone_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let mut clone = reader.try_clone().expect("clone reader");

    let data: Vec<u8> = (0..200u32).map(|x| x as u8).collect();
    write_all_(&mut writer, &data).await;

    let got1 = read_exact_(&mut reader, data.len()).await;
    let got2 = read_exact_(&mut clone, data.len()).await;
    assert_eq!(got1, data);
    assert_eq!(got2, data);
}

dual_runtime_test_!(hot_write_read_and_clone_);

/// 验证页尾允许短读：当前页只剩 1 个可读单元而请求 `exactly(2)` 时，
/// 返回长度为 1 的段，下一次读取接到下一页。
/// - 手段：写入 `capacity + 1` 个字节形成两页；先消费第一页的前
///   `capacity - 1` 个单元，再以 `Demand::exactly(2)` 读取。
/// - 判断：该段长度为 1；随后读取到的下一个字节是第 `capacity` 个元素。
///
/// Validate that a page tail may produce a short read: when only one readable
/// item remains and Demand::exactly(2) is requested, the returned segment has
/// length one and the next read continues on the following page.
/// - Means: write capacity + 1 bytes to form two pages, consume capacity - 1
///   items from page zero, then issue Demand::exactly(2).
/// - Criteria: the segment length is one; the next byte read is the item at
///   index capacity.
async fn short_read_at_page_tail_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..=capacity).map(|x| x as u8).collect();
    write_all_(&mut writer, &data).await;

    let prefix = read_exact_(&mut reader, capacity - 1).await;
    assert_eq!(prefix, data[..capacity - 1]);

    let short = read_segment_(&mut reader, &Demand::exactly(2)).await;
    assert_eq!(short.len(), 1, "page tail should allow a short read");
    assert_eq!(short[0], data[capacity - 1]);

    let next = read_exact_(&mut reader, 1).await;
    assert_eq!(next[0], data[capacity]);
}

dual_runtime_test_!(short_read_at_page_tail_);

/// 验证页尾允许短写：当前页只剩 1 个槽位而请求 `exactly(2)` 时，写段长度
/// 为 1，且写入提交后数据正确。
/// - 手段：写入 `capacity - 1` 个字节后调用 `try_write(exactly(2))`。
/// - 判断：段的最多可写单元数为 1；写入并提交后可由 reader 读回。
///
/// Validate that a page tail may produce a short write: when one slot remains
/// and Demand::exactly(2) is requested, the segment length is one and the
/// committed data is correct.
/// - Means: write capacity - 1 bytes, then call try_write(exactly(2)).
/// - Criteria: the segment reports one writable item; after commit the reader
///   observes the complete payload.
async fn short_write_at_page_tail_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..capacity).map(|x| x as u8).collect();
    write_all_(&mut writer, &data[..capacity - 1]).await;

    let some = writer.try_write(&Demand::exactly(2));
    let mut segm = some
        .pick_left()
        .expect("there is one free slot in the current page");
    assert_eq!(segm.least_count(), 1);
    let moved = segm.move_items_from(&data[capacity - 1..]);
    assert_eq!(moved, 1);
    drop(segm);

    let got = read_exact_(&mut reader, capacity).await;
    assert_eq!(got, data);
}

dual_runtime_test_!(short_write_at_page_tail_);

/// 测试目标：验证 reader 落后时新页走绕过路径，旧 hot 页保留，被绕过的完整页
/// 从黑洞冷路径读取时报告 `Lost`。
/// - 手段：4 页上限、水位 2；写满 3 页再多写 1 字节（第 3 页为部分尾页），
///   让从第 0 页开始的 reader 先读前两页，再读取下一页。
/// - 判断：前两页内容完整（说明旧 hot 页未因新页到来被淘汰）；之后读取返回
///   `Lost { next_page: 3 }`；绕过计数至少 2、淘汰计数至少 1、持久化上界为 3；
///   第 3 页的部分尾页仍可读取。
///
/// Validate that when readers fall behind, new pages are bypassed while older
/// hot pages are retained, and a bypassed full page reports Lost on the
/// blackhole cold path.
/// - Means: with max pages 4 and high water 2, fill three pages plus one byte
///   (the fourth page is a partial tail), let a reader starting at page zero
///   read the first two pages, then issue one more read.
/// - Criteria: the first two pages match exactly; the next read returns
///   Lost { next_page: 3 }; bypass count is at least 2, eviction count at least
///   1, persisted-through is 3; the partial tail page remains readable.
async fn bypass_when_reader_lags_keeps_hot_pages_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..(3 * capacity + 1)).map(|x| (x % 251) as u8).collect();
    write_all_(&mut writer, &data).await;
    assert!(reader.debug_bypass_count_() >= 2);
    assert!(reader.debug_eviction_count_() >= 1);
    assert_eq!(reader.debug_persisted_through_(), 3);

    let got = read_exact_(&mut reader, 2 * capacity).await;
    assert_eq!(got, &data[..2 * capacity]);

    let next_demand = Demand::no_more_than(1);
    let next = reader.read_async(&next_demand).await;
    match next.pick_right() {
        Some(PebbConsumerError::Lost { next_page }) => {
            assert_eq!(next_page, 3);
        }
        _ => panic!("bypassed full page should produce Lost"),
    }

    let tail = read_exact_(&mut reader, 1).await;
    assert_eq!(tail, &data[3 * capacity..]);
}

dual_runtime_test_!(bypass_when_reader_lags_keeps_hot_pages_);

/// 测试目标：验证 reader 紧跟尾部时策略选择淘汰已越过的旧页并准入新页，而不是
/// 盲目绕过。
/// - 手段：水位 2、上限 4；写满第 0 页和第 1 页开头，让 reader 读到第 1 页后
///   继续写满第 1 页，再写 1 字节触发第 2 页分配。
/// - 判断：绕过计数为 0，淘汰计数至少 1，且 reader 能从第 1 页剩余部分读到
///   第 2 页的数据，说明新页被正常准入。
///
/// Validate that a reader close to the tail makes the policy evict an already
/// passed older page and admit the new page instead of bypassing.
/// - Means: with high water 2 and max pages 4, write page zero and the start
///   of page one, let the reader reach page one, fill the rest of page one,
///   then write one byte to trigger page two allocation.
/// - Criteria: bypass count is zero, eviction count is at least one, and the
///   reader reads the rest of page one and the new page two bytes.
async fn reader_close_to_tail_admits_new_page_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..(2 * capacity + 1)).map(|x| (x % 251) as u8).collect();

    write_all_(&mut writer, &data[..capacity + 1]).await;
    let prefix = read_exact_(&mut reader, capacity + 1).await;
    assert_eq!(prefix, &data[..capacity + 1]);

    write_all_(&mut writer, &data[capacity + 1..]).await;
    assert_eq!(reader.debug_bypass_count_(), 0);
    assert!(reader.debug_eviction_count_() >= 1);
    assert!(reader.debug_bypass_page_().is_none());

    let rest = read_exact_(&mut reader, capacity).await;
    assert_eq!(rest, &data[capacity + 1..]);
}

dual_runtime_test_!(reader_close_to_tail_admits_new_page_);

/// 测试目标：验证 victim 按 reader 游标分布选择 next-use 最远的页，而不是固定
/// 淘汰最旧页。
/// - 手段：水位 5、上限 8；写满 5 页后，让快读者读到第 3 页、慢读者仍在第 0
///   页；再写 1 字节触发第 5 页分配。按分布第 2 页距离最远（慢读者需它，快
///   读者已越过），应被淘汰。
/// - 判断：绕过计数为 0；持久化上界为 3；慢读者读完第 0、1 页后读取第 2 页
///   返回 `Lost { next_page: 3 }`，证明被淘汰的是第 2 页而非最旧的第 0 页。
///
/// Validate that the victim is chosen by the farthest reader-cursor next use,
/// not simply the oldest page.
/// - Means: with high water 5 and max pages 8, fill five pages, advance a fast
///   reader to page three while a slow reader stays on page zero, then write
///   one byte to trigger allocation of page five. Page two has the farthest
///   next use under this distribution and should be evicted.
/// - Criteria: bypass count is zero; persisted-through is 3; after the slow
///   reader reads pages zero and one, reading page two reports
///   Lost { next_page: 3 }, proving page two was the victim rather than page
///   zero.
async fn victim_selection_uses_reader_cursors_() {
    let mut pebb = new_test_pebb_(8, Some(5));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut slow) = pebb.split().expect("slow reader");
    let mut fast = slow.try_clone().expect("fast reader");
    let data: Vec<u8> = (0..(5 * capacity + 1)).map(|x| (x % 251) as u8).collect();

    write_all_(&mut writer, &data[..5 * capacity]).await;
    let fast_prefix = read_exact_(&mut fast, 3 * capacity + 1).await;
    assert_eq!(fast_prefix, &data[..3 * capacity + 1]);

    write_all_(&mut writer, &data[5 * capacity..]).await;
    assert_eq!(slow.debug_bypass_count_(), 0);
    assert!(slow.debug_eviction_count_() >= 1);
    assert_eq!(slow.debug_persisted_through_(), 3);

    let hot = read_exact_(&mut slow, 2 * capacity).await;
    assert_eq!(hot, &data[..2 * capacity]);
    let next_demand = Demand::no_more_than(1);
    let next = slow.read_async(&next_demand).await;
    match next.pick_right() {
        Some(PebbConsumerError::Lost { next_page }) => assert_eq!(next_page, 3),
        _ => panic!("page two should have been selected as the victim"),
    }
}

dual_runtime_test_!(victim_selection_uses_reader_cursors_);

/// 测试目标：验证所有 reader 关闭时策略回退到淘汰旧页，不会持续绕过新页。
/// - 手段：水位 2、上限 4；split 后立即 drop reader，再写满 3 页；写端释放后
///   检查核心计数。
/// - 判断：绕过计数为 0，淘汰计数至少 1，且没有残留绕过页。
///
/// Validate that with all readers closed the policy falls back to evicting old
/// pages instead of bypassing every new page.
/// - Means: with high water 2 and max pages 4, drop the reader right after
///   split, fill three pages, release the writer, and inspect core counters.
/// - Criteria: bypass count is zero, eviction count is at least one, and no
///   bypass page remains.
async fn all_readers_closed_falls_back_to_eviction_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, reader) = pebb.split().expect("first reader");
    drop(reader);
    let data: Vec<u8> = (0..(3 * capacity)).map(|x| (x % 251) as u8).collect();
    write_all_(&mut writer, &data).await;
    drop(writer);
    assert_eq!(pebb.bypass_count_(), 0);
    assert!(pebb.eviction_count_() >= 1);
    assert!(pebb.bypass_page_no_().is_none());
}

dual_runtime_test_!(all_readers_closed_falls_back_to_eviction_);

/// 测试目标：验证 reader 暂停时生产者仍能连续绕过写入，不会因页帧不足死锁。
/// - 手段：水位 2、上限 4；读者停在第 0 页不前进，生产者连续写 16 页。
/// - 判断：写入全部完成且不需要等待；绕过计数至少为 14，持久化上界为 15；
///   读者仍能从热路径读完前两页，随后读取第 2 页返回 `Lost { next_page: 15 }`。
///
/// Validate that a paused reader does not starve the producer when pages are
/// streamed through the bypass path.
/// - Means: with high water 2 and max pages 4, keep a reader parked on page
///   zero while producing 16 pages.
/// - Criteria: all writes complete without waiting; bypass count is at least
///   14 and persisted-through is 15; the reader still reads the two hot pages
///   and then reports Lost { next_page: 15 } on page two.
async fn paused_reader_does_not_starve_producer_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let pages = 16usize;
    let data: Vec<u8> = (0..(pages * capacity)).map(|x| (x % 251) as u8).collect();
    write_all_(&mut writer, &data).await;
    assert!(reader.debug_bypass_count_() >= pages as u64 - 2);
    assert_eq!(reader.debug_persisted_through_(), pages as u64 - 1);

    let hot = read_exact_(&mut reader, 2 * capacity).await;
    assert_eq!(hot, &data[..2 * capacity]);
    let next_demand = Demand::no_more_than(1);
    let next = reader.read_async(&next_demand).await;
    match next.pick_right() {
        Some(PebbConsumerError::Lost { next_page }) => {
            assert_eq!(next_page, pages as u64 - 1);
        }
        _ => panic!("bypassed pages should be reported lost by the blackhole"),
    }
}

dual_runtime_test_!(paused_reader_does_not_starve_producer_);

/// 测试目标：验证异步写入在开始绕过决策前被取消时不会留下半成品状态。
/// - 手段：水位 2；写满两页后，用已取消的 `CancelledToken` 发起下一次写，
///   确认返回 `Cancelled`、绕过计数与持久化上界不变；随后正常重试写 1 字节。
/// - 判断：取消后没有绕过页、计数为 0；重试后绕过计数变为 1，且 reader 仍能
///   从 hot 路径读回前两页。
///
/// Validate that cancelling an async write before the bypass decision leaves
/// no partial state.
/// - Means: with high water 2 and two full pages, issue the next write with an
///   already cancelled `CancelledToken`; observe `Cancelled` with unchanged
///   bypass count and persisted-through; retry normally with one byte.
/// - Criteria: after cancellation there is no bypass page and counters stay
///   zero; after retry bypass count becomes one and both initial pages remain
///   readable through the hot path.
async fn cancelled_write_leaves_bypass_state_untouched_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..(3 * capacity + 1)).map(|x| (x % 251) as u8).collect();
    write_all_(&mut writer, &data[..2 * capacity]).await;

    let demand = Demand::no_more_than(1);
    let cancelled = TrBuffWrite::write_async(&mut writer, &demand)
        .may_cancel_with(CancelledToken)
        .await;
    match cancelled.pick_right() {
        Some(PebbProducerError::Cancelled) => {}
        _ => panic!("cancelled write must report Cancelled"),
    }
    assert_eq!(reader.debug_bypass_count_(), 0);
    assert_eq!(reader.debug_persisted_through_(), 0);
    assert!(reader.debug_bypass_page_().is_none());

    write_all_(&mut writer, &data[2 * capacity..2 * capacity + 1]).await;
    assert_eq!(reader.debug_bypass_count_(), 1);
    let hot = read_exact_(&mut reader, 2 * capacity).await;
    assert_eq!(hot, &data[..2 * capacity]);
}

dual_runtime_test_!(cancelled_write_leaves_bypass_state_untouched_);

/// 验证强制摘除 reader 页引用后，慢 reader 的页游标仍会压住保留水位。
/// - 手段：两页水位、四页上限；写满两页再多写 1 字节，使第 0 页淘汰并强制
///   摘除仍未读完的 reader；不 drop reader，检查核心的 `retain_floor_`。
/// - 判断：reader 仍在第 0 页，保留水位保持为 0，不会因页引用被摘除而后退到
///   更旧的 hot page 之后。
///
/// Validate that a slow reader's page cursor still holds the retain floor after
/// its page reference is forcibly detached.
/// - Means: with high water 2 and max pages 4, write two full pages plus one
///   byte so page zero is evicted and the unread reader is forcibly detached;
///   keep the reader alive and inspect the core retain_floor_.
/// - Criteria: the reader is still on page zero, so the retain floor remains 0
///   instead of advancing past the reader's page.
async fn retain_floor_keeps_detached_reader_page_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let capacity = pebb.items_per_page_();
    let (mut writer, reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = vec![0u8; 2 * capacity + 1];
    write_all_(&mut writer, &data).await;
    assert_eq!(reader.retain_floor_(), 0);
}

dual_runtime_test_!(retain_floor_keeps_detached_reader_page_);

/// 验证 close 后 reader 先读完剩余数据，再得到 `Closing`；`flush_async`
/// 对黑洞立即成功。
/// - 手段：写入 17 字节，`flush_async` 后 `close_async`，读取全部数据，再读一次。
/// - 判断：数据一致；后续读取返回 `PebbConsumerError::Closing`。
///
/// Validate that after close a reader first drains remaining data and then
/// observes Closing; flush_async succeeds immediately with the blackhole.
/// - Means: write 17 bytes, call flush_async and close_async, read all bytes,
///   then issue one more read.
/// - Criteria: the read data matches; the extra read returns
///   PebbConsumerError::Closing.
async fn flush_and_close_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<u8> = (0..17u8).collect();
    write_all_(&mut writer, &data).await;

    writer
        .flush_async()
        .await
        .expect("blackhole flush succeeds");
    writer
        .close_async()
        .await
        .expect("blackhole close succeeds");

    let got = read_exact_(&mut reader, data.len()).await;
    assert_eq!(got, data);
    let tail_demand = Demand::no_more_than(1);
    let tail = reader.read_async(&tail_demand).await;
    assert!(matches!(
        tail.pick_right(),
        Some(PebbConsumerError::Closing)
    ));
}

dual_runtime_test_!(flush_and_close_);

/// 验证同步 `try_write` 在需要异步淘汰时只返回 `Stuffed`，不会自行启动
/// 淘汰；异步 `write_async` 则能推进淘汰并完成写入。
/// - 手段：水位设为 1，写满第 0 页后让 reader 登记在第 0 页；继续写入触发
///   满页淘汰。
/// - 判断：相关同步尝试返回 `Stuffed`；异步写入最终成功，reader 可读到数据。
///
/// Validate that synchronous try_write reports Stuffed when asynchronous
/// eviction is required and does not start eviction itself; write_async can
/// drive eviction and complete the write.
/// - Means: set high water to one, register a reader on page zero, fill that
///   page, and continue writing to trigger full-page eviction.
/// - Criteria: the synchronous attempt returns Stuffed; the asynchronous write
///   eventually succeeds and its data is observable.
async fn try_write_reports_stuffed_when_eviction_needed_() {
    let mut pebb = new_test_pebb_(2, Some(1));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("first reader");

    // 让 reader 先登记在第 0 页，避免它被立刻回收。
    write_all_(&mut writer, &[0u8; 1][..]).await;
    let _ = read_exact_(&mut reader, 1).await;

    // 填满第 0 页；此时状态仍是 WRITING。
    let rest = vec![1u8; capacity - 1];
    write_all_(&mut writer, &rest).await;

    // 再写 1 字节需要开新页；水位为 1，必须先淘汰第 0 页。
    let some = writer.try_write(&Demand::no_more_than(1));
    match some.pick_right() {
        Some(PebbProducerError::Stuffed) => {}
        _ => panic!("sync write should report Stuffed before eviction"),
    }

    // 异步路径会启动并等待黑洞淘汰，随后分配第 1 页。
    write_all_(&mut writer, &[2u8; 1][..]).await;
}

dual_runtime_test_!(try_write_reports_stuffed_when_eviction_needed_);

/// 验证淘汰完成后空闲慢 reader 被强制摘除页引用，生产者无需等待 reader 释放。
/// - 手段：两页上限、水位 1；写满第 0 页并让 r0/r1 读取，再写 1 字节触发第 0 页
///   淘汰；r1 继续读到第 1 页，填满第 1 页后让 writer 需要第 2 页。两个 reader 都
///   保持存活且没有 drop。
/// - 判断：writer 的 `write_async` 首次 poll 即返回 `Ready` 并给出长度为 1 的写段，
///   不再因空闲 reader 仍登记在已淘汰页上而进入 `Pending`。
///
/// Validate that idle slow readers are forcibly detached after eviction so the
/// producer need not wait for reader release.
/// - Means: with two pages and high water 1, fill page zero and let r0/r1 read,
///   write one more byte to evict page zero; r1 advances to page one, drains it,
///   and then the writer needs page two while both readers remain alive.
/// - Criteria: the writer's write_async returns Ready on its first poll with a
///   one-slot segment instead of parking because idle readers still referenced
///   evicted pages.
async fn forced_eviction_detaches_idle_readers_() {
    let mut pebb = new_test_pebb_(2, Some(1));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut r0) = pebb.split().expect("first reader");
    let mut r1 = r0.try_clone().expect("second reader");

    // 两页都准备就绪前的准备：先写满第 0 页，让两个 reader 都登记到第 0 页。
    let page0: Vec<u8> = (0..capacity).map(|x| x as u8).collect();
    write_all_(&mut writer, &page0).await;
    let _ = read_exact_(&mut r0, 1).await;
    let _ = read_exact_(&mut r1, capacity).await;

    // 第 capacity+1 个字节要求开第 1 页，触发第 0 页淘汰；r0/r1 都空闲登记在
    // 第 0 页上，淘汰完成后它们的页引用应被核心强制摘除。
    write_all_(&mut writer, &[7u8; 1][..]).await;
    // r1 的游标推进到第 1 页并读走 1 个字节，从而登记到第 1 页。
    let _ = read_exact_(&mut r1, 1).await;

    // 填满第 1 页。
    let filler = vec![9u8; capacity - 1];
    write_all_(&mut writer, &filler).await;

    // 再写 1 字节需要第 2 页；r1 空闲登记在第 1 页上，但淘汰后应被强制摘除。
    let demand = Demand::no_more_than(1);
    let mut write_fut = pin!(writer.write_async(&demand).into_future());
    let mut cx = Context::from_waker(Waker::noop());
    let first = write_fut.as_mut().poll(&mut cx);
    let some = match first {
        Poll::Ready(some) => some,
        Poll::Pending => panic!("forced reader detachment should avoid backpressure"),
    };
    let segm = some
        .pick_left()
        .expect("writer should receive a segment after forced eviction");
    assert_eq!(segm.least_count(), 1);
    drop(segm);
    drop(r0);
    drop(r1);
}

dual_runtime_test_!(forced_eviction_detaches_idle_readers_);

/// 验证活跃 `PebbSegmRef` 仍会在持有页内切片时钉住页帧，防止悬垂借用。
/// - 手段：水位 1、上限 2；r0 持有第 0 页活跃读段，写 1 字节触发第 1 页绕过；
///   r1 读满第 0 页并读取第 1 页后持有第 1 页活跃读段；填满第 1 页并触发其
///   淘汰，此时无空闲页帧会回退淘汰第 0 页，两页都被活跃读段钉住。确认写
///   future 为 `Pending`，再 drop r0 的读段并让同一 future 完成。
/// - 判断：首个 poll 为 `Pending`；释放一个活跃读段后 writer 完成并得到写段；
///   保留水位仍由第 0 页游标压住。
///
/// Validate that a live PebbSegmRef still pins its page frame while the reader
/// holds a slice into page memory.
/// - Means: with high water 1 and max pages 2, r0 holds an active segment on
///   page zero; writing one byte redirects to page one via bypass. r1 reads
///   page zero and then page one and holds an active segment there. Filling
///   page one triggers its eviction; with no free frame the fallback evicts
///   page zero as well, so both frames are pinned by live segments. Observe
///   the write future Pending, then drop r0's segment and await the same
///   future.
/// - Criteria: the first poll is Pending; after releasing one live segment the
///   writer completes and receives a segment; the retain floor is still held
///   by the page-zero cursor.
async fn active_segment_pins_frame_until_drop_() {
    let mut pebb = new_test_pebb_(2, Some(1));
    let capacity = pebb.items_per_page_();
    let (mut writer, mut r0) = pebb.split().expect("first reader");
    let mut r1 = r0.try_clone().expect("second reader");

    let page0: Vec<u8> = (0..capacity).map(|x| x as u8).collect();
    write_all_(&mut writer, &page0).await;
    let seg0 = r0
        .try_read(&Demand::no_more_than(1))
        .pick_left()
        .expect("r0 should hold an active segment on page zero");

    // reader 仍在第 0 页：新页走绕过路径，第 0 页继续保留为 hot。
    write_all_(&mut writer, &[7u8; 1][..]).await;

    // r1 读满第 0 页，再读取第 1 页首字节并持有其活跃读段。
    let _ = read_exact_(&mut r1, capacity).await;
    let demand = Demand::no_more_than(1);
    let seg1 = r1
        .try_read(&demand)
        .pick_left()
        .expect("r1 should hold an active segment on page one");

    let filler = vec![9u8; capacity - 1];
    write_all_(&mut writer, &filler).await;

    // 下一次写需要第 2 页：第 1 页先被淘汰，但没有空闲页帧时第 0 页也回退
    // 淘汰；两页都已 EVICTED 且分别被 seg0/seg1 钉住。
    let mut write_fut = pin!(writer.write_async(&demand).into_future());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        matches!(write_fut.as_mut().poll(&mut cx), Poll::Pending),
        "live segments must keep the producer parked"
    );

    drop(seg0);
    let some = write_fut.await;
    let segm = some
        .pick_left()
        .expect("writer should resume after an active segment is dropped");
    assert_eq!(segm.least_count(), 1);
    drop(segm);
    assert_eq!(r0.retain_floor_(), 0);
    drop(seg1);
    drop(r0);
    drop(r1);
}

dual_runtime_test_!(active_segment_pins_frame_until_drop_);

/// 验证等待未来页的 reader 会被新页分配定向唤醒。
/// - 手段：reader 尚无任何页时 poll 一次 `read_async` 确认 Pending；随后
///   writer 写入 1 字节触发页分配，再继续 await 同一个 read future。
/// - 判断：future 完成并读到该字节；说明 Future 等待集合会被新页分配唤醒。
///
/// Verify that a reader waiting for a future page is specifically woken by page
/// allocation.
/// - Means: poll read_async once before any page exists and observe Pending;
///   then let the writer write one byte to allocate a page and await the same
///   read future.
/// - Criteria: the future completes and yields that byte, proving the Future
///   wait set is woken by page allocation.
async fn future_page_reader_wakes_on_allocation_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let demand = Demand::no_more_than(1);
    let count = {
        let mut read_fut = pin!(reader.read_async(&demand).into_future());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            matches!(read_fut.as_mut().poll(&mut cx), Poll::Pending),
            "reader with no produced page must wait"
        );

        write_all_(&mut writer, &[42u8][..]).await;

        let some = read_fut.await;
        let segment = some
            .pick_left()
            .expect("page allocation should wake reader");
        let count = segment.least_count();
        drop(segment);
        count
    };
    assert_eq!(count, 1);
    let got = read_exact_(&mut reader, 1).await;
    assert_eq!(got, vec![42u8]);
}

dual_runtime_test_!(future_page_reader_wakes_on_allocation_);

/// 验证 PEBB 核心以及基于 `Arc` 共享句柄的读写端满足 `Send + Sync`。
/// - 手段：在编译期用泛型断言函数检查 `Pebb`、`PebbReader<Arc<..>>` 和
///   `PebbWriter<Arc<..>>`。
/// - 判断：函数能通过编译，说明跨线程任务使用所需的自动 trait 成立。
///
/// Validate that the PEBB core and the reader/writer handles based on an Arc
/// shared handle are Send + Sync.
/// - Means: statically assert the bounds for Pebb, PebbReader<Arc<..>>, and
///   PebbWriter<Arc<..>> through a generic helper.
/// - Criteria: the assertions compile, confirming the auto traits required by
///   cross-thread tasks.
#[test]
fn pebb_and_handles_are_send_sync_() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TestPebb>();
    assert_send_sync::<PebbReader<Arc<TestPebb>, u8, Blackhole, Global>>();
    assert_send_sync::<PebbWriter<Arc<TestPebb>, u8, Blackhole, Global>>();
}

/// 验证外部分配器 A 只看到页帧整页、元数据 BumpList 页和一次共享控制块分配。
/// - 手段：用 4KiB 页大小和记录布局大小的自定义 `Allocator` 创建 PEBB，拆分并
///   克隆 64 个 reader（迫使元数据 allocator 申请多块 1KiB 页），再写 1 字节触发
///   一个 4KiB 页帧；析构后检查 allocate/deallocate 的 size 序列。
/// - 判断：记录中同时有 4KiB 页帧和 1KiB 元数据页；除共享 allocator 控制块和
///   元数据 arena 的索引页外，所有 allocate/deallocate 大小都属于 {1KiB, 4KiB}，
///   说明读者槽位等小对象不直接逐个向 A 申请。
#[test]
fn allocator_sees_frame_pages_and_metadata_pages_() {
    let frame_size = 4096usize;
    let meta_size = 1024usize;
    let allocs = Arc::new(Mutex::new(Vec::new()));
    let deallocs = Arc::new(Mutex::new(Vec::new()));
    let alloc = TestAlloc_ {
        alloc_sizes_: allocs.clone(),
        dealloc_sizes_: deallocs.clone(),
    };
    let cfg = PebbConfig::new(PageSize::new(frame_size), 4).unwrap();
    {
        let mut pebb = Pebb::<u8, Blackhole, TestAlloc_>::new_in(cfg, Blackhole::new(), alloc)
            .expect("valid config");
        let (mut writer, reader) = pebb.split().expect("first reader");
        let mut clones = Vec::with_capacity(63);
        for _ in 0..63 {
            clones.push(reader.try_clone().expect("clone reader"));
        }
        let some = writer.try_write(&Demand::no_more_than(1));
        let segm = some.pick_left().expect("should allocate one page");
        drop(segm);
        drop(clones);
        drop(reader);
    }
    let allocs = allocs.lock().unwrap();
    let deallocs = deallocs.lock().unwrap();
    let odd_allocs = allocs
        .iter()
        .copied()
        .filter(|&size| size != frame_size && size != meta_size)
        .collect::<Vec<_>>();
    let odd_deallocs = deallocs
        .iter()
        .copied()
        .filter(|&size| size != frame_size && size != meta_size)
        .collect::<Vec<_>>();
    assert!(
        allocs.contains(&frame_size),
        "page frame allocation must be visible to A"
    );
    assert!(
        allocs.contains(&meta_size),
        "metadata allocator pages must be visible to A"
    );
    assert!(
        odd_allocs.len() <= 2,
        "only the shared allocator control block and the metadata arena's index \
         page may use other sizes: {odd_allocs:?}"
    );
    assert!(
        odd_deallocs.len() <= 2,
        "only the shared allocator control block and the metadata arena's index \
         page may use other sizes: {odd_deallocs:?}"
    );
    assert!(deallocs.contains(&frame_size));
}

struct TestAlloc_ {
    alloc_sizes_: Arc<Mutex<Vec<usize>>>,
    dealloc_sizes_: Arc<Mutex<Vec<usize>>>,
}

unsafe impl Allocator for TestAlloc_ {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.alloc_sizes_.lock().unwrap().push(layout.size());
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.dealloc_sizes_.lock().unwrap().push(layout.size());
        // SAFETY: `ptr`/`layout` 来自本分配器对 `Global::allocate` 的转发，
        // 调用方保证只归还一次。
        unsafe {
            Global.deallocate(ptr, layout);
        }
    }
}

fn read_and_consume_(reader: &mut TestReader<'_>, limit: usize) -> usize {
    let mut segment = reader
        .try_read(&Demand::no_more_than(limit))
        .pick_left()
        .expect("try_read should find a readable segment");
    let count = segment.least_count();
    assert!(count > 0, "a readable segment must not be empty");
    let mut staging = Vec::with_capacity(count);
    staging.resize_with(count, MaybeUninit::<u8>::uninit);
    let moved = segment.move_items_to(&mut staging[..]);
    assert_eq!(moved, count, "segment should release all reported items");
    drop(segment);
    count
}

struct CountingWake_ {
    count_: AtomicUsize,
}

impl std::task::Wake for CountingWake_ {
    fn wake(self: std::sync::Arc<Self>) {
        self.count_.fetch_add(1, Ordering::SeqCst);
    }
}

fn try_write_all_(writer: &mut TestWriter<'_>, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let mut segm = writer
            .try_write(&demand)
            .pick_left()
            .expect("try_write should find a writable segment");
        let moved = segm.move_items_from(&data[offset..]);
        assert!(moved > 0, "a writable segment must make progress");
        offset += moved;
        drop(segm);
    }
}

struct FailingAlloc_ {
    fail_size_: usize,
}

unsafe impl Allocator for FailingAlloc_ {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == self.fail_size_ {
            Result::Err(AllocError)
        } else {
            Global.allocate(layout)
        }
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: 非页布局的分配由本分配器的 `Global.allocate` 提供，按相同
        // 布局归还。
        unsafe {
            Global.deallocate(ptr, layout);
        }
    }
}

struct AlwaysFailAlloc_;

unsafe impl Allocator for AlwaysFailAlloc_ {
    fn allocate(&self, _layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        Result::Err(AllocError)
    }

    unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {
        debug_assert!(false, "no allocation should have succeeded");
    }
}

/// 验证元数据分配器初始化失败会映射为配置错误。
/// - 手段：使用所有分配都失败的 `AlwaysFailAlloc_` 构造 PEBB。
/// - 判断：返回 `MetadataAllocatorInitFailed { page_size: 1024 }`。
///
/// Validate that metadata allocator initialization failure is reported as a
/// configuration error.
/// - Means: construct PEBB with an allocator whose every allocation fails.
/// - Criteria: construction returns MetadataAllocatorInitFailed with page_size
///   1024.
#[test]
fn metadata_allocator_init_failure_is_reported_() {
    let cfg = PebbConfig::new(PageSize::Z1KB, 2).expect("valid config");
    let result =
        Pebb::<u8, Blackhole, AlwaysFailAlloc_>::new_in(cfg, Blackhole::new(), AlwaysFailAlloc_);
    assert!(matches!(
        result,
        Err(super::PebbConfigError::MetadataAllocatorInitFailed { page_size: 1024 })
    ));
}

/// 验证配置错误：页大小非法、页数太少、零大小元素都被拒绝。
/// - 手段：构造低于 1KiB、非 2 的幂以及（64 位下）超过 4GiB 的 `PageSize`，
///   交给 `Pebb::new`；另构造非法页数配置，并用 `()` 作为元素类型。
/// - 判断：`PageSize::new` 本身接受该值，`Pebb::new` 返回 `InvalidPageSize`；
///   其它非法配置分别返回对应错误。
///
/// Validate configuration errors: invalid page size, too few pages, and a
/// zero-sized item type are rejected.
/// - Means: construct PageSizes below 1KiB, not a power of two, and (on 64-bit)
///   above 4GiB, then pass them to Pebb::new; separately build an invalid
///   PebbConfig and use () as the item type.
/// - Criteria: each call returns Err with the expected variant.
#[test]
fn config_errors_() {
    for bytes in [0usize, 1000, 1025] {
        let bad_cfg = PebbConfig::new(PageSize::new(bytes), 2)
            .expect("PebbConfig defers page-size validation");
        assert_eq!(
            Pebb::<u8>::new(bad_cfg, Blackhole::new()).err(),
            Some(super::PebbConfigError::InvalidPageSize { bytes })
        );
    }
    #[cfg(target_pointer_width = "64")]
    {
        let bytes = 1usize << 33;
        let bad_cfg = PebbConfig::new(PageSize::new(bytes), 2)
            .expect("PebbConfig defers page-size validation");
        assert_eq!(
            Pebb::<u8>::new(bad_cfg, Blackhole::new()).err(),
            Some(super::PebbConfigError::InvalidPageSize { bytes })
        );
    }
    let size = PageSize::Z1KB;
    assert!(matches!(
        PebbConfig::new(size, 1),
        Err(super::PebbConfigError::MaxPagesTooSmall { .. })
    ));
    let cfg = PebbConfig::new(size, 2).expect("valid config");
    assert!(matches!(
        Pebb::<()>::new(cfg, Blackhole::new()),
        Err(super::PebbConfigError::ZeroSizedItem)
    ));
}

/// 验证 `PageSize` 的预定义常量、左移/右移与两参数构造。
/// - 手段：比较若干常量值，执行 `<<`/`>>`、`shl`/`shr` 和赋值位移，并构造一个
///   低于 1KiB 的原始大小。
/// - 判断：常量值正确；位移结果与对应常量相等；`PageSize::new(1000)` 本身可构造
///   （合法性留给 Pebb 工厂判断）。
///
/// Verify PageSize constants, shift operations, and infallible construction.
/// - Means: compare several constants, use <<, >>, shl, shr, and assign-shifts,
///   and construct a raw size below 1KiB.
/// - Criteria: constant values match; shifted values equal the corresponding
///   constants; PageSize::new(1000) is accepted (the factory checks validity).
#[test]
fn page_size_consts_and_shifts_() {
    assert_eq!(PageSize::Z1KB.bytes(), 1024);
    assert_eq!(PageSize::Z1MB.bytes(), 1 << 20);
    assert_eq!(PageSize::Z1GB.bytes(), 1 << 30);
    #[cfg(target_pointer_width = "64")]
    assert_eq!(PageSize::Z4GB.bytes(), 1usize << 32);

    const SHIFTED: PageSize = PageSize::Z1KB.shl(2);
    assert_eq!(SHIFTED, PageSize::Z4KB);
    assert_eq!(PageSize::Z1KB << 2, PageSize::Z4KB);
    assert_eq!(PageSize::Z4KB >> 2, PageSize::Z1KB);
    assert_eq!(PageSize::Z256KB.shl(2), PageSize::Z1MB);
    assert_eq!(PageSize::Z1MB.shr(10), PageSize::Z1KB);

    let mut size = PageSize::Z1KB;
    size <<= 2;
    assert_eq!(size, PageSize::Z4KB);
    size >>= 2;
    assert_eq!(size, PageSize::Z1KB);

    assert_eq!(PageSize::new(1000).bytes(), 1000);
}

/// 测试目标：验证 `PageLayout::for_pebb` 给出的数据字节数与对齐和 PEBB 实际
/// 单页元素容量一致。
/// - 手段：构造一个 4KiB 页、`u32` 元素的 PEBB，比较 `items_per_page_` 与
///   `PageLayout::for_pebb::<u32>` 的 `bytes()`/`align()`。
/// - 判断：`bytes() == capacity * size_of::<u32>()`，且 `align()` 等于
///   `align_of::<u32>()`。
///
/// Validate that PageLayout::for_pebb reports the same data bytes and alignment
/// as the actual PEBB page capacity.
/// - Means: build a 4KiB-page PEBB of `u32` items and compare items_per_page_
///   with PageLayout::for_pebb::<u32>.
/// - Criteria: bytes() equals capacity times size_of::<u32>(), and align()
///   equals align_of::<u32>().
#[test]
fn page_layout_matches_pebb_capacity_() {
    let cfg = PebbConfig::new(PageSize::Z4KB, 4).expect("valid config");
    let pebb = Pebb::<u32>::new(cfg, Blackhole::new()).expect("valid PEBB");
    let layout = PageLayout::for_pebb::<u32>(PageSize::Z4KB).expect("valid layout");
    assert_eq!(
        layout.bytes(),
        pebb.items_per_page_() * core::mem::size_of::<u32>()
    );
    assert_eq!(layout.align(), core::mem::align_of::<u32>());
}

/// 验证所有 reader 关闭后生产者可以通过 `TrProducerState` 观察到。
/// - 手段：拆分 PEBB，克隆一个 reader 后依次 drop 原 reader 与克隆；每次查询
///   `PebbWriter::producer_state` 的第二个返回值。
/// - 判断：仍有 reader 时闭包标志为 false，全部 drop 后变为 true。
///
/// Verify that the producer can observe all readers closed through
/// TrProducerState.
/// - Means: split a PEBB, clone a reader, then drop the original and the clone
///   one by one, querying the second value of PebbWriter::producer_state.
/// - Criteria: the flag is false while a reader lives and becomes true after all
///   readers are dropped.
#[test]
fn producer_observes_all_readers_closed_() {
    let mut pebb = new_test_pebb_(4, None);
    let (writer, reader) = pebb.split().expect("split succeeds");
    assert!(
        !writer.producer_state().expect("state").1,
        "original reader is alive"
    );
    let clone = reader.try_clone().expect("clone succeeds");
    assert!(
        !writer.producer_state().expect("state").1,
        "cloned reader is alive"
    );
    drop(reader);
    assert!(
        !writer.producer_state().expect("state").1,
        "clone is still alive"
    );
    drop(clone);
    assert!(
        writer.producer_state().expect("state").1,
        "all readers are closed"
    );
}

/// 验证 `TrConsumerState` 的剩余量与生产端关闭标志随读写推进正确变化。
/// - 手段：写入一页多三字节，读取前 7 字节后关闭生产端，再分批读完剩余数据。
/// - 判断：关闭前剩余量等于写入总量，关闭后标志为 true，读完后为 `(0, true)`；
///   关闭后生产者可写容量为 0。
///
/// Verify how TrConsumerState's remaining count and producer-closed flag evolve.
/// - Means: write one page plus three bytes, read the first seven bytes, close
///   the producer, then drain the rest in chunks.
/// - Criteria: remaining equals the total before close; the closed flag becomes
///   true after close; the final state is (0, true); the producer reports zero
///   writable capacity after close.
#[test]
fn consumer_state_tracks_remaining_until_eof_() {
    let mut pebb = new_test_pebb_(8, Some(6));
    let cap = pebb.items_per_page_();
    let (mut writer, mut reader) = pebb.split().expect("split succeeds");
    let total = cap + 3;
    let data = vec![0u8; total];
    try_write_all_(&mut writer, &data);

    assert_eq!(reader.consumer_state(), Some((total, false)));
    let first = read_and_consume_(&mut reader, 7);
    assert_eq!(first, 7);
    assert_eq!(reader.consumer_state(), Some((total - first, false)));

    TrBuffTryFlush::close(&mut writer).expect("close succeeds");
    assert_eq!(
        writer.producer_state().map(|(free, _)| free),
        Some(0),
        "closed producer has no writable items"
    );
    assert_eq!(
        reader.consumer_state(),
        Some((total - first, true)),
        "producer closed while data remains"
    );

    let mut left = total - first;
    while left > 0 {
        let count = read_and_consume_(&mut reader, left);
        left -= count;
    }
    assert_eq!(reader.consumer_state(), Some((0, true)));
}

/// 验证页分配失败会返回 `OutOfMemory`，且预留的页帧名额会回滚。
/// - 手段：使用 4KiB 页大小和一个只让 4KiB 页布局申请失败、其余（元数据）布局
///   转发给 `Global` 的分配器，连续三次调用 `try_write`。
/// - 判断：三次均返回 `OutOfMemory`；若名额未回滚，`max_pages = 2` 时第三次会
///   变成无可用名额的 `Stuffed`。
///
/// Verify that allocation failure reports OutOfMemory and rolls back the frame
/// reservation.
/// - Means: call try_write three times with an always-failing allocator, each
///   needing a new page.
/// - Criteria: every call returns OutOfMemory; if the reservation leaked, with
///   max_pages = 2 the third call would instead become Stuffed.
#[test]
fn allocation_failure_reports_out_of_memory_() {
    let cfg = PebbConfig::new(PageSize::Z4KB, 2).expect("valid config");
    let mut pebb = Pebb::<u8, Blackhole, FailingAlloc_>::new_in(
        cfg,
        Blackhole::new(),
        FailingAlloc_ { fail_size_: 4096 },
    )
    .expect("valid config");
    let (mut writer, _reader) = pebb.split().expect("split succeeds");
    for _ in 0..3 {
        let some = writer.try_write(&Demand::no_more_than(1));
        assert!(matches!(
            some.pick_right(),
            Some(PebbProducerError::OutOfMemory)
        ));
    }
}

/// 验证写端事件不会推进写端的等待代际，而读端事件会推进读端代际。
/// - 手段：通过 `Arc` 共享句柄拆分 PEBB，记录读/写 epoch；写一个字节并提交；
///   再次读取两个 epoch。
/// - 判断：读 epoch 增加，写 epoch 不变；说明写提交只定向通知读端。
///
/// Verify that writer events advance only the reader epoch, not the writer
/// epoch.
/// - Means: split a PEBB behind Arc, record both epochs, write and commit one
///   byte, then read both epochs again.
/// - Criteria: the reader epoch increases while the writer epoch is unchanged,
///   showing write commits target only readers.
#[test]
fn write_commit_only_advances_reader_epoch_() {
    let cfg = PebbConfig::new(PageSize::Z1KB, 4).expect("valid config");
    let pebb = Arc::new(Pebb::<u8>::new(cfg, Blackhole::new()).expect("valid PEBB"));
    // SAFETY: PEBB 仅由这些 Arc 共享所有者持有，不存在 weak，且只构造一个 writer。
    let (mut writer, _reader) =
        unsafe { Pebb::split_unchecked(pebb.clone()).expect("split succeeds") };
    let read_before = pebb.read_epoch_();
    let write_before = pebb.write_epoch_();
    {
        let mut segment = writer
            .try_write(&Demand::no_more_than(1))
            .pick_left()
            .expect("write segment");
        let _ = segment.move_items_from(&[1u8][..]);
    }
    assert!(pebb.read_epoch_() > read_before);
    assert_eq!(pebb.write_epoch_(), write_before);
}

/// 验证尾页 waiter 的 `offset + Demand.min` 条件键会过滤过早的唤醒。
/// - 手段：先分配一个空尾页，再以 `at_least(2)` poll 读 future 使其挂起；
///   写入第 1 个字节后用计数 Waker 检查仍未被唤醒，写第 2 个字节后才应唤醒。
/// - 判断：第 1 次提交后唤醒计数为 0，第 2 次提交后大于 0，且 future 能读出
///   长度为 2 的段。
///
/// Verify that the tail waiter's offset + Demand.min condition key filters out
/// premature wakes.
/// - Means: allocate an empty tail page, park a read future with at_least(2),
///   then write the first byte and check with a counting Waker that it has not
///   been woken; the second byte should wake it.
/// - Criteria: the wake count stays 0 after the first commit, becomes positive
///   after the second, and the future yields a two-item segment.
#[test]
fn tail_waiter_with_higher_min_is_not_woken_early_() {
    let mut pebb = new_test_pebb_(4, Some(2));
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    {
        let _empty = writer
            .try_write(&Demand::no_more_than(1))
            .pick_left()
            .expect("allocate an empty tail page");
    }

    let demand = Demand::at_least(2);
    let mut read_fut = pin!(reader.read_async(&demand).into_future());
    let counter = std::sync::Arc::new(CountingWake_ {
        count_: AtomicUsize::new(0),
    });
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(read_fut.as_mut().poll(&mut cx), Poll::Pending));

    {
        let mut segment = writer
            .try_write(&Demand::no_more_than(1))
            .pick_left()
            .expect("tail has one free slot");
        let _ = segment.move_items_from(&[1u8][..]);
    }
    assert_eq!(
        counter.count_.load(Ordering::SeqCst),
        0,
        "one byte is not enough for at_least(2)"
    );

    {
        let mut segment = writer
            .try_write(&Demand::no_more_than(1))
            .pick_left()
            .expect("tail has one free slot");
        let _ = segment.move_items_from(&[2u8][..]);
    }
    assert!(
        counter.count_.load(Ordering::SeqCst) > 0,
        "two bytes satisfy at_least(2)"
    );

    let some = match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready(some) => some,
        Poll::Pending => panic!("reader should have been woken"),
    };
    let segment = some.pick_left().expect("reader should obtain a segment");
    assert_eq!(segment.least_count(), 2);
    drop(segment);
}

/// 验证等待队列按条件键过滤唤醒，并能跨过固定批次上限唤醒多个节点。
/// - 手段：构造 100 个带不同 key 的 park future，全部 poll 到挂起；先用
///   `key < 70` 过滤唤醒，再用 `wake_all_` 唤醒剩余节点。
/// - 判断：两次唤醒计数分别为 70 和 100；说明批次提取不会遗漏节点。
///
/// Verify condition-key filtering and waking more nodes than one batch.
/// - Means: create 100 parked futures with distinct keys, wake keys < 70, then
///   wake the rest with wake_all_.
/// - Criteria: wake counters are 70 and 100 respectively, so batching loses no
///   node.
#[test]
#[allow(clippy::type_complexity)]
fn wait_queue_filters_by_key_across_batches_() {
    let epoch = AtomicU64::new(0);
    let queue = super::park_::WaitQueue::new();
    let counter = std::sync::Arc::new(CountingWake_ {
        count_: AtomicUsize::new(0),
    });
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut futures: Vec<core::pin::Pin<Box<dyn Future<Output = bool> + '_>>> =
        Vec::with_capacity(100);
    for key in 0u64..100 {
        let future = ParkAsync::new_(&epoch, &queue, 0, key).into_future();
        futures.push(Box::pin(future));
    }
    for future in &mut futures {
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
    }

    queue.wake_where_(|key| key < 70);
    assert_eq!(counter.count_.load(Ordering::SeqCst), 70);
    queue.wake_all_();
    assert_eq!(counter.count_.load(Ordering::SeqCst), 100);
    drop(futures);
}

/// 验证已登记 wait future 再次 poll 时会同步新 waker，并能识别已被摘链的节点。
/// - 手段：用一个 `WaitQueue` 与 `ParkAsync` 构造等待 future，准备两个独立计数
///   Waker A、B；先用 A poll 到 Pending，再用 B 再次 poll；调用 `wake_all_` 后
///   再用 A poll 一次。
/// - 判断：`wake_all_` 只唤醒 B（B 计数增加且 A 仍为 0）；节点被摘下后再次
///   poll 返回 `Ready(false)`，不会把已摘链节点继续当作挂起。
///
/// Verify that a registered wait future refreshes its waker on a new poll and
/// detects a node that has already been unlinked.
/// - Means: build a parked future with a WaitQueue and ParkAsync, prepare two
///   independent counting wakers A and B; poll once with A to reach Pending,
///   poll again with B, call wake_all_, then poll once more with A.
/// - Criteria: wake_all_ wakes only B (B's count rises while A's remains 0),
///   and polling after the node is removed returns Ready(false) instead of
///   treating the unlinked node as still parked.
#[test]
fn wait_queue_refreshes_registered_waker_and_detects_unlinked_() {
    let epoch = AtomicU64::new(0);
    let queue = super::park_::WaitQueue::new();
    let counter_a = std::sync::Arc::new(CountingWake_ {
        count_: AtomicUsize::new(0),
    });
    let counter_b = std::sync::Arc::new(CountingWake_ {
        count_: AtomicUsize::new(0),
    });
    let waker_a = Waker::from(counter_a.clone());
    let waker_b = Waker::from(counter_b.clone());
    let mut cx_a = Context::from_waker(&waker_a);
    let mut cx_b = Context::from_waker(&waker_b);
    let mut future = pin!(ParkAsync::new_(&epoch, &queue, 0, 0).into_future());

    assert!(matches!(future.as_mut().poll(&mut cx_a), Poll::Pending));
    assert!(matches!(future.as_mut().poll(&mut cx_b), Poll::Pending));
    assert_eq!(counter_a.count_.load(Ordering::SeqCst), 0);
    assert_eq!(counter_b.count_.load(Ordering::SeqCst), 0);

    queue.wake_all_();
    assert_eq!(
        counter_a.count_.load(Ordering::SeqCst),
        0,
        "the stale waker must not be used after the refresh"
    );
    assert_eq!(
        counter_b.count_.load(Ordering::SeqCst),
        1,
        "the refreshed waker must be used"
    );

    assert!(matches!(
        future.as_mut().poll(&mut cx_a),
        Poll::Ready(false)
    ));
}

/// 验证 `T: Clone` 但不是 `PebbItem` 的元素也能通过 PEBB 的写入与读段 API。
/// - 手段：用 `Blackhole` 构造 `Pebb<String>`，写入 100 个不同长度的字符串，
///   再读取同样数量。
/// - 判断：读回的字符串与写入数据完全一致，且读取段通过克隆而不是 move 底层
///   页帧元素。
///
/// Validate that an element type that is `Clone` but not `PebbItem` works through
/// the PEBB write and read-segment APIs.
/// - Means: construct `Pebb<String>` with `Blackhole`, write 100 strings of
///   varying lengths, and read the same number back.
/// - Criteria: the read-back strings equal the written data, and read segments
///   clone rather than move elements out of shared page frames.
async fn clone_only_items_roundtrip_() {
    let cfg = PebbConfig::new(PageSize::Z1KB, 8).expect("valid config");
    let mut pebb = Pebb::<String>::new(cfg, Blackhole::new()).expect("valid PEBB");
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let data: Vec<String> = (0..100usize)
        .map(|index| format!("item-{index}-{}", "x".repeat(index % 17)))
        .collect();
    write_labels_(&mut writer, &data).await;
    let got = read_labels_(&mut reader, data.len()).await;
    assert_eq!(got, data);
}

dual_runtime_test_!(clone_only_items_roundtrip_);

/// 验证页头状态字在 reader 计数满或页处于 `EVICTING` 时拒绝登记。
/// - 手段：在栈上构造页头，把 gate 分别设为“已满”和 `EVICTING`，直接调用
///   `PageHandle::try_attach_reader_`。
/// - 判断：两种情况分别返回 `Full` 与 `NotHot`。
///
/// Validate that the page-header gate rejects reader registration when the
/// reader count is full or the page is EVICTING.
/// - Means: build a page header on the stack, set its gate to saturated and
///   EVICTING respectively, and call PageHandle::try_attach_reader_ directly.
/// - Criteria: the two cases return Full and NotHot respectively.
#[test]
fn page_gate_rejects_full_and_evicting_() {
    let header = PageHeader {
        gate_: AtomicU32::new(STATE_SEALED | READER_MASK),
        written_: AtomicU32::new(0),
        page_: AtomicU64::new(0),
        all_next_: AtomicPtr::new(core::ptr::null_mut()),
        readers_head_: AtomicPtr::new(core::ptr::null_mut()),
    };
    let dummy = 0u8;
    let handle = PageHandle::<u8> {
        page_: 0,
        header_: NonNull::from(&header),
        data_: NonNull::from(&dummy),
    };
    assert!(matches!(
        handle.try_attach_reader_(),
        Err(AttachError::Full)
    ));
    header.gate_.store(STATE_EVICTING, Ordering::Release);
    assert!(matches!(
        handle.try_attach_reader_(),
        Err(AttachError::NotHot)
    ));
}
