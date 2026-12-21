//! PEBB 公共 API 的集成测试。

extern crate alloc;

use core::mem::MaybeUninit;

use alloc::{alloc::Global, vec::Vec};

use abs_buff::{
    Demand, TrBuffRead, TrBuffWrite,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
};

use buffex::pebb::{Blackhole, PageSize, Pebb, PebbConfig, PebbReader, PebbWriter};

type TestPebb = Pebb<u8, Blackhole, Global>;
type TestWriter<'a> = PebbWriter<&'a TestPebb, u8, Blackhole, Global>;
type TestReader<'a> = PebbReader<&'a TestPebb, u8, Blackhole, Global>;

async fn write_all_(writer: &mut TestWriter<'_>, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.write_async(&demand).await;
        let mut segm = some.pick_left().expect("writable segment");
        let moved = segm.move_items_from(&data[offset..]);
        assert!(moved > 0);
        offset += moved;
        drop(segm);
    }
}

async fn read_all_(reader: &mut TestReader<'_>, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let demand = Demand::no_more_than(len - out.len());
        let some = reader.read_async(&demand).await;
        let mut segm = some.pick_left().expect("readable segment");
        let take = segm.least_count();
        let mut staging = Vec::with_capacity(take);
        staging.resize_with(take, MaybeUninit::<u8>::uninit);
        let moved = segm.move_items_to(&mut staging[..]);
        assert_eq!(moved, take);
        drop(segm);
        out.extend(staging.into_iter().map(|m| {
            // SAFETY: `move_items_to` initialised the first `take` slots.
            unsafe { m.assume_init() }
        }));
    }
    out
}

/// 验证公共 API 下写端写入的数据能被两个独立 reader 完整读到。
/// - 手段：创建 PEBB，split 后用 `try_clone` 派生第二个 reader，异步写入
///   一段数据，再分别完整读取。
/// - 判断：两个 reader 读到的字节序列都与写入数据一致。
///
/// Validate that data written through the public API is read completely by two
/// independent readers.
/// - Means: create a PEBB, split it, clone the second reader, write an async
///   payload, then read it back from both readers.
/// - Criteria: both readers observe exactly the written byte sequence.
async fn public_roundtrip_() {
    let cfg = PebbConfig::new(
        PageSize::try_new(1024usize).expect("valid page size"),
        4usize,
    )
    .expect("valid config");
    let mut pebb = Pebb::<u8>::new(cfg, Blackhole::new()).expect("valid PEBB");
    let (mut writer, mut reader) = pebb.split().expect("first reader");
    let mut cloned = reader.try_clone().expect("second reader");

    let data: Vec<u8> = (0..64u8).collect();
    write_all_(&mut writer, &data).await;

    let got1 = read_all_(&mut reader, data.len()).await;
    let got2 = read_all_(&mut cloned, data.len()).await;
    assert_eq!(got1, data);
    assert_eq!(got2, data);
}

/// 在 compio 运行时下执行公共 API 往返测试。
/// - 手段：调用 `public_roundtrip_` 并在当前运行时驱动它。
/// - 判断：异步流程无错误完成。
///
/// Run the public API round-trip under the compio runtime.
/// - Means: drive `public_roundtrip_` in the current compio runtime.
/// - Criteria: the async flow completes without error.
#[compio::test]
async fn public_roundtrip_compio_() {
    public_roundtrip_().await;
}

/// 在 tokio 运行时下执行公共 API 往返测试。
/// - 手段：调用 `public_roundtrip_` 并在当前运行时驱动它。
/// - 判断：异步流程无错误完成。
///
/// Run the public API round-trip under the tokio runtime.
/// - Means: drive `public_roundtrip_` in the current tokio runtime.
/// - Criteria: the async flow completes without error.
#[tokio::test]
async fn public_roundtrip_tokio_() {
    public_roundtrip_().await;
}
