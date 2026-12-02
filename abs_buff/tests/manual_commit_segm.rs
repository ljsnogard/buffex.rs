//! `ManualCommitSegmRef` / `ManualCommitSegmMut` 的集成测试。
//!
//! 本文件只使用 `abs_buff` 的**公开 API**（`SegmRef`、`SegmMut`、
//! `SegmReclaim`、`into_manual_commit`、`commit` 等），从调用者视角验证：
//!
//! 1. `ManualCommitSegmRef` 暴露的 `&[T]` 可以直接交给外部接口，再按接口返回的
//!    实际处理量 `commit`；
//! 2. `ManualCommitSegmMut` 暴露的 `&mut [MaybeUninit<T>]` 可以就地写入，再按实际
//!    初始化量 `unsafe { commit_unchecked }`；
//! 3. 提交只推进段内进度，向 `TrReclaim` 的回收仍发生在段 drop 时；
//! 4. 与 `TrSegmView` 的语义差异：视图只观察不消费，而 `commit` 才消费。
//!
//! # 为什么用「外部接口」而不是直接拼装数据
//!
//! 本类型存在的意义就是让调用者把连续切片借给 `Read` / `Write` / 校验函数等
//! 外部接口，并让外部接口的返回值决定消费量。这里的用例刻意用「限长写入器」
//! 和「安全填充 `MaybeUninit` 的读取助手」模拟这种边界，而不是在测试里自己
//! 计算长度，从而让断言真正对应调用者的使用方式。

use core::{mem::MaybeUninit, pin::Pin};
use std::{
    io::{Cursor, Read, Write},
    vec::Vec,
};

use abs_buff::buffer::{SegmMut, SegmReclaim, SegmRef, TrSegmView};

// ---------------------------------------------------------------------------
// 测试辅助
// ---------------------------------------------------------------------------

/// 每次最多只写 `max_` 个字节的 [`Write`] 设备。
///
/// 用来模拟「外部接口只处理了一部分数据」：调用者必须用 `write` 的返回值
/// （而不是切片的全部长度）去 `commit`。
struct LimitedWriter_ {
    max_: usize,
    out_: Vec<u8>,
}

impl Write for LimitedWriter_ {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(self.max_);
        self.out_.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// 安全地把 `reader` 的内容读入一段 `MaybeUninit<u8>`。
///
/// `std::io::Read::read` 需要 `&mut [u8]`，而 `ManualCommitSegmMut` 暴露的是
/// `&mut [MaybeUninit<u8>]`；这里先用临时数组读出，再逐字节 `write` 到槽位，
/// 全程不需要 `unsafe`。返回值是实际读取并初始化的字节数，正是调用者要
/// `commit` 的数量。
fn read_into_uninit_<R>(reader: &mut R, dst: &mut [MaybeUninit<u8>]) -> std::io::Result<usize>
where
    R: Read,
{
    let mut tmp = [0u8; 8];
    let take = dst.len().min(tmp.len());
    let n = reader.read(&mut tmp[..take])?;
    for (slot, &byte) in dst.iter_mut().zip(&tmp[..n]) {
        slot.write(byte);
    }
    Ok(n)
}

// ---------------------------------------------------------------------------
// ManualCommitSegmRef
// ---------------------------------------------------------------------------

/// 测试 `ManualCommitSegmRef` 的 `&[T]` 可直接作为 `std::io::Write` 的输入，
/// 并按 `write` 返回的实际写入量逐次提交。
///
/// Tests that the `&[T]` exposed by `ManualCommitSegmRef` can feed a
/// `std::io::Write` device directly, committing the exact amount reported by
/// `write`.
///
/// - 手段：用每次最多写 3 字节的 [`LimitedWriter_`] 消费一个 10 字节的
///   `SegmRef`；每轮用 `write` 的返回值 `commit`，再把返回的段重新包装。
/// - 判断：写出的字节序列与源数据完全一致；所有提交完成后外部
///   `consumed == 10`（只有段 drop 后才回写）。
#[test]
fn manual_commit_ref_feeds_std_write() {
    const LEN: usize = 10;
    let data: Vec<u8> = (0..LEN as u8).collect();
    let mut consumed = 0usize;
    let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));
    let mut writer = LimitedWriter_ {
        max_: 3,
        out_: Vec::new(),
    };

    {
        let mut manual = segm.into_manual_commit();
        loop {
            let n = writer.write(&manual[..]).expect("write must succeed");
            if n == 0 {
                break;
            }
            manual = match manual.commit(n) {
                Ok(segm) => segm.into_manual_commit(),
                Err(_) => panic!("commit must accept the reported write count"),
            };
        }
    }

    assert_eq!(writer.out_, data);
    assert_eq!(consumed, LEN);
}

/// 测试 `ManualCommitSegmRef::commit` 在公开 API 层面对超界提交返回 `Err`，
/// 且失败后段内容保持原样。
///
/// Tests that `ManualCommitSegmRef::commit` returns `Err` for a length beyond
/// the remaining count through the public API, leaving the segment intact.
///
/// - 手段：3 个元素的 `SegmRef` 转成手动提交包装后 `commit(4)`。
/// - 判断：返回 `Err`，其包装仍暴露全部 3 个元素；drop 后 `consumed == 0`。
#[test]
fn manual_commit_ref_rejects_beyond_remaining() {
    let data = [1u8, 2, 3];
    let mut consumed = 0usize;
    let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));

    let manual = segm.into_manual_commit();
    let manual = match manual.commit(data.len() + 1) {
        Ok(_) => panic!("commit beyond the remaining count must be rejected"),
        Err(this) => this,
    };
    assert_eq!(&manual[..], &data[..]);

    drop(manual);
    assert_eq!(consumed, 0);
}

/// 测试 `TrSegmView` 只观察不消费，而 `ManualCommitSegmRef` 的 `commit` 才
/// 推进消费；两者看到的内容一致。
///
/// Tests that `TrSegmView` only observes while `ManualCommitSegmRef` consumes
/// on `commit`, while both see the same content.
///
/// - 手段：先通过 `TrSegmView::iter_slices` 收集内容，再转成手动提交包装并
///   `commit(2)`。
/// - 判断：视图收集到的内容与源数据相同，且调用后 `least_count()` 不变；
///   `commit(2)` 后视图从第 3 个元素开始；drop 后 `consumed == 2`。
#[test]
fn manual_commit_ref_and_view_agree_on_content_but_not_consumption() {
    let data = [1u8, 2, 3, 4, 5];
    let mut consumed = 0usize;
    let segm = SegmRef::new(&data[..], SegmReclaim::new(Pin::new(&mut consumed)));

    let mut seen = Vec::new();
    if let Some(slice) = TrSegmView::iter_slices(&segm) {
        seen.extend_from_slice(slice);
    }
    assert_eq!(seen, data);
    assert_eq!(
        TrSegmView::least_count(&segm),
        data.len(),
        "the view must not consume"
    );

    let manual = segm.into_manual_commit();
    assert_eq!(&manual[..], &data[..]);

    let segm = match manual.commit(2) {
        Ok(segm) => segm,
        Err(_) => panic!("2 <= 5"),
    };
    assert_eq!(TrSegmView::iter_slices(&segm), Some(&data[2..]));

    drop(segm);
    assert_eq!(consumed, 2);
}

// ---------------------------------------------------------------------------
// ManualCommitSegmMut
// ---------------------------------------------------------------------------

/// 测试 `ManualCommitSegmMut` 暴露的空闲区可以被真实 `Read` 设备填充，并按
/// 实际读取量提交。
///
/// Tests that the free area exposed by `ManualCommitSegmMut` can be filled
/// from a real `Read` device, committing the exact number of bytes read.
///
/// - 手段：用 `Cursor` 作为数据源，通过 [`read_into_uninit_`] 安全填充
///   `MaybeUninit` 槽位；每轮按实际读取量 `commit`，直到读空或槽位用完。
/// - 判断：累计提交量等于源数据长度；drop 后 `consumed` 等于同一长度；存储中
///   读出的字节与源数据完全一致。
#[test]
fn manual_commit_mut_fills_from_reader() {
    const LEN: usize = 20;
    let src: Vec<u8> = (0..LEN as u8).collect();
    let mut cursor = Cursor::new(src.clone());
    let mut storage = [MaybeUninit::<u8>::uninit(); LEN];
    let mut consumed = 0usize;
    let segm = SegmMut::new(&mut storage[..], SegmReclaim::new(Pin::new(&mut consumed)));

    let total = {
        let mut manual = segm.into_manual_commit();
        let mut total = 0usize;
        loop {
            let n = read_into_uninit_(&mut cursor, &mut manual[..]).expect("read must succeed");
            if n == 0 {
                break;
            }
            // SAFETY: `read_into_uninit_` 刚刚写入了前 `n` 个槽位，返回的
            // `n` 正好是这批已初始化的数量。
            let segm = match unsafe { manual.commit_unchecked(n) } {
                Ok(segm) => segm,
                Err(_) => panic!("commit must accept the reported read count"),
            };
            total += n;
            if segm.least_count() == 0 {
                break;
            }
            manual = segm.into_manual_commit();
        }
        total
    };

    assert_eq!(total, LEN);
    assert_eq!(consumed, LEN);

    let got: Vec<u8> = storage
        .iter()
        .map(|slot| {
            // SAFETY: 循环在读到 EOF 前已把每个槽位通过 `MaybeUninit::write`
            // 初始化并 `commit`，因此这里读取全部 `LEN` 个槽位是安全的。
            unsafe { (*slot).assume_init() }
        })
        .collect();
    assert_eq!(got, src);
}

/// 测试分块写入 `ManualCommitSegmMut` 时，下一次暴露的空闲区正好接在已提交
/// 数据之后。
///
/// Tests that chunked writes through `ManualCommitSegmMut` expose the next
/// free area exactly after the committed data.
///
/// - 手段：把 `b"hello"` 与 `b" world!"` 分两次写入同一个 12 槽位的段，每次
///   写入后在 `unsafe` 中按实际写入量 `commit_unchecked`。
/// - 判断：第二次包装的 `len()` 为 7；最终 `consumed == 12`；存储读回的内容
///   恰好是 `b"hello world!"`（顺序没有错位）。
#[test]
fn manual_commit_mut_chunked_write_uses_next_offsets() {
    const LEN: usize = 12;
    let first: &[u8] = b"hello";
    let second: &[u8] = b" world!";
    assert_eq!(first.len() + second.len(), LEN);

    let mut storage = [MaybeUninit::<u8>::uninit(); LEN];
    let mut consumed = 0usize;
    let segm = SegmMut::new(&mut storage[..], SegmReclaim::new(Pin::new(&mut consumed)));

    {
        let mut manual = segm.into_manual_commit();
        for (slot, &byte) in manual[..first.len()].iter_mut().zip(first) {
            slot.write(byte);
        }
        // SAFETY: 上面的循环刚把前 `first.len()` 个槽位全部初始化。
        let segm = match unsafe { manual.commit_unchecked(first.len()) } {
            Ok(segm) => segm,
            Err(_) => panic!("first chunk fits"),
        };

        let mut manual = segm.into_manual_commit();
        assert_eq!(manual.len(), LEN - first.len());
        for (slot, &byte) in manual[..second.len()].iter_mut().zip(second) {
            slot.write(byte);
        }
        // SAFETY: 上面的循环刚把本批 `second.len()` 个槽位全部初始化。
        match unsafe { manual.commit_unchecked(second.len()) } {
            Ok(_) => {}
            Err(_) => panic!("second chunk fits"),
        }
    }

    assert_eq!(consumed, LEN);

    let got: Vec<u8> = storage
        .iter()
        .map(|slot| {
            // SAFETY: 两批写入共覆盖全部 `LEN` 个槽位，且每批都在 `commit`
            // 之前完成初始化，因此这里读取全部槽位是安全的。
            unsafe { (*slot).assume_init() }
        })
        .collect();
    assert_eq!(got, b"hello world!".to_vec());
}
