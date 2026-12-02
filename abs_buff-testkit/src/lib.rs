//! `abs_buff` 的共享测试支撑（testkit）。
//!
//! 这里集中放「实现/测试段类型时反复需要的东西」，避免每个消费方各抄一份：
//!
//! * [`TestErr`]：只作为 `TrInput` / `TrOutput` 的 `Err` 出现的错误类型；
//! * [`TestInput`] / [`TestOutput`]：把数据与读写位置放在 `Arc` 里，因此
//!   **设备被缓冲（或别的所有者）拿走之后，测试仍能观察进度**；
//! * [`test_move_items_to`] / [`test_move_items_from`]：针对
//!   `TrSegmRef` / `TrSegmMut` 的 `move_items_*` **trait 默认实现**的泛型
//!   断言函数；
//! * [`read_initialized`]：把 `MaybeUninit` 缓冲里已初始化的元素读出来。
//!
//! 本 crate 只用于测试，因此直接依赖 `std`（`Arc` / `Mutex` / `Vec`）。
//!
//! # 装配
//!
//! 本 crate 以 git 依赖引用 `abs_buff`。若要在**本地**同时改动 `abs_buff`
//! 与消费方，请在消费方的 manifest 里把该 git 依赖 patch 到本地路径：
//!
//! ```toml
//! [patch."https://gitee.com/lino_snsalias/abs_buff.git"]
//! abs_buff = { path = "../abs_buff" }
//! ```

use core::{error::Error, fmt, fmt::Debug, mem::MaybeUninit};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    vec::Vec,
};

use abs_buff::{
    ReadySegm,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
    error::{ReadErrTag, WriteErrTag, TrTaggedError},
    io::{TrInput, TrOutput},
    x_deps::anylr::SomeOf,
};

/// 断言 `segm` 的剩余内容（各物理段按顺序拼接）恰好等于 `expect`。
///
/// 内部设计：`iter_slices` 可能把逻辑上的一段拆成多个物理段（例如跨缓冲区
/// 末端的环绕段），这里按顺序拼接校验，确保视图语义与内容都正确。
fn assert_view_eq<T, S>(segm: &S, expect: &[T])
where
    S: TrSegmView<Item = T>,
    T: Copy + PartialEq + Debug,
{
    assert_eq!(segm.least_count(), expect.len(), "剩余数量必须等于期望数量");
    let mut off = 0usize;
    for piece in segm.iter_slices() {
        for (i, v) in piece.iter().enumerate() {
            assert_eq!(*v, expect[off + i], "第 {} 个元素", off + i);
        }
        off += piece.len();
    }
    assert_eq!(off, expect.len(), "各物理段拼接后必须恰好覆盖期望内容");
}

/// 泛型测试：`TrSegmRef::move_items_to` 的 trait 默认实现。
///
/// 把 `src` 的全部剩余元素搬进 `dst`，校验搬移数量、两侧消费量与源内容；
/// `dst` 的内容由调用方在底层存储上校验。
///
/// 这里把 `dst` 借出的整段（`first_segm_mut`）作为目标传入，因此调用返回后
/// `dst` 已经按子段 drop 时回收的消费量推进。
pub fn test_move_items_to<'seg, T, S, D>(
    src: &mut S,
    dst: &'seg mut D,
    expect: &[T],
) -> usize
where
    S: TrSegmRef<'seg, T>,
    D: TrSegmMut<'seg, T>,
    T: Copy + PartialEq + Debug + 'seg,
{
    // 先验证源段的剩余内容；
    assert_view_eq(src, expect);
    // `move_items_to` 会接管目标引用，因此在 move 之前完成目标侧断言。
    assert_eq!(
        dst.least_count(),
        expect.len(),
        "目标段容量必须恰好为 expect.len()"
    );
    // 显式调用 trait 默认实现（不经过具体类型可能存在的固有 move 方法）。
    let moved = src.move_items_to(dst);
    assert_eq!(moved, expect.len(), "搬移数量必须等于期望数量");
    assert_eq!(src.least_count(), 0, "源段必须被全部消费");
    moved
}

/// 泛型测试：`TrSegmMut::move_items_from` 的 trait 默认实现
/// （`test_move_items_to` 的镜像，从目标段一侧发起）。
///
/// 这里把 `src` 借出的整段（`first_segm_ref`）作为源传入，因此调用返回后
/// `src` 已经按子段 drop 时回收的消费量推进。
pub fn test_move_items_from<'seg, T, S, D>(
    src: &'seg mut S,
    dst: &mut D,
    expect: &[T],
) -> usize
where
    S: TrSegmRef<'seg, T>,
    D: TrSegmMut<'seg, T>,
    T: Copy + PartialEq + Debug + 'seg,
{
    assert_view_eq(src, expect);
    // `move_items_from` 会接管源引用，因此在 move 之前完成源侧断言。
    assert_eq!(
        dst.least_count(),
        expect.len(),
        "目标段容量必须恰好为 expect.len()"
    );
    let moved = dst.move_items_from(src);
    assert_eq!(moved, expect.len(), "搬移数量必须等于期望数量");
    assert_eq!(
        dst.least_count(),
        0,
        "目标段必须被全部填充（其容量需恰好为 expect.len()）"
    );
    moved
}

/// 读出 `MaybeUninit` 切片里**前 `n` 个已初始化**的元素。
///
/// 段搬移类测试几乎都要做这件事（把搬进 `[MaybeUninit<T>]` 的数据取出来校验），
/// 放在这里避免每个 crate 各写一份。
///
/// # Panics
///
/// `n > src.len()` 时 panic。
pub fn read_initialized<T: Copy>(src: &[MaybeUninit<T>], n: usize) -> Vec<T> {
    assert!(n <= src.len(), "n 不能超过切片长度");
    src[..n]
        .iter()
        .map(|m| unsafe { m.assume_init_read() })
        .collect()
}

/// 测试用错误类型：只作为 `TrInput` / `TrOutput` 的 `Err` 存在。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum TestErr {
    /// 一般性失败。
    Boom,
    /// 目标已满（由 `pipelining` 的测试构造）。
    Stuffed,
}

impl fmt::Display for TestErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TestErr::Boom => write!(f, "boom"),
            TestErr::Stuffed => write!(f, "blocked"),
        }
    }
}

impl Error for TestErr {}

impl TrTaggedError<ReadErrTag> for TestErr {
    fn err_tag(&self) -> ReadErrTag {
        ReadErrTag::Unknown
    }
}

impl TrTaggedError<WriteErrTag> for TestErr {
    fn err_tag(&self) -> WriteErrTag {
        WriteErrTag::Unknown
    }
}

/// 测试输入设备：数据与读取位置放在 `Arc` 里，**设备被缓冲拥有期间**测试仍能
/// 通过自己持有的 `Arc` 观察进度。
pub struct TestInput {
    /// 待读数据。
    pub data: Arc<Mutex<Vec<u8>>>,
    /// 已读位置。
    pub pos: Arc<AtomicUsize>,
}

impl TestInput {
    /// 用给定数据创建输入设备。
    pub fn new(data: Vec<u8>) -> Self {
        TestInput {
            data: Arc::new(Mutex::new(data)),
            pos: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl abs_buff::buffer::TrConsumerState for TestInput {}

impl TrInput<u8> for TestInput {
    type ReadAsync<'f> = ReadySegm<usize, TestErr> where Self: 'f;
    type Err = TestErr;

    fn read_async<'f>(
        &'f mut self,
        target: &'f mut [MaybeUninit<u8>],
    ) -> Self::ReadAsync<'f> {
        let data = self.data.lock().unwrap_or_else(|e| e.into_inner());
        let pos = self.pos.load(Ordering::Relaxed);
        let n = core::cmp::min(target.len(), data.len() - pos);
        for (i, slot) in target[..n].iter_mut().enumerate() {
            *slot = MaybeUninit::new(data[pos + i]);
        }
        self.pos.store(pos + n, Ordering::Relaxed);
        ReadySegm::new(SomeOf::new_left(n))
    }
}

/// 测试输出设备：收下的数据放在 `Arc` 里，测试可随时观察。
pub struct TestOutput {
    /// 已写出的数据。
    pub data: Arc<Mutex<Vec<u8>>>,
}

impl TestOutput {
    /// 创建空的输出设备。
    pub fn new() -> Self {
        TestOutput {
            data: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// 取当前已写出数据的快照。
    pub fn snapshot(&self) -> Vec<u8> {
        self.data.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl Default for TestOutput {
    fn default() -> Self {
        Self::new()
    }
}

impl abs_buff::buffer::TrProducerState for TestOutput {}

impl TrOutput<u8> for TestOutput {
    type WriteAsync<'f> = ReadySegm<usize, TestErr> where Self: 'f;

    type Err = TestErr;

    fn write_async<'f>(
        &'f mut self,
        source: &'f [MaybeUninit<u8>],
    ) -> Self::WriteAsync<'f> {
        let n = source.len();
        let mut data = self.data.lock().unwrap_or_else(|e| e.into_inner());
        for m in source {
            // SAFETY: 测试数据为 u8，无 drop 需求。
            data.push(unsafe { m.assume_init_read() });
        }
        ReadySegm::new(SomeOf::new_left(n))
    }
}

#[cfg(test)]
mod tests_ {
    use core::{mem::MaybeUninit, pin::Pin};

    use abs_buff::buffer::{SegmMut, SegmReclaim, SegmRef};

    use super::{read_initialized, test_move_items_from, test_move_items_to};

    /// 验证 testkit 的两个 `move_items_*` 断言函数能在真实段类型上工作。
    /// Verify that the testkit's two `move_items_*` assertion helpers work on
    /// real segment types.
    ///
    /// - 测试目标 / Goal：`test_move_items_to` 与 `test_move_items_from` 在
    ///   `SegmRef` / `SegmMut` 上完成全量搬运并通过内部断言。 / The two
    ///   helpers perform a full move on `SegmRef` / `SegmMut` and pass their
    ///   internal assertions.
    /// - 测试手段 / Method：用 3 字节数据分别构造源段与目标段，先调用
    ///   `test_move_items_to`，再调用 `test_move_items_from`。 / Build 3-byte
    ///   source/target segments and call `test_move_items_to` followed by
    ///   `test_move_items_from`.
    /// - 判定标准 / Criteria：两次都返回 3，目标缓冲分别变成 `[1, 2, 3]` 与
    ///   `[4, 5, 6]`。 / Both calls return 3 and the target buffers become
    ///   `[1, 2, 3]` and `[4, 5, 6]` respectively.
    #[test]
    fn testkit_move_items_helpers_on_segments() {
        // test_move_items_to
        let data = [1u8, 2, 3];
        let mut src_off = 0usize;
        let mut src = SegmRef::new(&data, SegmReclaim::new(Pin::new(&mut src_off)));
        let mut dst_buf = [MaybeUninit::<u8>::uninit(); 3];
        let mut dst_off = 0usize;
        let mut dst = SegmMut::new(
            &mut dst_buf,
            SegmReclaim::new(Pin::new(&mut dst_off)),
        );
        assert_eq!(test_move_items_to(&mut src, &mut dst, &[1, 2, 3]), 3);
        drop(dst);
        assert_eq!(read_initialized(&dst_buf, 3), vec![1, 2, 3]);

        // test_move_items_from
        let data_from = [4u8, 5, 6];
        let mut src_from_off = 0usize;
        let mut src_from = SegmRef::new(
            &data_from,
            SegmReclaim::new(Pin::new(&mut src_from_off)),
        );
        let mut dst_from_buf = [MaybeUninit::<u8>::uninit(); 3];
        let mut dst_from_off = 0usize;
        let mut dst_from = SegmMut::new(
            &mut dst_from_buf,
            SegmReclaim::new(Pin::new(&mut dst_from_off)),
        );
        assert_eq!(
            test_move_items_from(&mut src_from, &mut dst_from, &[4, 5, 6]),
            3
        );
        drop(dst_from);
        assert_eq!(read_initialized(&dst_from_buf, 3), vec![4, 5, 6]);
    }
}
