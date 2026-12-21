//! PEBB 广播与“把同一字节流复制到多个 Ring”的访问效率对比。
//!
//! 场景：
//! - 同一份源字节流，模拟没有慢读者：每写完一个 chunk，所有消费者立即把该 chunk
//!   读走；
//! - Ring 路径：把每个 chunk 复制到 N 个独立的 Ring，再由 N 个 reader 各自读出；
//! - PEBB 路径：只把 chunk 写一次 PEBB，再由 N 个 reader 广播读同一份页数据。
//!
//! 两个路径的消费者都要把数据拷贝到 scratch 缓冲以推进游标；区别在于生产者写入
//! 次数是 N 次还是 1 次。
//!
//! 为避免把首次页分配/缺页成本混入访问效率，本基准在计时前就分配并触达 PEBB 页
//! 内存池和 Ring 缓冲区；PEBB 使用预分配整页的测试分配器，不驱动 hibernator 淘汰。
//! 这测的是没有慢读者时热路径的广播访问开销，而不是页淘汰成本。

use std::{
    alloc::{AllocError, Allocator, Layout},
    cmp,
    hint::black_box,
    mem::MaybeUninit,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use abs_buff::{
    Demand, TrBuffTryRead, TrBuffTryWrite,
    buffer::{TrSegmMut, TrSegmRef, TrSegmView},
};
use buffex::{
    pebb::{Blackhole, PageSize, Pebb, PebbConfig, PebbReader, PebbWriter},
    ring::{Ring, RingReader, RingWriter},
};

const STREAM_BYTES: usize = 2 * 1024 * 1024;
const CHUNK_BYTES: usize = 16 * 1024;
const RING_CAPACITY: usize = STREAM_BYTES;
const PEBB_PAGE_SIZE: usize = 64 * 1024;
const PEBB_MAX_PAGES: usize = 64;
const PEBB_HIGH_WATER: usize = 50;
const WARMUPS: usize = 1;
const REPS: usize = 3;
const READER_COUNTS: [usize; 5] = [1, 2, 4, 8, 16];

/// 预分配并预触达整页内存的基准分配器；页释放不回收到池中（benchmark 只在每次
/// 运行中分配一次，对象销毁时随本分配器一起释放）。
struct PoolAlloc_ {
    pool_: Vec<u64>,
    next_: AtomicUsize,
}

impl PoolAlloc_ {
    fn new(pages: usize) -> Self {
        let bytes = pages * PEBB_PAGE_SIZE;
        let words = bytes / core::mem::size_of::<u64>();
        PoolAlloc_ {
            pool_: vec![0u64; words],
            next_: AtomicUsize::new(0),
        }
    }
}

unsafe impl Allocator for PoolAlloc_ {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() != PEBB_PAGE_SIZE || layout.align() > core::mem::align_of::<u64>() {
            return Result::Err(AllocError);
        }
        let offset = self.next_.fetch_add(PEBB_PAGE_SIZE, Ordering::Relaxed);
        let total = self.pool_.len() * core::mem::size_of::<u64>();
        if offset + PEBB_PAGE_SIZE > total {
            return Result::Err(AllocError);
        }
        // SAFETY: offset 是 PEBB_PAGE_SIZE 的整数倍，u64 数组的基址满足 8 字节
        // 对齐，offset/8 落在预分配数组内；数组只读不变长。
        let ptr = unsafe {
            self.pool_
                .as_ptr()
                .add(offset / core::mem::size_of::<u64>()) as *mut u8
        };
        let ptr = NonNull::new(ptr).ok_or(AllocError)?;
        Result::Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }

    unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {
        // 内存池由 PoolAlloc_ 自身持有，随 Pebb 析构最终释放。
    }
}

type BenchRing = Ring<Vec<MaybeUninit<u8>>, u8>;
type BenchRingWriter = RingWriter<Arc<BenchRing>, Vec<MaybeUninit<u8>>, u8>;
type BenchRingReader = RingReader<Arc<BenchRing>, Vec<MaybeUninit<u8>>, u8>;

type BenchPebb = Pebb<u8, Blackhole, PoolAlloc_>;
type BenchPebbWriter = PebbWriter<Arc<BenchPebb>, u8, Blackhole, PoolAlloc_>;
type BenchPebbReader = PebbReader<Arc<BenchPebb>, u8, Blackhole, PoolAlloc_>;

fn make_ring_pair_() -> (BenchRingWriter, BenchRingReader) {
    // 预先初始化（也即预先触达）缓冲区内存，避免把缺页成本算进访问路径。
    let storage = vec![MaybeUninit::new(0u8); RING_CAPACITY];
    let ring =
        Arc::new(Ring::<Vec<MaybeUninit<u8>>, u8>::try_new(storage).expect("valid ring buffer"));
    // SAFETY: ring 仅由这个 Arc 及其拆出的共享句柄持有，不存在 weak，且只拆出
    // 一个 writer 和一个 reader。
    let (writer, reader) = unsafe { Ring::split_unchecked(ring) };
    (writer, reader)
}

fn make_pebb_pair_(reader_count: usize) -> (BenchPebbWriter, Vec<BenchPebbReader>) {
    let cfg = PebbConfig::new(
        PageSize::try_new(PEBB_PAGE_SIZE).expect("valid page size"),
        PEBB_MAX_PAGES,
    )
    .expect("valid PEBB config")
    .with_high_water(PEBB_HIGH_WATER)
    .expect("valid high water");
    let pebb = Arc::new(
        Pebb::<u8, Blackhole, PoolAlloc_>::new_in(
            cfg,
            Blackhole::new(),
            PoolAlloc_::new(PEBB_MAX_PAGES),
        )
        .expect("valid PEBB"),
    );
    // SAFETY: PEBB 仅由这个 Arc 及其拆出的共享句柄持有，不存在 weak，且只拆出
    // 一个 writer；其余 reader 都从初始 reader 克隆。
    let (writer, first_reader) = unsafe {
        Pebb::<u8, Blackhole, PoolAlloc_>::split_unchecked(pebb).expect("split succeeds")
    };
    let mut readers = Vec::with_capacity(reader_count);
    for _ in 1..reader_count {
        let clone = first_reader.try_clone().expect("clone reader");
        readers.push(clone);
    }
    readers.push(first_reader);
    (writer, readers)
}

fn write_ring_(writer: &mut BenchRingWriter, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.try_write(&demand);
        let mut segment = some.pick_left().expect("ring should have write space");
        let moved = segment.move_items_from(&data[offset..]);
        assert!(moved > 0, "write segment must make progress");
        offset += moved;
        drop(segment);
    }
}

fn write_pebb_(writer: &mut BenchPebbWriter, data: &[u8]) {
    let mut offset = 0usize;
    while offset < data.len() {
        let demand = Demand::no_more_than(data.len() - offset);
        let some = writer.try_write(&demand);
        let mut segment = some.pick_left().expect("PEBB should have write space");
        let moved = segment.move_items_from(&data[offset..]);
        assert!(moved > 0, "write segment must make progress");
        offset += moved;
        drop(segment);
    }
}

fn read_ring_(reader: &mut BenchRingReader, scratch: &mut [MaybeUninit<u8>], mut left: usize) {
    while left > 0 {
        let some = reader.try_read(&Demand::no_more_than(left));
        let mut segment = some.pick_left().expect("ring should have readable data");
        let take = cmp::min(segment.least_count(), left);
        assert!(take > 0, "read segment must not be empty");
        let moved = segment.move_items_to(&mut scratch[..take]);
        assert_eq!(moved, take, "segment should release all reported items");
        left -= take;
        drop(segment);
    }
}

fn read_pebb_(reader: &mut BenchPebbReader, scratch: &mut [MaybeUninit<u8>], mut left: usize) {
    while left > 0 {
        let some = reader.try_read(&Demand::no_more_than(left));
        let mut segment = some.pick_left().expect("PEBB should have readable data");
        let take = cmp::min(segment.least_count(), left);
        assert!(take > 0, "read segment must not be empty");
        let moved = segment.move_items_to(&mut scratch[..take]);
        assert_eq!(moved, take, "segment should release all reported items");
        left -= take;
        drop(segment);
    }
}

fn run_ring_once_(readers: usize, source: &[u8], scratch: &mut [MaybeUninit<u8>]) -> Duration {
    let mut writers = Vec::with_capacity(readers);
    let mut consumers = Vec::with_capacity(readers);
    for _ in 0..readers {
        let (writer, reader) = make_ring_pair_();
        writers.push(writer);
        consumers.push(reader);
    }

    let start = Instant::now();
    for chunk in source.chunks(CHUNK_BYTES) {
        for writer in &mut writers {
            write_ring_(writer, chunk);
        }
        for reader in &mut consumers {
            read_ring_(reader, &mut scratch[..chunk.len()], chunk.len());
        }
    }
    let elapsed = start.elapsed();
    black_box((&writers, &consumers, &scratch[..1]));
    elapsed
}

fn run_pebb_once_(readers: usize, source: &[u8], scratch: &mut [MaybeUninit<u8>]) -> Duration {
    let (mut writer, mut consumers) = make_pebb_pair_(readers);

    let start = Instant::now();
    for chunk in source.chunks(CHUNK_BYTES) {
        write_pebb_(&mut writer, chunk);
        for reader in &mut consumers {
            read_pebb_(reader, &mut scratch[..chunk.len()], chunk.len());
        }
    }
    let elapsed = start.elapsed();
    black_box((&writer, &consumers, &scratch[..1]));
    elapsed
}

fn median_(mut values: Vec<Duration>) -> Duration {
    values.sort();
    values[values.len() / 2]
}

fn main() {
    let mut source = Vec::with_capacity(STREAM_BYTES);
    for i in 0..STREAM_BYTES {
        source.push((i % 251) as u8);
    }
    let mut scratch = Vec::with_capacity(CHUNK_BYTES);
    scratch.resize_with(CHUNK_BYTES, MaybeUninit::uninit);
    black_box(&source);

    println!(
        "PEBB broadcast vs copy-to-N-rings: stream={} MiB, chunk={} KiB, \
         ring_capacity={} KiB, pebb_page={} KiB, pebb_max_pages={}, pebb_high_water={}, \
         reps={} (preallocated pages/rings; no hibernator eviction)",
        STREAM_BYTES / (1024 * 1024),
        CHUNK_BYTES / 1024,
        RING_CAPACITY / 1024,
        PEBB_PAGE_SIZE / 1024,
        PEBB_MAX_PAGES,
        PEBB_HIGH_WATER,
        REPS
    );

    for &readers in &READER_COUNTS {
        for _ in 0..WARMUPS {
            let _ = run_ring_once_(readers, &source, &mut scratch);
            let _ = run_pebb_once_(readers, &source, &mut scratch);
        }
        let mut ring_runs = Vec::with_capacity(REPS);
        let mut pebb_runs = Vec::with_capacity(REPS);
        for _ in 0..REPS {
            ring_runs.push(run_ring_once_(readers, &source, &mut scratch));
            pebb_runs.push(run_pebb_once_(readers, &source, &mut scratch));
        }
        let ring = median_(ring_runs);
        let pebb = median_(pebb_runs);
        let mib = STREAM_BYTES as f64 / (1024.0 * 1024.0);
        let ring_mibs = mib / ring.as_secs_f64();
        let pebb_mibs = mib / pebb.as_secs_f64();
        let speedup = ring.as_secs_f64() / pebb.as_secs_f64();
        println!(
            "readers={readers:>3}: ring={:>8.3} ms ({:>8.1} MiB/s)  \
             pebb={:>8.3} ms ({:>8.1} MiB/s)  speedup={:.2}x",
            ring.as_secs_f64() * 1e3,
            ring_mibs,
            pebb.as_secs_f64() * 1e3,
            pebb_mibs,
            speedup
        );
    }
}
