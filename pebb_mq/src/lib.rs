#![feature(impl_trait_in_assoc_type)]
#![feature(unboxed_closures)]
#![no_std]
#![allow(async_fn_in_trait)]

//! Paged Evicting Broadcast Buffer（PEBB）初版。
//!
//! - 单生产者、多消费者：读者通过 `try_clone` 从已有 reader 派生；
//! - 固定大小页、页头记录 reader 计数 / 写入计数与页状态；
//! - 达到水位时基于 reader 游标分布计算 next-use 距离，按
//!   Cursor-Aware Belady-with-bypass 选择淘汰 next-use 最远的满页，或把新页
//!   直接写穿到 hibernator（绕过）；没有 reader 或信息不足时回退到淘汰最旧
//!   完整页；淘汰完成后强制摘除空闲慢 reader 的页引用，慢 reader 继续从
//!   hibernator 读取；持有页内切片的活跃读段仍会 pin 住页帧直到该读段 Drop；
//! - hibernator 的写入保持页号升序：淘汰页前会把更旧但仍在 hot 的未持久化页
//!   按序预写并保留其 hot 可读性；
//! - 页帧通过页头内的指针组成侵入式链表，内部不使用 `Vec`；
//! - 页帧只向 `A: Allocator + Send` 申请整页内存；reader 槽位等控制结构由以
//!   `A` 为 backing 的 `BumpListAlloc` 分配；不要求 `A: Clone` / `A: Default`；
//! - 元素类型 `T` 只需实现 `Clone`；`Pebb<T>` 负责热页的 `T` 存储与冷页元素计数；
//! - hibernator 对 `T` 泛型，写端接收 `&[T]`、读端返回 `Page: AsRef<[T]>`，并通过
//!   关联的 encoder/decoder 在 `T` 与字节之间转换；默认的 [`MemoryEncoder`] /
//!   [`MemoryDecoder`] 要求 `T: PebbItem`（按位可存储、无 Drop/指针/无效位模式）；
//! - hibernator 写端/读端分离，并通过 [`PageLayout`] 显式传递上游页的数据
//!   字节数与对齐；
//! - 自带的 [`Blackhole`] 对所有 `T: Clone` 提供无操作实现。

#[cfg(test)]
extern crate std;

extern crate alloc;

mod config_;
mod error_;
mod hib_;
mod item_;
mod page_;
mod park_;
mod reader_;
mod reader_slot_;
mod segm_;
mod shared_alloc_;
mod state_;
mod writer_;

pub use config_::{PageSize, PebbConfig, PebbConfigError};
pub use error_::{PebbConsumerError, PebbProducerError};
pub use hib_::{
    Blackhole, MemoryDecoder, MemoryEncoder, PageLayout, TrHibernator, TrHibernatorDecoder,
    TrHibernatorEncoder, TrHibernatorRead, TrHibernatorWrite,
};
pub use item_::PebbItem;
pub use page_::PageNo;
#[doc(hidden)]
pub use reader_::PebbReadAsync;
pub use reader_::PebbReader;
pub use segm_::{PebbSegmMut, PebbSegmRef};
pub use state_::Pebb;
pub use writer_::PebbWriter;
#[doc(hidden)]
pub use writer_::{PebbCloseAsync, PebbFlushAsync, PebbWriteAsync};

#[cfg(test)]
mod tests_;

#[cfg(test)]
mod test_support_;
