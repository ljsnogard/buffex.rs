#![feature(impl_trait_in_assoc_type)]
#![feature(unboxed_closures)]
#![no_std]

//! Paged Evicting Broadcast Buffer（PEBB）初版。
//!
//! - 单生产者、多消费者：读者通过 `try_clone` 从已有 reader 派生；
//! - 固定大小页、页头记录 reader 计数 / 写入计数与页状态；
//! - 达到水位后按页序淘汰满页，慢 reader 读取冷页时转向 hibernator；
//! - 页帧通过页头内的指针组成侵入式链表，内部不使用 `Vec`；
//! - 只向 `A: Allocator` 申请整页内存，不要求 `A: Clone` / `A: Default`；
//! - hibernator 写端/读端分离，并通过 `PageSpec` 显式传递上游页规格；
//! - 首版只提供黑洞 hibernator 实现。

#[cfg(test)]
extern crate std;

extern crate alloc;

mod config_;
mod error_;
mod hib_;
mod page_;
mod park_;
mod reader_;
mod segm_;
mod state_;
mod writer_;

pub use config_::{PageSize, PebbConfig, PebbConfigError};
pub use error_::{PebbConsumerError, PebbProducerError};
pub use hib_::{Blackhole, PageSpec, TrHibernator, TrHibernatorRead, TrHibernatorWrite};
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
