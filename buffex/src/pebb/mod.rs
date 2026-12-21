//! Paged Evicting Broadcast Buffer（PEBB）初版。
//!
//! - 单生产者、多消费者：读者通过 `try_clone` 从已有 reader 派生；
//! - 固定大小页、页头记录 reader 计数 / 写入计数与页状态；
//! - 达到水位后按页序淘汰满页，慢 reader 缺页时转向 hibernator；
//! - 页帧通过页头内的指针组成侵入式链表，内部不使用 `Vec`；
//! - 只向 `A: Allocator` 申请整页内存，不要求 `A: Clone` / `A: Default`；
//! - 首版只提供同构 hibernator trait 与黑洞实现。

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
pub use hib_::{Blackhole, TrHibernator};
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
