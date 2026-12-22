//! `buffex` PEBB 的 compio 异步文件系统 hibernator。
//!
//! 本 crate 实现 [`pebb_mq::TrHibernator`]，把 PEBB 淘汰出的满页暂存到
//! 外存，并在慢读者访问冷页时按上游 PEBB 的页号与页内偏移返回数据。
//!
//! # 第一版语义
//!
//! * 一个 [`Hibernator`] 只服务一个 PEBB；它启动一个专用 I/O 线程，拥有独立的
//!   compio runtime 和文件句柄。所有 compio 调用都只发生在这个线程里，文件读写
//!   统一经过 `buffex_compio_adapt` 的设备级适配器。
//! * 读写句柄和返回的 `Page` 可以在多线程间移动/共享：请求通过控制页里的
//!   互斥锁与侵入式队列交给 I/O 线程，完成后再用标准 `Waker` 唤醒调用方。
//! * 内存页数量由 [`HibernatorConfig`] 固定：1 页控制页、1 页写端暂存页、其余
//!   用于读端缓存。写端暂存页在写页编码与冷页解码时被互斥借用。返回给读者的
//!   [`HibernatorPage`] 仍引用读缓存窗口，直到读者释放，所以它也算在有限内存页内。
//! * 内存分配只通过 `A: Allocator` 申请固定大小的整页：控制状态、页头、缓存
//!   链表和读写请求节点都放在页内或内嵌在 future 中。`buffex_compio_adapt` 的
//!   复用中转缓冲和 I/O 运行时对象属于外部适配层开销，不由 `A` 分配。
//! * 元素类型 `T` 只需 `Clone + Sync`；[`Hibernator`] 的 encoder 在写端把
//!   `&[T]` 编成字节，decoder 在读端把字节恢复成 `T` 并直接写进读缓存页。
//!   默认的 `MemoryEncoder<T>` / `MemoryDecoder<T>` 要求 `T: PebbItem`。
//! * 冷页读取的偏移与 `Demand` 均以元素为单位：`min` 是硬下界，达到单页
//!   无法连续提供的程度时以 [`pebb_mq::PebbConsumerError::Hibernator`] 拒绝；
//!   `max` 只是尽力交付上限。
//! * 落盘格式由 64 字节文件头区分等长格式与变长格式：等长格式按固定页步长
//!   直接寻址；变长格式把数据区切成固定槽位，每个切片头记录页号、起始元素下标、
//!   元素数量与载荷长度，并按 `(page, first_item)` 单调追加。
//! * 写入页按页号顺序提交；已提交页在 hibernator 存续期间保留在文件中。
//!   `set_retain_floor` 当前只记录提示，不用于删除外存数据。
//! * 数据文件路径由调用方传入，父目录必须存在；文件以创建+截断模式打开。
//!   默认在最后一个 hibernator 句柄（及借出页）释放、I/O 线程退出时删除该文件；
//!   通过 [`HibernatorConfig::with_retain_file`] 设为 `true` 可保留文件。
//! * `Hibernator::create` 是同步构造：它在后台线程内用 compio 打开文件并阻塞
//!   到打开完成；不要求调用线程处于 compio runtime 内。线程、compio runtime
//!   和文件对象自身的 OS/运行时开销不属于页分配纪律的范围。

#![feature(impl_trait_in_assoc_type)]

mod codec_;
mod config_;
mod error_;
mod format_;
mod frame_;
mod hibernate_;
mod page_;
mod scheduler_;
mod state_;

pub use config_::{HibernatorConfig, HibernatorConfigError};
pub use error_::HibernatorError;
pub use hibernate_::{Hibernator, HibernatorReader, HibernatorWriter};
#[doc(hidden)]
pub use hibernate_::{
    HibernatorCloseAsync, HibernatorFlushAsync, HibernatorReadPageAsync, HibernatorWritePageAsync,
};
pub use page_::HibernatorPage;

#[cfg(test)]
mod tests_;
