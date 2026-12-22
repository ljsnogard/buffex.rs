//! `buffex` PEBB 的 compio 异步文件系统 hibernator。
//!
//! 本 crate 实现 [`pebb_mq::TrHibernator`]，把 PEBB 淘汰出的满页暂存到
//! 外存，并在慢读者访问冷页时按上游 PEBB 的页号与页内偏移返回数据。
//!
//! # 第一版语义
//!
//! * 一个 [`Hibernator`] 只服务一个 PEBB；它启动一个专用 I/O 线程，拥有独立的
//!   compio runtime 和文件句柄。所有 compio API 调用都只发生在这个线程里，
//!   写块和读窗口串行提交给文件系统。
//! * 读写句柄和返回的 `Page` 可以在多线程间移动/共享：请求通过控制页里的
//!   互斥锁与侵入式队列交给 I/O 线程，完成后再用标准 `Waker` 唤醒调用方。
//! * 内存页数量由 [`HibernatorConfig`] 固定：1 页控制页、1 页写端暂存页、其余
//!   用于读端缓存。返回给读者的 [`HibernatorPage`] 仍引用缓存窗口，直到读者
//!   释放，所以它也算在有限内存页内。
//! * 内存分配只通过 `A: Allocator` 申请固定大小的整页：控制状态、页头、缓存
//!   链表和读写请求节点都放在页内或内嵌在 future 中，不产生小块分配；也不在
//!   数据路径使用 `Arc`、`Vec` 等小块容器。
//! * 冷页读取按 `Demand` 解释：`min` 是硬下界，达到单页无法连续提供的程度
//!   时以 [`pebb_mq::PebbConsumerError::Hibernator`] 拒绝；`max` 只是
//!   尽力交付上限。一次读取可以只返回上游页的一段前缀，读者通过推进偏移
//!   继续请求。
//! * 页面内容按原始字节保存，不解释 `T` 的所有权语义；`Hibernator::create`
//!   会拒绝零大小元素。
//! * 写入页按页号顺序提交；已提交页在 hibernator 存续期间保留在文件中。
//!   `set_retain_floor` 当前只记录提示，不用于删除外存数据。
//! * `Hibernator::create` 是同步构造：它在后台线程内用 compio 打开文件并阻塞
//!   到打开完成；不要求调用线程处于 compio runtime 内。线程、compio runtime
//!   和文件对象自身的 OS/运行时开销不属于页分配纪律的范围。

#![feature(impl_trait_in_assoc_type)]

mod config_;
mod error_;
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
