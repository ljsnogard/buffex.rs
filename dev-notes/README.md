# dev-notes

本目录记录 `buffex.rs` 的长期设计摘要、技术原理与 GitHub issue 索引。

## 问题跟踪与设计讨论（issue-first，2026-12-06 起）

本项目管理约定与工作区 `old-cantare/AGENTS.md` §0/§11 一致：

- **所有新问题、缺口、待决设计细节**：先在 [GitHub Issues](https://github.com/ljsnogard/buffex.rs/issues)
  开 issue，并在 issue 内讨论、定稿；issue 是问题与设计决策的唯一事实来源。
- **dev-notes 只做三件事**：① 本文件维护的 issue 索引；② 本地想法/草稿讨论；
  ③ issue 定稿后的稳定结论摘要（标注 `定稿于 #N`）。
- **不得在本目录内定稿设计决策**；与 issue 或最新代码冲突时，以两者为准。
- 交接提示词只列「必读 dev-note + 必须跟进/关闭的 issue」，不内联易过时的方案细节。


### issue 索引

（新增 issue 时在此登记；关闭的保留编号并标注状态）

- [#1](https://github.com/ljsnogard/buffex.rs/issues/1)
  `abs_buff: read_all_async 收口读满循环，并新增 write_all_async 收口写全循环`
  — **CLOSED / 已实现**。定稿于 #1：`fill_async` 改名 `read_all_async`（读满，未满即错），
  新增公共错误 `IncompleteError<E>`（`Unsatisfied { done, expected }` /
  `Io { done, err }`）与 `TrBuffWrite::write_all_async`；两者返回
  `Result<usize, IncompleteError<E>>`（不用 `SomeOf`）。不做 `flush_all_async`
  与同步版。范围：`abs_buff`、`buffex.rs`、`smux_v1`。
- [#2](https://github.com/ljsnogard/buffex.rs/issues/2)
  `abs_buff: 为 TrBuffRead<T> 提供 drain（排空）扩展方法`
  — **OPEN / 待讨论**。来源：mptp_rpc #9 / #10；`mptp_smux` 的
  `drain_to_end_async_` / `drain_to_eof_async_` 提议上提为 `TrBuffRead<T>` 扩展；
  错误类型、取消返回值与 `TrConsumerState` 缺失时的语义待定稿。
- [#3](https://github.com/ljsnogard/buffex.rs/issues/3)
  `pebb: 首版实现设计评审（hibernator 拆分 / allocator 移锁 / reader 关闭状态 / WaitQueue）`
  — **OPEN / 已实现，待评审**。`feat/pebb` 完成 hibernator 写端/读端拆分、页布局
  显式化（现为 `PageLayout`）、allocator 移出核心锁、`TrProducerState`/`TrConsumerState`
  与 reader 关闭状态；
  `feat/pebb-wait-queue` 完成读端按等待原因拆队列、读写独立 epoch、条件过滤与定向唤醒，
  并加入“PEBB 广播 vs 复制到多个 Ring”的访问效率基准；详细决议/结果见 issue 评论。
  等待节点在非正常线程终止下的安全方案与 `retain_pub_` 的发布锁优化仍待定。
- [#4](https://github.com/ljsnogard/buffex.rs/issues/4)
  `pebb_mq: 拆分独立 crate，并支持强制淘汰后切换慢读者到 hibernator`
  — **OPEN / 已实现，待评审**。`feat/pebb-mq` 将 PEBB 独立为 `pebb_mq` crate，移除
  `buffex::pebb`，引入核心托管 reader 槽位/页反向索引与以 `A` 为 backing 的
  `BumpListAlloc` 元数据分配器；淘汰完成时强制摘除空闲 reader 的页引用，活跃
  `PebbSegmRef` 仍 pin 页到 Drop。验证与公共 API 提醒见 issue 评论。
- [#5](https://github.com/ljsnogard/buffex.rs/issues/5)
  `pebb_mq: 高水位时淘汰旧页还是绕过新页（缓存准入与多读者调度）`
  — **OPEN / 已实现，待评审**。`feat/pebb-mq-bypass` 分支实现基于 reader 游标
  next-use 的准入/绕过与 hibernator 顺序持久化；`buffex_hibernator` 同分支重命名为
  `pebb_hib`（后见 #7 改名为 `pebb_hib_fs`）。设计、测试与 synthetic 对比结果见
  issue 评论。
- [#6](https://github.com/ljsnogard/buffex.rs/issues/6)
  `pebb_mq/pebb_hib: 让 TrHibernator 面向字节并显式表达页布局`
  — **OPEN / 已实现，待评审**。`refactor/pebb-hib-bytes` 移除 `TrHibernator` 的 `T`
  泛型，以 `PageLayout` + 字节 offset/`Demand` 表达上游页；`Pebb<T>` 统一处理
  元素与字节换算，并以 `PebbItem` 约束可存储元素类型。结果见 issue 评论。
- [#7](https://github.com/ljsnogard/buffex.rs/issues/7)
  `pebb_hib_fs: 重命名文件系统 hibernator 并增加退出保留文件选项`
  — **OPEN / 已实现，待评审**。`feat/pebb-hib-fs` 将 `pebb_hib` 重命名为
  `pebb_hib_fs`；`HibernatorConfig::with_retain_file(bool)` 控制退出时是否保留
  数据文件，默认在最后一个句柄释放、I/O 线程退出后删除文件。
- [#8](https://github.com/ljsnogard/buffex.rs/issues/8)
  `TrHibernator 回退 T 泛型并引入 encoder/decoder、变长落盘格式与 buffex_compio_adapt 接入`
  — **OPEN / 已实现，待评审**。恢复 `TrHibernator<T>`、`Pebb<T>: T: Clone`，增加
  关联 encoder/decoder（默认 `MemoryEncoder`/`MemoryDecoder`，要求 `PebbItem`），
  `pebb_hib_fs` 增加等长/变长文件格式与切片索引，并改用 `buffex_compio_adapt`
  设备级适配器；decoder 把 `T` 写入 hibernator 读缓存页。设计细节与结果见 issue。


## 文件命名与写作约定

- 文件名：`YYYY-MM-DD-<topic>.md`；同一天同一主题追加到已有文件。
- 每篇开头先写当前结论/状态，再按「背景 → 候选方案 → 决策 → 后果」记录因果链。
- 设计细节的定稿讨论记在 issue；本目录只保留摘要、本地草稿与指引。
- 及时清理过时内容；日志有版本记录，不必担心内容遗失。
