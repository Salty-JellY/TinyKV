# Project 4：事务

在前面的项目中，你构建了一个键值数据库，通过 Raft 实现了多节点一致性。要真正具有可扩展性，数据库必须能够处理多个客户端。多客户端带来了一个问题：如果两个客户端"同时"写入同一个 key 会发生什么？如果一个客户端写入后立即读取该 key，它应该期望读取的值与写入的值相同吗？在 Project 4 中，你将通过在数据库中构建事务系统来解决这些问题。

事务系统将是客户端（TinySQL）和服务器（TinyKV）之间的协作协议。双方都必须正确实现才能保证事务属性。我们将有一套完整的事务请求 API，独立于你在 Project 1 中实现的 Raw 请求（事实上，如果客户端同时使用 Raw 和事务 API，我们无法保证事务属性）。

事务承诺提供[*快照隔离*（SI）](https://en.wikipedia.org/wiki/Snapshot_isolation)。这意味着在一个事务内，客户端将从数据库读取数据，就像数据库在事务开始时被冻结了一样（事务看到的是数据库的*一致性*视图）。事务的所有写入要么全部成功写入数据库，要么全部不写入（如果与另一个事务冲突）。

为了提供 SI，你需要改变数据在后端存储中的存储方式。不是为每个 key 存储一个值，而是为每个 key 和某个时间点（由时间戳表示）存储一个值。这被称为多版本并发控制（MVCC），因为每个 key 存储了多个不同版本的值。

你将在 Part A 中实现 MVCC。在 Part B 和 C 中，你将实现事务 API。

## TinyKV 中的事务

TinyKV 的事务设计遵循 [Percolator](https://storage.googleapis.com/pub-tools-public-publication-data/pdf/36726.pdf)；它是一个两阶段提交协议（2PC）。

事务是一系列读取和写入的列表。事务有一个开始时间戳（start timestamp），当事务提交时，它有一个提交时间戳（commit timestamp），后者必须大于开始时间戳。整个事务从 key 在开始时间戳有效的版本中读取。提交后，所有写入看起来是在提交时间戳写入的。任何要写入的 key 在开始和提交时间戳之间不能被其他事务写入，否则整个事务将被取消（这称为写冲突）。

协议从客户端从 TinyScheduler 获取开始时间戳开始。然后它在本地构建事务，从数据库读取（使用包含开始时间戳的 `KvGet` 或 `KvScan` 请求，与 `RawGet` 或 `RawScan` 请求不同），但只在内存中本地记录写入。构建完事务后，客户端选择一个 key 作为*主键*（注意这与 SQL 主键无关）。客户端向 TinyKV 发送 `KvPrewrite` 消息。`KvPrewrite` 消息包含事务中的所有写入。TinyKV 服务器将尝试锁定事务所需的所有 key。如果锁定任何 key 失败，TinyKV 向客户端响应事务已失败。客户端可以稍后重试事务（使用不同的开始时间戳）。如果所有 key 都被锁定，预写成功。每个锁存储事务的主键和 TTL。

事实上，由于事务中的 key 可能位于多个 Region 中，因此存储在不同的 Raft group 中，客户端会发送多个 `KvPrewrite` 请求，每个 Region Leader 一个。每个预写只包含该 Region 的修改。如果所有预写成功，客户端将向包含主键的 Region 发送提交请求。提交请求将包含一个提交时间戳（客户端也从 TinyScheduler 获取），这是事务写入被提交并因此对其他事务可见的时间点。

如果任何预写失败，客户端通过向所有 Region 发送 `KvBatchRollback` 请求来回滚事务（解锁事务中的所有 key 并移除任何预写的值）。

在 TinyKV 中，TTL 检查不是自发执行的。要启动超时检查，客户端通过 `KvCheckTxnStatus` 请求将当前时间发送给 TinyKV。该请求通过主键和开始时间戳识别事务。锁可能已丢失或已提交；如果没有，TinyKV 将锁上的 TTL 与 `KvCheckTxnStatus` 请求中的时间戳进行比较。如果锁已超时，TinyKV 回滚该锁。无论如何，TinyKV 响应锁的状态，以便客户端可以通过发送 `KvResolveLock` 请求采取行动。客户端通常在因另一个事务的锁导致预写失败时检查事务状态。

如果主键提交成功，客户端将提交其他 Region 中的所有其他 key。这些请求应始终成功，因为通过对预写请求给予肯定响应，服务器承诺如果收到该事务的提交请求，它将成功。一旦客户端收到所有预写响应，事务失败的唯一方式是超时，在这种情况下，提交主键应该失败。一旦主键提交，其他 key 就不能再超时。

如果主键提交失败，客户端将通过发送 `KvBatchRollback` 请求来回滚事务。

## Part A

你在前面项目中实现的 Raw API 将用户 key 和 value 直接映射到后端的 key 和 value（Badger）。由于 Badger 不感知分布式事务层，你必须在 TinyKV 中处理事务，并将用户 key 和 value *编码*到后端存储中。这通过多版本并发控制（MVCC）实现。在本项目中，你将实现 TinyKV 中的 MVCC 层。

实现 MVCC 意味着用简单的键值 API 来表示事务 API。TinyKV 不是为每个 key 存储一个值，而是为每个 key 存储值的每个版本。例如，如果 key 的值为 `10`，然后被设为 `20`，TinyKV 将存储两个值（`10` 和 `20`）以及它们何时有效的时间戳。

TinyKV 使用三个列族（CF）：`default` 用于保存用户值，`lock` 用于存储锁，`write` 用于记录变更。`lock` CF 使用用户 key 访问；它存储序列化的 `Lock` 数据结构（定义在 [lock.go](/kv/transaction/mvcc/lock.go) 中）。`default` CF 使用用户 key 和写入该值的事务的*开始*时间戳访问；它只存储用户值。`write` CF 使用用户 key 和写入该值的事务的*提交*时间戳访问；它存储 `Write` 数据结构（定义在 [write.go](/kv/transaction/mvcc/write.go) 中）。

用户 key 和时间戳组合成*编码 key*。编码 key 的方式确保了编码 key 的升序排列首先按用户 key（升序），然后按时间戳（降序）。这确保了遍历编码 key 时最先得到最新版本。编码和解码 key 的辅助函数定义在 [transaction.go](/kv/transaction/mvcc/transaction.go) 中。

本练习需要实现一个名为 `MvccTxn` 的结构体。在 Part B 和 C 中，你将使用 `MvccTxn` API 实现事务 API。`MvccTxn` 基于用户 key 以及锁、写入和值的逻辑表示提供读写操作。修改收集在 `MvccTxn` 中，一旦一个命令的所有修改收集完成，它们将一次性写入底层数据库。这确保命令原子地成功或失败。注意 MVCC 事务与 TinySQL 事务不同。MVCC 事务包含单个命令的修改，而不是一系列命令。

`MvccTxn` 定义在 [transaction.go](/kv/transaction/mvcc/transaction.go) 中。有桩实现和一些编码解码的辅助函数。测试在 [transaction_test.go](/kv/transaction/mvcc/transaction_test.go) 中。在本练习中，你应实现每个 `MvccTxn` 方法，使所有测试通过。每个方法都有其预期行为的文档。

> 提示：
>
> - `MvccTxn` 应知道它表示的请求的开始时间戳
> - 最具挑战性的方法可能是 `GetValue` 和检索写入的方法。你需要使用 `StorageReader` 来遍历 CF。记住编码 key 的顺序，并记住判断值何时有效取决于提交时间戳而非开始时间戳

## Part B

在这部分，你将使用 Part A 中的 `MvccTxn` 来实现 `KvGet`、`KvPrewrite` 和 `KvCommit` 请求的处理。如上所述，`KvGet` 在提供的时间戳处从数据库读取值。如果要读取的 key 在 `KvGet` 请求时被另一个事务锁定，TinyKV 应返回错误。否则，TinyKV 必须搜索该 key 的版本以找到最近的有效值。

`KvPrewrite` 和 `KvCommit` 分两个阶段将值写入数据库。两个请求都操作多个 key，但实现可以独立处理每个 key。

`KvPrewrite` 是值实际写入数据库的地方。key 被锁定并存储值。我们必须检查另一个事务是否已锁定或写入相同的 key。

`KvCommit` 不改变数据库中的值，但记录该值已提交。如果 key 未被锁定或被另一个事务锁定，`KvCommit` 将失败。

你需要实现 [server.go](/kv/server/server.go) 中定义的 `KvGet`、`KvPrewrite` 和 `KvCommit` 方法。每个方法接受一个请求对象并返回一个响应对象，你可以通过查看 [kvrpcpb.proto](/proto/kvrpcpb.proto) 中的协议定义来了解这些对象的内容（你不需要更改协议定义）。

TinyKV 可以并发处理多个请求，因此存在本地竞态条件的可能性。例如，TinyKV 可能同时收到来自不同客户端的两个请求，其中一个提交 key，另一个回滚相同的 key。为避免竞态条件，你可以*锁住*数据库中的任何 key。此 latch 类似于每个 key 的互斥锁。一个 latch 覆盖所有 CF。[latches.go](/kv/transaction/latches/latches.go) 定义了提供此 API 的 `Latches` 对象。

> 提示：
>
> - 所有命令都将是事务的一部分。事务由开始时间戳标识
> - 任何请求都可能导致 region 错误，这些应按照与 Raw 请求相同的方式处理。大多数响应都有指示非致命错误的方式，用于诸如 key 被锁定等情况。通过向客户端报告这些错误，客户端可以在一段时间后重试事务

## Part C

在这部分，你将实现 `KvScan`、`KvCheckTxnStatus`、`KvBatchRollback` 和 `KvResolveLock`。从高层次看，这与 Part B 类似——使用 `MvccTxn` 在 [server.go](/kv/server/server.go) 中实现 gRPC 请求处理函数。

`KvScan` 是 `RawScan` 的事务等价物，它从数据库读取多个值。但像 `KvGet` 一样，它在单个时间点进行。由于 MVCC，`KvScan` 比 `RawScan` 复杂得多——由于多版本和 key 编码，你不能依赖底层存储来遍历值。

`KvCheckTxnStatus`、`KvBatchRollback` 和 `KvResolveLock` 由客户端在尝试写入事务时遇到某种冲突时使用。每个都涉及更改现有锁的状态。

`KvCheckTxnStatus` 检查超时，移除过期锁并返回锁的状态。

`KvBatchRollback` 检查 key 是否被当前事务锁定，如果是，则移除锁、删除任何值并留下回滚指示器作为写入。

`KvResolveLock` 检查一批锁定的 key，要么将它们全部回滚，要么全部提交。

> 提示：
>
> - 对于扫描，实现自己的 scanner（迭代器）抽象可能会有所帮助，它遍历逻辑值而非底层存储中的 Raw 值。`kv/transaction/mvcc/scanner.go` 是给你的框架
> - 扫描时，某些错误可以为单个 key 记录，不应导致整个扫描停止。对于其他命令，任何单个 key 导致错误应导致整个操作停止
> - 由于 `KvResolveLock` 要么提交要么回滚其 key，你应该能够与 `KvBatchRollback` 和 `KvCommit` 实现共享代码
> - 时间戳由物理和逻辑组件组成。物理部分大致是单调版本的墙上时钟时间。通常我们使用整个时间戳，例如在比较时间戳是否相等时。然而，当计算超时时，我们必须只使用时间戳的物理部分。为此，你可能会发现 [transaction.go](/kv/transaction/mvcc/transaction.go) 中的 `PhysicalTime` 函数很有用
