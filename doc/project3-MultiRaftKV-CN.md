# Project3 MultiRaftKV

在 Project 2 中，你基于 Raft 构建了高可用的 KV 服务器，做得很好！但这还不够——这样的 KV 服务器由单个 Raft group 支持，无法无限扩展，且每个写请求都要等待提交后逐条写入 badger，这是保证一致性的关键要求，但也扼杀了并发性。

![multiraft](imgs/multiraft.png)

在本项目中，你将实现一个带均衡调度器的 multi-raft KV 服务器。它由多个 Raft group 组成，每个 Raft group 负责一个键范围（这里称为 Region），布局如上图所示。对单个 Region 的请求处理方式与之前相同，但多个 Region 可以并发处理请求，这提高了性能，但也带来了一些新挑战，比如将请求均衡分配到各个 Region 等。

本项目有 3 部分：

1. 为 Raft 算法实现成员变更和领导权变更
2. 在 raftstore 上实现 conf change 和 Region 分裂
3. 引入 Scheduler

## Part A

在这部分，你将为基本 Raft 算法实现成员变更和领导权变更，这些特性是后两部分所需要的。成员变更（即 conf change）用于向 Raft group 添加或移除 Peer，这会改变 Raft group 的多数派数量，因此要谨慎。领导权变更（即 leader transfer）用于将领导权转移给另一个 Peer，这对均衡非常有用。

### 代码

需要修改的代码都在 `raft/raft.go` 和 `raft/rawnode.go` 中，还需查看 `proto/proto/eraft.proto` 了解需要处理的新消息。conf change 和 leader transfer 都由上层应用触发，因此可以从 `raft/rawnode.go` 开始。

### 实现 leader transfer

要实现 leader transfer，引入两种新消息类型：`MsgTransferLeader` 和 `MsgTimeoutNow`。要转移领导权，首先需要在当前 Leader 上使用 `MsgTransferLeader` 消息调用 `raft.Raft.Step`。为确保转移成功，当前 Leader 应首先检查被转让方（即转移目标）的资格：被转让方的日志是否是最新的等。如果被转让方不合格，当前 Leader 可以选择中止转移或帮助被转让方。既然中止没有帮助，我们选择帮助被转让方。如果被转让方的日志不够新，当前 Leader 应向被转让方发送 `MsgAppend` 消息并停止接受新的提案，以免陷入循环。因此，如果被转让方合格（或在当前 Leader 的帮助下变得合格），Leader 应立即向被转让方发送 `MsgTimeoutNow` 消息。收到 `MsgTimeoutNow` 消息后，被转让方应立即启动新的选举，无论其选举超时如何，以更高的 term 和最新的日志，被转让方有很大机会推翻当前 Leader 并成为新 Leader。

### 实现 conf change

你在这里实现的 conf change 算法不是扩展版 Raft 论文中提到的可以一次添加和/或删除任意数量 Peer 的 joint consensus 算法。相反，它只能逐个添加或删除 Peer，这更简单也更易推理。此外，conf change 从调用 Leader 的 `raft.RawNode.ProposeConfChange` 开始，它将提议一个 `pb.Entry.EntryType` 设置为 `EntryConfChange`、`pb.Entry.Data` 设置为输入 `pb.ConfChange` 的条目。当类型为 `EntryConfChange` 的条目被提交后，必须通过 `RawNode.ApplyConfChange` 应用条目中的 `pb.ConfChange`，只有这样才能根据 `pb.ConfChange` 通过 `raft.Raft.addNode` 和 `raft.Raft.removeNode` 向此 Raft 节点添加或移除 Peer。

> 提示：
>
> - `MsgTransferLeader` 消息是不来自网络的本地消息
> - 将 `MsgTransferLeader` 消息的 `Message.from` 设为被转让方
> - 要立即启动新选举，可以用 `MsgHup` 消息调用 `Raft.Step`
> - 调用 `pb.ConfChange.Marshal` 获取 `pb.ConfChange` 的字节表示并将其放入 `pb.Entry.Data`

## Part B

由于 Raft 模块现在支持成员变更和领导权变更，在这部分你需要在 Part A 的基础上使 TinyKV 支持这些 admin 命令。正如 `proto/proto/raft_cmdpb.proto` 中所示，有四种类型的 admin 命令：

- CompactLog（已在 Project 2 Part C 中实现）
- TransferLeader
- ChangePeer
- Split

`TransferLeader` 和 `ChangePeer` 是基于 Raft 对领导权变更和成员变更的支持的命令。这些将用作均衡调度器的基本操作步骤。`Split` 将一个 Region 分裂为两个 Region，这是 multi-raft 的基础。你将逐步实现它们。

### 代码

所有更改都基于 Project 2 的实现，因此需要修改的代码都在 `kv/raftstore/peer_msg_handler.go` 和 `kv/raftstore/peer.go` 中。

### 提议 transfer leader

这一步非常简单。作为 raft 命令，`TransferLeader` 将作为 Raft 条目被提议。但 `TransferLeader` 实际上是一个无需复制到其他节点的操作，因此你只需调用 `RawNode` 的 `TransferLeader()` 方法，而不是 `Propose()`。

### 在 raftstore 中实现 conf change

conf change 有两种不同的类型：`AddNode` 和 `RemoveNode`。顾名思义，它向 Region 添加一个 Peer 或从 Region 移除一个 Peer。要实现 conf change，应首先了解 `RegionEpoch` 这个术语。`RegionEpoch` 是 `metapb.Region` 元信息的一部分。当 Region 添加或移除 Peer 或分裂时，Region 的 epoch 发生了变化。RegionEpoch 的 `conf_ver` 在 ConfChange 期间递增，而 `version` 在 split 期间递增。它将用于在网络隔离导致一个 Region 有两个 Leader 的情况下保证最新的 region 信息。

你需要使 raftstore 支持处理 conf change 命令。流程如下：

1. 通过 `ProposeConfChange` 提议 conf change admin 命令
2. 日志提交后，更改 `RegionLocalState`，包括 `RegionEpoch` 和 Region 中的 `Peers`
3. 调用 `raft.RawNode` 的 `ApplyConfChange()`

> 提示：
>
> - 对于执行 `AddNode`，新添加的 Peer 将通过 Leader 的心跳创建，检查 `storeWorker` 的 `maybeCreatePeer()`。此时，此 Peer 未初始化，其 Region 的任何信息对我们是未知的，因此我们用 0 初始化其 `Log Term` 和 `Index`。然后 Leader 将知道此 Follower 没有数据（存在从 0 到 5 的 Log 差距），它将直接向此 Follower 发送快照
> - 对于执行 `RemoveNode`，应显式调用 `destroyPeer()` 来停止 Raft 模块。destroy 逻辑已提供
> - 不要忘记更新 `GlobalContext` 的 `storeMeta` 中的 region 状态
> - 测试代码会多次调度同一 conf change 直到 conf change 被应用，因此需要考虑如何忽略同一 conf change 的重复命令

### 在 raftstore 中实现 region split

![raft_group](imgs/keyspace.png)

为了支持 multi-raft，系统进行数据分片，使每个 Raft group 只存储一部分数据。Hash 和 Range 常用于数据分片。TinyKV 使用 Range，主要原因是 Range 能更好地聚合具有相同前缀的 key，这便于 Scan 等操作。此外，Range 在 split 方面优于 Hash。通常，它只涉及元数据修改，无需移动数据。

```protobuf
message Region {
 uint64 id = 1;
 // Region 键范围：[start_key, end_key)
 bytes start_key = 2;
 bytes end_key = 3;
 RegionEpoch region_epoch = 4;
 repeated Peer peers = 5
}
```

让我们重新看看 Region 的定义。它包含两个字段 `start_key` 和 `end_key` 来指示 Region 负责的数据范围。因此 split 是支持 multi-raft 的关键步骤。一开始只有一个 Region，范围为 ["", "")。可以将键空间视为一个环，所以 ["", "") 代表整个空间。随着数据的写入，split checker 会每 `cfg.SplitRegionCheckTickInterval` 检查一次 region 大小，如果可能则生成一个 split key 将 Region 切分为两部分。你可以查看 `kv/raftstore/runner/split_check.go` 中的逻辑。split key 将被包装为 `MsgSplitRegion`，由 `onPrepareSplitRegion()` 处理。

为确保新创建的 Region 和 Peer 的 ID 唯一，ID 由 scheduler 分配（也已提供，无需实现）。`onPrepareSplitRegion()` 实际上为 pd worker 调度一个任务，向 scheduler 请求 ID。收到 scheduler 响应后构造 split admin 命令，参见 `kv/raftstore/runner/scheduler_task.go` 中的 `onAskSplit()`。

因此你的任务是实现处理 split admin 命令的流程，就像 conf change 一样。提供的框架支持 multi-raft，参见 `kv/raftstore/router.go`。当一个 Region 分裂为两个 Region 时，其中一个 Region 将继承分裂前的元数据，只修改其 Range 和 RegionEpoch，而另一个将创建相关的元信息。

> 提示：
>
> - 新创建 Region 对应的 Peer 应通过 `createPeer()` 创建并注册到 router.regions。且 region 的信息应插入 ctx.StoreMeta 的 `regionRanges` 中
> - 对于 Region 分裂时网络隔离的情况，要应用的快照可能与现有 region 的范围重叠。检查逻辑在 `kv/raftstore/peer_msg_handler.go` 的 `checkSnapshot()` 中。实现时请记住这一点并小心处理
> - 使用 `engine_util.ExceedEndKey()` 与 region 的 end key 比较。因为当 end key 等于 "" 时，任何 key 都将等于或大于 ""
> - 还需要考虑更多错误：`ErrRegionNotFound`、`ErrKeyNotInRegion`、`ErrEpochNotMatch`

## Part C

如上所述，我们 KV 存储中的所有数据被分成多个 Region，每个 Region 包含多个副本。一个问题出现了：我们应该把每个副本放在哪里？如何找到副本的最佳位置？谁发送前文的 AddPeer 和 RemovePeer 命令？Scheduler 承担了这一职责。

为了做出明智的决策，Scheduler 需要拥有整个集群的一些信息。它应该知道每个 Region 在哪里、有多少 key、有多大……为了获取相关信息，Scheduler 要求每个 Region 定期向 Scheduler 发送心跳请求。你可以在 `/proto/proto/schedulerpb.proto` 中找到心跳请求结构 `RegionHeartbeatRequest`。收到心跳后，scheduler 将更新本地 region 信息。

同时，Scheduler 定期检查 region 信息，以发现 TinyKV 集群中是否存在不均衡。例如，如果某个 store 包含太多 region，应该将 region 从它迁移到其他 store。这些命令将作为对应 region 心跳请求的响应被获取。

在这部分，你需要为 Scheduler 实现上述两个功能。按照指南和框架来做，不会太难。

### 代码

需要修改的代码都在 `scheduler/server/cluster.go` 和 `scheduler/server/schedulers/balance_region.go` 中。如上所述，当 Scheduler 收到 region 心跳时，它首先更新本地 region 信息。然后检查该 region 是否有待处理的命令。如果有，将作为响应发回。

你只需实现 `processRegionHeartbeat` 函数（Scheduler 在其中更新本地信息）和 balance-region scheduler 的 `Schedule` 函数（Scheduler 在其中扫描 stores 并判断是否存在不均衡以及应该移动哪个 region）。

### 收集 region 心跳

如你所见，`processRegionHeartbeat` 函数的唯一参数是 regionInfo。它包含此心跳发送方 region 的信息。Scheduler 只需更新本地 region 记录。但每个心跳都应该更新吗？

绝对不是！有两个原因。一是当 region 没有变化时可以跳过更新。更重要的是，Scheduler 不能信任每个心跳。特别是，如果集群某部分存在分区，某些节点的信息可能是错误的。

例如，某些 Region 分裂后重新发起选举和分裂，但另一批隔离的节点仍通过心跳向 Scheduler 发送过时信息。因此对于同一个 Region，两个节点中的任何一个都可能声称自己是 Leader，这意味着 Scheduler 不能同时信任它们。

哪个更可信？Scheduler 应使用 `conf_ver` 和 `version`，即 `RegionEpoch` 来判断。Scheduler 应首先比较两个节点 Region version 的值。如果值相同，Scheduler 比较 configuration change version 的值。具有更大 configuration change version 的节点一定拥有更新的信息。

简单说，可以按以下方式组织检查流程：

1. 检查本地存储中是否存在相同 Id 的 region。如果存在且心跳的 `conf_ver` 和 `version` 中至少有一个小于它，则此心跳 region 已过时

2. 如果不存在，扫描所有与其重叠的 region。心跳的 `conf_ver` 和 `version` 应大于或等于所有重叠 region，否则此 region 已过时

那么 Scheduler 如何判断是否可以跳过此更新？可以列出一些简单条件：

- 如果新 region 的 `version` 或 `conf_ver` 大于原 region，不能跳过
- 如果 Leader 发生了变化，不能跳过
- 如果新 region 或原 region 有 pending peer，不能跳过
- 如果 ApproximateSize 发生了变化，不能跳过
- ……

不用担心，你不需要找到严格的充要条件。冗余更新不会影响正确性。

如果 Scheduler 根据此心跳决定更新本地存储，它需要更新两样东西：region tree 和 store status。可以使用 `RaftCluster.core.PutRegion` 更新 region tree，使用 `RaftCluster.core.UpdateStoreStatus` 更新相关 store 的状态（如 leader count、region count、pending peer count 等）。

### 实现 region balance scheduler

Scheduler 中可以运行多种不同类型的 scheduler，例如 balance-region scheduler 和 balance-leader scheduler。本学习材料将专注于 balance-region scheduler。

每个 scheduler 都应实现 Scheduler 接口，你可以在 `/scheduler/server/schedule/scheduler.go` 中找到。Scheduler 将使用 `GetMinInterval` 的返回值作为定期运行 `Schedule` 方法的默认间隔。如果返回 null（经过几次重试），Scheduler 将使用 `GetNextInterval` 来增加间隔。通过定义 `GetNextInterval` 你可以定义间隔如何增加。如果返回 operator，Scheduler 将在相关 region 的下一次心跳响应中分发这些 operator。

Scheduler 接口的核心部分是 `Schedule` 方法。此方法的返回值是 `Operator`，包含多个步骤，如 `AddPeer` 和 `RemovePeer`。例如，`MovePeer` 可能包含 `AddPeer`、`transferLeader` 和 `RemovePeer`，这些你已在前面的部分实现。以下面图表中第一个 RaftGroup 为例。scheduler 尝试将 peer 从第三个 store 移到第四个。首先，它应该为第四个 store `AddPeer`。然后检查第三个是否是 leader，发现不是，所以不需要 `transferLeader`。然后移除第三个 store 中的 peer。

你可以使用 `scheduler/server/schedule/operator` 包中的 `CreateMovePeerOperator` 函数创建 `MovePeer` operator。

![balance](imgs/balance1.png)

![balance](imgs/balance2.png)

在这部分，你唯一需要实现的函数是 `scheduler/server/schedulers/balance_region.go` 中的 `Schedule` 方法。此 scheduler 避免某个 store 中有太多 region。首先，Scheduler 选择所有合适的 stores。然后按 region 大小排序。接着 Scheduler 尝试从 region 大小最大的 store 中找到要移动的 region。

scheduler 将尝试在该 store 中找到最适合移动的 region。首先尝试选择 pending region，因为 pending 可能意味着磁盘过载。如果没有 pending region，则尝试寻找 follower region。如果仍然选不出 region，则尝试选择 leader region。最终选出要移动的 region，否则 Scheduler 将尝试下一个 region 大小更小的 store，直到所有 store 都被尝试过。

选出要移动的 region 后，Scheduler 选择一个 store 作为目标。实际上，Scheduler 会选择 region 大小最小的 store。然后 Scheduler 通过检查原 store 和目标 store 的 region 大小差异来判断此移动是否有价值。如果差异足够大，Scheduler 应在目标 store 上分配新 peer 并创建 move peer operator。

你可能已经注意到，上述流程只是一个粗略过程。还有许多问题待解决：

- 哪些 store 适合移动？

简言之，合适的 store 应是 up 状态且宕机时间不能超过集群的 `MaxStoreDownTime`（可通过 `cluster.GetMaxStoreDownTime()` 获取）。

- 如何选择 region？

Scheduler 框架提供三个方法来获取 region：`GetPendingRegionsWithLock`、`GetFollowersWithLock` 和 `GetLeadersWithLock`。Scheduler 可以从中获取相关 region。然后你可以随机选择一个 region。

- 如何判断此操作是否有价值？

如果原 store 和目标 store 的 region 大小差异太小，在我们将 region 从原 store 移到目标 store 后，Scheduler 下次可能又想移回来。因此我们必须确保差异大于该 region 近似大小的两倍，这确保了移动后，目标 store 的 region 大小仍小于原 store。
