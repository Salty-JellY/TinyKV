# Project2 RaftKV

Raft 是一种旨在易于理解的共识算法。你可以在 [Raft 官网](https://raft.github.io/)阅读相关资料，查看 Raft 的交互式可视化以及其他资源，包括[扩展版 Raft 论文](https://raft.github.io/raft.pdf)。

在本项目中，你将基于 Raft 构建一个高可用的 KV 服务器。这不仅需要你实现 Raft 算法，还需要实际应用它，并带来更多挑战，例如用 `badger` 管理 Raft 的持久化状态、为快照消息添加流控等。

本项目包含 3 个部分：

- 实现基本 Raft 算法
- 在 Raft 之上构建容错 KV 服务器
- 添加 Raft 日志垃圾回收和快照支持

## Part A

### 代码

在这部分，你将实现基本的 Raft 算法。需要实现的代码在 `raft/` 目录下，其中有框架代码和测试用例等待你完成。你将实现的 Raft 算法与上层应用之间有精心设计的接口。此外，它使用逻辑时钟（这里称为 tick）而非物理时钟来测量选举和心跳超时。也就是说，不要在 Raft 模块内部设置定时器，上层应用负责通过调用 `RawNode.Tick()` 来推进逻辑时钟。除此之外，消息的收发以及其他操作都是异步处理的，何时实际执行这些操作也由上层应用决定（详见下文）。例如，Raft 不会阻塞等待任何请求消息的响应。

在实现之前，请先查看本部分的提示。此外，应该大致浏览 proto 文件 `proto/proto/eraftpb.proto`。Raft 收发消息及相关结构体定义在其中，你将使用它们进行实现。注意，与 Raft 论文不同，它将 Heartbeat 和 AppendEntries 分为不同的消息，以使逻辑更清晰。

本部分可分为 3 个步骤：

- 领导者选举
- 日志复制
- RawNode 接口

### 实现 Raft 算法

`raft/raft.go` 中的 `raft.Raft` 提供 Raft 算法的核心，包括消息处理、驱动逻辑时钟等。更多实现指南请查看 `raft/doc.go`，其中包含设计概述以及各 `MessageType` 的职责说明。

#### 领导者选举

要实现领导者选举，可以从 `raft.Raft.tick()` 开始，它用于将内部逻辑时钟推进一个 tick，从而驱动选举超时或心跳超时。目前不需要关心消息的收发逻辑。如果需要发送消息，只需将其推入 `raft.Raft.msgs`，Raft 接收到的所有消息将通过 `raft.Raft.Step()` 传入。测试代码将从 `raft.Raft.msgs` 获取消息，并通过 `raft.Raft.Step()` 传递响应消息。`raft.Raft.Step()` 是消息处理的入口，你需要处理诸如 `MsgRequestVote`、`MsgHeartbeat` 及其响应的消息。同时请实现测试桩函数并正确调用，如 `raft.Raft.becomeXXX`，用于在 Raft 角色变化时更新内部状态。

可以运行 `make project2aa` 来测试实现，并在本部分末尾查看提示。

#### 日志复制

要实现日志复制，可以从发送方和接收方两侧处理 `MsgAppend` 和 `MsgAppendResponse` 开始。查看 `raft/log.go` 中的 `raft.RaftLog`，它是一个辅助结构体，帮助你管理 Raft 日志。这里你还需要通过 `raft/storage.go` 中定义的 `Storage` 接口与上层应用交互，以获取持久化数据（如日志条目和快照）。

可以运行 `make project2ab` 来测试实现。

### 实现 RawNode 接口

`raft/rawnode.go` 中的 `raft.RawNode` 是我们与上层应用交互的接口。`raft.RawNode` 包含 `raft.Raft` 并提供了一些包装函数，如 `RawNode.Tick()` 和 `RawNode.Step()`。它还提供 `RawNode.Propose()` 让上层应用提议新的 Raft 日志。

另一个重要的结构体 `Ready` 也定义在这里。当处理消息或推进逻辑时钟时，`raft.Raft` 可能需要与上层应用交互，包括：

- 向其他节点发送消息
- 将日志条目保存到稳定存储
- 将硬状态（term、commit index、vote）保存到稳定存储
- 将已提交的日志条目应用到状态机
- 等等

但这些交互不会立即发生。相反，它们被封装在 `Ready` 中，由 `RawNode.Ready()` 返回给上层应用。上层应用决定何时调用 `RawNode.Ready()` 并处理它。处理完返回的 `Ready` 后，上层应用还需调用 `RawNode.Advance()` 等函数来更新 `raft.Raft` 的内部状态，如 applied index、stabled log index 等。

可以运行 `make project2ac` 测试实现，运行 `make project2a` 测试整个 Part A。

> 提示：
>
> - 可以向 `raft.Raft`、`raft.RaftLog`、`raft.RawNode` 和 `eraftpb.proto` 中的消息添加所需的任何状态
> - 测试假设首次启动 Raft 时 term 应为 0
> - 测试假设新当选的 Leader 应在自己的 term 上追加一条 noop 条目
> - 测试假设 Leader 一旦推进 commit index，就会通过 `MessageType_MsgAppend` 消息广播 commit index
> - 测试不会为本地消息设置 term（`MessageType_MsgHup`、`MessageType_MsgBeat` 和 `MessageType_MsgPropose`）
> - Leader 和非 Leader 之间追加日志条目的方式有很大不同，来源、检查和处理都不同，注意区分
> - 别忘了各节点间的选举超时应不同
> - `rawnode.go` 中的一些包装函数可以用 `raft.Step(local message)` 实现
> - 启动新的 Raft 时，从 `Storage` 获取最后稳定状态来初始化 `raft.Raft` 和 `raft.RaftLog`

## Part B

在这部分，你将使用 Part A 中实现的 Raft 模块构建一个容错的键值存储服务。你的键值服务将是一个复制状态机，由多个使用 Raft 进行复制的键值服务器组成。只要大多数服务器存活且可通信，你的键值服务就应继续处理客户端请求，即使出现其他故障或网络分区。

在 Project 1 中你已经实现了一个独立 KV 服务器，因此应该已经熟悉 KV 服务器 API 和 `Storage` 接口。

在介绍代码之前，需要先理解三个术语：`Store`、`Peer` 和 `Region`，它们定义在 `proto/proto/metapb.proto` 中。

- Store 代表一个 tinykv-server 实例
- Peer 代表运行在某个 Store 上的 Raft 节点
- Region 是一组 Peer 的集合，也称为 Raft group

![region](imgs/region.png)

为简化起见，Project 2 中一个 Store 上只有一个 Peer，一个集群中只有一个 Region。所以目前不需要考虑 Region 的范围。多个 Region 将在 Project 3 中引入。

### 代码

首先，应查看 `kv/storage/raft_storage/raft_server.go` 中的 `RaftStorage`，它也实现了 `Storage` 接口。与 `StandaloneStorage` 直接读写底层引擎不同，它先将每个读写请求发送给 Raft，等 Raft 提交请求后再实际读写底层引擎。通过这种方式，它可以保持多个 Store 之间的一致性。

`RaftStorage` 创建一个 `Raftstore` 来驱动 Raft。调用 `Reader` 或 `Write` 函数时，它实际上发送一个 `RaftCmdRequest`（定义在 `proto/proto/raft_cmdpb.proto` 中，包含四种基本命令类型：Get/Put/Delete/Snap），通过 channel（`raftWorker` 的 `raftCh`）发送给 raftstore，并在 Raft 提交并应用命令后返回响应。`Reader` 和 `Write` 函数的 `kvrpc.Context` 参数现在有用了，它携带了客户端视角下的 Region 信息，并作为 `RaftCmdRequest` 的头部传递。该信息可能不正确或过时，因此 raftstore 需要检查并决定是否提议该请求。

接下来是 TinyKV 的核心——raftstore。结构稍复杂，可阅读 TiKV 参考资料以更好地理解设计：

- <https://pingcap.com/blog-cn/the-design-and-implementation-of-multi-raft/#raftstore>（中文版）
- <https://pingcap.com/blog/design-and-implementation-of-multi-raft/#raftstore>（英文版）

raftstore 的入口是 `Raftstore`，参见 `kv/raftstore/raftstore.go`。它启动一些 worker 来异步处理特定任务，目前大多数未使用，可以忽略。你需要关注的是 `raftWorker`（`kv/raftstore/raft_worker.go`）。

整个过程分为两部分：raft worker 轮询 `raftCh` 获取消息，包括驱动 Raft 模块的 base tick 和要作为 Raft 条目提议的 Raft 命令；它从 Raft 模块获取并处理 ready，包括发送 raft 消息、持久化状态、将已提交条目应用到状态机。应用后，通过 callback 将响应返回给客户端。

### 实现 peer storage

Peer storage 就是你在 Part A 中通过 `Storage` 接口交互的东西，但除了 raft 日志，peer storage 还管理其他持久化元数据，这对于重启后恢复一致状态机非常重要。此外，`proto/proto/raft_serverpb.proto` 中定义了三个重要状态：

- RaftLocalState：存储当前 Raft 的 HardState 和最后 Log Index
- RaftApplyState：存储 Raft 最后应用的 Log index 以及某些截断的 Log 信息
- RegionLocalState：存储 Region 信息及对应 Peer 在此 Store 上的状态。Normal 表示此 Peer 正常，Tombstone 表示此 Peer 已从 Region 中移除，不能加入 Raft Group

这些状态存储在两个 badger 实例中：raftdb 和 kvdb：

- raftdb 存储 raft 日志和 `RaftLocalState`
- kvdb 存储不同列族中的键值数据、`RegionLocalState` 和 `RaftApplyState`。可将 kvdb 视为 Raft 论文中提到的状态机

格式如下，`kv/raftstore/meta` 中提供了一些辅助函数，使用 `writebatch.SetMeta()` 写入 badger。

| Key              | KeyFormat                        | Value            | DB   |
| :--------------- | :------------------------------- | :--------------- | :--- |
| raft_log_key     | 0x01 0x02 region_id 0x01 log_idx | Entry            | raft |
| raft_state_key   | 0x01 0x02 region_id 0x02         | RaftLocalState   | raft |
| apply_state_key  | 0x01 0x02 region_id 0x03         | RaftApplyState   | kv   |
| region_state_key | 0x01 0x03 region_id 0x01         | RegionLocalState | kv   |

> 你可能疑惑为什么 TinyKV 需要两个 badger 实例。实际上，可以只用一个 badger 同时存储 raft 日志和状态机数据。分为两个实例只是为了与 TiKV 设计保持一致。

这些元数据应在 `PeerStorage` 中创建和更新。创建 PeerStorage 时（见 `kv/raftstore/peer_storage.go`），它初始化该 Peer 的 RaftLocalState、RaftApplyState，或在重启时从底层引擎获取之前的值。注意 RAFT_INIT_LOG_TERM 和 RAFT_INIT_LOG_INDEX 的值都是 5（只要大于 1 即可）而不是 0。不设为 0 的原因是为了与 conf change 后被动创建的 peer 区分开来。你现在可能不太理解，先记住，细节将在 Project 3B 实现 conf change 时描述。

本部分你只需实现一个函数：`PeerStorage.SaveReadyState`。该函数的作用是将 `raft.Ready` 中的数据保存到 badger，包括追加日志条目和保存 Raft 硬状态。

追加日志条目的方法：将 `raft.Ready.Entries` 中的所有日志条目保存到 raftdb，并删除先前附加的、永远不会被提交的日志条目。同时更新 peer storage 的 `RaftLocalState` 并保存到 raftdb。

保存硬状态也很简单：更新 peer storage 的 `RaftLocalState.HardState` 并保存到 raftdb。

> 提示：
>
> - 使用 `WriteBatch` 一次性保存这些状态
> - 查看 `peer_storage.go` 中的其他函数了解如何读写这些状态
> - 设置环境变量 LOG_LEVEL=debug 可帮助调试，参见所有可用的[日志级别](../log/log.go)

### 实现 Raft ready 处理

在 Project 2 Part A 中，你已经构建了基于 tick 的 Raft 模块。现在需要编写外部流程来驱动它。大部分代码已在 `kv/raftstore/peer_msg_handler.go` 和 `kv/raftstore/peer.go` 中实现。你需要学习这些代码并完成 `proposeRaftCommand` 和 `HandleRaftReady` 的逻辑。以下是对框架的一些解释。

Raft `RawNode` 已经用 `PeerStorage` 创建并存储在 `peer` 中。在 raft worker 中，你可以看到它获取 `peer` 并用 `peerMsgHandler` 包装它。`peerMsgHandler` 主要有两个函数：`HandleMsg` 和 `HandleRaftReady`。

`HandleMsg` 处理从 raftCh 接收到的所有消息，包括：
- `MsgTypeTick`：调用 `RawNode.Tick()` 驱动 Raft
- `MsgTypeRaftCmd`：包装来自客户端的请求
- `MsgTypeRaftMessage`：Raft 节点间传输的消息

所有消息类型定义在 `kv/raftstore/message/msg.go` 中。可以查看详情，其中一些将在后续部分使用。

消息处理完后，Raft 节点应该有了一些状态更新。因此 `HandleRaftReady` 应从 Raft 模块获取 ready，并执行相应的操作，如持久化日志条目、应用已提交条目、通过网络向其他节点发送 raft 消息。

伪代码如下：

```go
for {
  select {
  case <-s.Ticker:
    Node.Tick()
  default:
    if Node.HasReady() {
      rd := Node.Ready()
      saveToStorage(rd.State, rd.Entries, rd.Snapshot)
      send(rd.Messages)
      for _, entry := range rd.CommittedEntries {
        process(entry)
      }
      s.Node.Advance(rd)
    }
}
```

至此，一次读或写的完整流程如下：

- 客户端调用 RPC RawGet/RawPut/RawDelete/RawScan
- RPC 处理函数调用 `RaftStorage` 的相关方法
- `RaftStorage` 向 raftstore 发送 Raft 命令请求并等待响应
- `RaftStore` 将 Raft 命令请求作为 Raft 日志提议
- Raft 模块追加日志，由 `PeerStorage` 持久化
- Raft 模块提交日志
- Raft worker 在处理 Raft ready 时执行 Raft 命令，并通过 callback 返回响应
- `RaftStorage` 从 callback 接收响应并返回给 RPC 处理函数
- RPC 处理函数执行一些操作，将 RPC 响应返回给客户端

运行 `make project2b` 通过所有测试。整个测试运行一个模拟集群（包含多个 TinyKV 实例和模拟网络），执行一些读写操作并检查返回值是否符合预期。

注意，错误处理是通过测试的重要部分。你可能已经注意到 `proto/proto/errorpb.proto` 中定义了一些错误，错误是 gRPC 响应的一个字段。此外，`kv/raftstore/util/error.go` 中定义了实现 `error` 接口的对应错误，可以作为函数的返回值使用。

这些错误主要与 Region 相关，因此它也是 `RaftCmdResponse` 中 `RaftResponseHeader` 的成员。提议请求或应用命令时可能会出现一些错误。如果出现，应用错误返回 Raft 命令响应，然后错误将进一步传递给 gRPC 响应。可以使用 `kv/raftstore/cmd_resp.go` 中提供的 `BindRespError` 将这些错误转换为 `errorpb.proto` 中定义的错误。

在此阶段，你可能需要考虑以下错误，其他错误将在 Project 3 中处理：

- ErrNotLeader：raft 命令在 follower 上被提议。用它让客户端尝试其他节点
- ErrStaleCommand：可能由于 Leader 变更，某些日志未被提交且被新 Leader 的日志覆盖。但客户端不知道这一点，仍在等待响应。因此应返回此错误让客户端知道并重试命令

> 提示：
>
> - `PeerStorage` 实现了 Raft 模块的 `Storage` 接口，应使用提供的 `SaveReadyState()` 方法持久化 Raft 相关状态
> - 使用 `engine_util` 中的 `WriteBatch` 进行原子多次写入，例如，需要确保在一个 write batch 中应用已提交条目并更新 applied index
> - 使用 `Transport` 向其他节点发送 raft 消息，它在 `GlobalContext` 中
> - 如果服务器不属于多数派且没有最新数据，不应完成 get RPC。可以直接将 get 操作放入 raft 日志，或实现 Raft 论文第 8 节中描述的只读操作优化
> - 应用日志条目时不要忘记更新和持久化 apply state
> - 可以像 TiKV 那样异步应用已提交的 Raft 日志条目。这并非必须，但是一个提升性能的挑战
> - 提议命令时记录 callback，应用后返回 callback
> - 对于 Snap 命令响应，应显式设置 badger Txn 到 callback
> - 2A 之后，某些测试可能需要多次运行才能发现 bug

## Part C

目前你的代码对长期运行的服务器来说，永远记住完整 Raft 日志是不现实的。相反，服务器会检查 Raft 日志的数量，并定期丢弃超过阈值的日志条目。

在这部分，你将在前两部分实现的基础上实现快照处理。通常，快照只是像 AppendEntries 一样的 raft 消息，用于向 follower 复制数据，不同之处在于其大小——快照包含某个时间点的完整状态机数据，一次性构建和发送这么大的消息会消耗大量资源和时间，可能阻塞其他 raft 消息的处理。为了缓解这个问题，快照消息将使用独立连接，并将数据拆分为块来传输。这就是为什么 TinyKV 服务有一个 snapshot RPC API 的原因。如果你对收发的细节感兴趣，请查看 `snapRunner` 和参考 <https://pingcap.com/blog-cn/tikv-source-code-reading-10/>

### 代码

所有需要修改的代码基于 Part A 和 Part B 所写的代码。

### 在 Raft 中实现

虽然需要对快照消息做一些不同的处理，但从 Raft 算法的角度来看不应有区别。参见 proto 文件中 `eraftpb.Snapshot` 的定义，`eraftpb.Snapshot` 上的 `data` 字段不代表实际的状态机数据，而是一些上层应用使用的元数据，目前可以忽略。当 Leader 需要向 follower 发送快照消息时，它可以调用 `Storage.Snapshot()` 获取 `eraftpb.Snapshot`，然后像其他 raft 消息一样发送快照消息。状态机数据实际如何构建和发送由 raftstore 实现，将在下一步介绍。你可以假设一旦 `Storage.Snapshot()` 成功返回，Raft Leader 就可以安全地向 follower 发送快照消息，follower 应调用 `handleSnapshot` 处理它，即仅仅从消息中的 `eraftpb.SnapshotMetadata` 恢复 raft 内部状态（如 term、commit index 和成员信息等），之后快照处理过程就完成了。

### 在 raftstore 中实现

在这一步，你需要了解 raftstore 的另外两个 worker——raftlog-gc worker 和 region worker。

Raftstore 根据配置 `RaftLogGcCountLimit` 定期检查是否需要 GC 日志，参见 `onRaftGcLogTick()`。如果需要，它将提议一个 raft admin 命令 `CompactLogRequest`，该命令像 Project 2 Part B 中实现的四种基本命令类型（Get/Put/Delete/Snap）一样包装在 `RaftCmdRequest` 中。然后你需要在 Raft 提交此 admin 命令时处理它。但与 Get/Put/Delete/Snap 命令读写状态机数据不同，`CompactLogRequest` 修改元数据，即更新 `RaftApplyState` 中的 `RaftTruncatedState`。之后，应通过 `ScheduleCompactLog` 向 raftlog-gc worker 调度任务。Raftlog-gc worker 将异步执行实际的日志删除工作。

然后，由于日志压缩，Raft 模块可能需要发送快照。`PeerStorage` 实现了 `Storage.Snapshot()`。TinyKV 在 region worker 中生成快照和应用快照。调用 `Snapshot()` 时，它实际上向 region worker 发送一个 `RegionTaskGen` 任务。region worker 的消息处理函数位于 `kv/raftstore/runner/region_task.go`。它扫描底层引擎生成快照，并通过 channel 发送快照元数据。下一次 Raft 调用 `Snapshot` 时，它检查快照生成是否完成。如果完成，Raft 应向其他节点发送快照消息，快照的收发工作由 `kv/storage/raft_storage/snap_runner.go` 处理。你不需要深入研究细节，只需要知道快照消息接收后将由 `onRaftMsg` 处理。

然后快照将反映在下一个 Raft ready 中，因此你需要做的是修改 raft ready 过程以处理快照的情况。当确定要应用快照时，可以更新 peer storage 的内存状态，如 `RaftLocalState`、`RaftApplyState` 和 `RegionLocalState`。同时，不要忘记将这些状态持久化到 kvdb 和 raftdb，并从 kvdb 和 raftdb 中删除过时状态。此外，还需要将 `PeerStorage.snapState` 更新为 `snap.SnapState_Applying`，并通过 `PeerStorage.regionSched` 向 region worker 发送 `runner.RegionTaskApply` 任务，等待 region worker 完成。

运行 `make project2c` 通过所有测试。
