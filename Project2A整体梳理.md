# Project 2A 完整解析

## 一、四文件 + Proto：模块划分

```
proto/eraftpb.proto     ← 消息定义（Entry, Message, Snapshot 等）
        ↓ 生成 Go 代码
        ↓
raft/log.go             ← 日志管理（RaftLog）
raft/raft.go            ← Raft 算法核心（选举 + 日志复制 + 消息处理）
raft/rawnode.go         ← 上层接口（Ready / HasReady / Advance）
raft/storage.go         ← 持久化接口（MemoryStorage，已提供）
```

对应论文三模块：

| 论文模块 | 论文章节 | 代码实现 |
|----------|----------|----------|
| 领导人选举 | §5.2 | raft.go：tick / becomeFollower/Candidate/Leader / campaign / handleRequestVote |
| 日志复制 | §5.3 | raft.go：sendAppend / handleAppendEntries / MsgAppendResponse 处理 |
| 安全性 | §5.4 | raft.go：选举限制（日志比较）+ 只提交当前任期日志 |
| 与上层交互 | — | rawnode.go：Ready / HasReady / Advance |

---

## 二、log.go —— 日志管理器

### 结构（论文 §5.3 图 6）

```
snapshot/first.....applied....committed....stabled.....last
--------|------------------------------------------------|
                       日志条目 (entries)
```

`entries[0]` 是哨兵（dummy entry），索引 = firstIndex-1，不存储实际数据。

| 字段 | 含义 | 对应论文 |
|------|------|----------|
| `stabled` | 已持久化的最高索引 | "stable storage" |
| `committed` | 多数节点已确认的最高索引 | "committed" |
| `applied` | 已通知上层应用的最高索引 | "applied to state machine" |

**不变式**：`applied ≤ committed ≤ lastIndex`，对应论文 "a log entry is committed once the leader that created the entry has replicated it on a majority of the servers"。

### 六个查询方法

| 方法 | 作用 | 调用者 |
|------|------|--------|
| `newLog(storage)` | 从 Storage 恢复日志，确保 entries[0] 是哨兵 | newRaft |
| `LastIndex()` | 最后一条日志的索引 | sendAppend 计算 prevLogIndex；campaign 提供日志新旧比较 |
| `Term(i)` | 索引 i 处的任期号 | handleAppendEntries 一致性检查；handleRequestVote 日志新旧比较 |
| `allEntries()` | 所有非哨兵条目 | 测试用 |
| `unstableEntries()` | stabled 之后的条目 | Ready().Entries——下层持久化 |
| `nextEnts()` | applied~committed 的条目 | Ready().CommittedEntries——通知上层应用到状态机 |

---

## 三、raft.go —— Raft 算法核心

### 3.1 数据结构 `Raft`

直接对应论文 Figure 2 的状态表：

```
持久化状态：Term, Vote, RaftLog.entries
易失性状态（所有节点）：commitIndex（即 RaftLog.committed）
易失性状态（Leader）：Prs[peer].Next, Prs[peer].Match
```

关键字段说明：

| 字段 | 说明 |
|------|------|
| `State` | 当前角色：Follower / Candidate / Leader |
| `Term` / `Vote` | 持久化状态：当前任期 + 投给了谁 |
| `RaftLog` | 日志管理器 |
| `Prs` | Leader 维护的每个 Follower 复制进度 map |
| `msgs` | 待发送消息队列 |
| `electionElapsed` | 距上次收到有效消息的 tick 数 |
| `heartbeatElapsed` | 距上次发心跳的 tick 数 |
| `randomizedElectionTimeout` | 随机化后的选举超时，范围 [electionTimeout, 2*electionTimeout) |

### 3.2 初始化：newRaft

```
newRaft(config) 
  → newLog(storage)              恢复日志
  → InitialState()               恢复 Term, Vote, Commit
  → 初始化 Prs                   peer 列表
  → State = Follower             论文："When servers start up, they begin as followers"（§5.2）
```

### 3.3 选举模块（论文 §5.2）

#### 触发链

```
tick()                                                  ← 逻辑时钟滴答
  electionElapsed++
  超时 → Step(MsgHup)                                   ← 论文："election timeout"
    → campaign()                                        ← 论文："start election"
      → becomeCandidate()  Term++, Vote=自己            ← 论文："increments current term, votes for self"
      → 群发 MsgRequestVote                             ← 论文："issues RequestVote RPCs"
        LogTerm=lastTerm, Index=lastIdx                 ← 论文："candidate's last log index and term"
```

#### 投票规则（handleRequestVote）

| 检查顺序 | 条件 | 论文对应 |
|----------|------|----------|
| 1 | 候选人 Term < 我的 Term → 拒绝 | "Reply false if term < currentTerm" |
| 2 | 我这任期已投过别人 → 拒绝 | "If votedFor is null or candidateId"（一任期一票） |
| 3 | 候选人日志没我新 → 拒绝 | "candidate's log is at least as up-to-date"（§5.4.1） |

**日志新旧比较**（§5.4.1）：

"Raft determines which of two logs is more up-to-date by comparing the index and term of the last entries."

- 先比最后日志的 Term，Term 大的赢
- Term 相同比 Index，Index 长的赢

#### 计票与胜选

```go
votes[m.From] = true          // 记录投票
granted > len(Prs)/2          // 多数票 → becomeLeader()
```

**论文**："A candidate wins an election if it receives votes from a majority of the servers"（§5.2）。

#### 成为 Leader（becomeLeader）

1. 初始化 Prs：Next = lastIdx+1, Match = 0 → 论文 Figure 2
2. **追加 noop 条目** → 论文 §5.3："leader commits a no-op entry at the start of its term"
   - 为什么要 noop？§5.4.2：Leader 不能通过数副本数提交之前任期的日志，必须先提交一条自己任期的日志来间接提交旧日志
3. 广播 sendAppend → 论文："send initial empty AppendEntries RPCs (heartbeats)"
4. 单节点集群立即 commit → 无需多数派

#### 随机化选举超时（§5.2 末尾）

```go
randomizedElectionTimeout = electionTimeout + rand.Intn(electionTimeout)
// 范围 [et, 2*et)。论文："randomized election timeouts...150-300ms"
// 目的：防止多个节点同时超时导致选票瓜分
```

#### 退位规则（§5.1）

```go
// Step 入口
if m.Term > r.Term {
    becomeFollower(m.Term, None)
}
```

论文："If RPC request or response contains term T > currentTerm: set currentTerm = T, convert to follower."

### 3.4 日志复制模块（论文 §5.3）

#### Leader 端——发送（sendAppend）

```
prevLogIndex = Prs[to].Next - 1
prevLogTerm  = Term(prevLogIndex)
entries      = [pr.Next .. LastIndex]        ← Follower 还没收到的所有条目
commit       = RaftLog.committed
```

发 `MsgAppend{Index: prevLogIndex, LogTerm: prevLogTerm, Entries, Commit}`。

**论文对应**：AppendEntries RPC 参数（Figure 2）。

#### Follower 端——接收（handleAppendEntries）

| 步骤 | 检查 | 论文规则 |
|------|------|----------|
| 1 | `m.Term < r.Term` → reject | "Reply false if term < currentTerm" |
| 2 | `m.Index > LastIndex()` → reject | "Reply false if log doesn't contain prevLogIndex" |
| 3 | `Term(m.Index) != m.LogTerm` → reject | "whose term matches prevLogTerm" |
| 4 | **逐条比对** m.Entries 和本地日志 | "delete conflicting entries and all that follow" |
| 5 | 追加新条目 | "append any new entries not already in the log" |
| 6 | `committed = min(LeaderCommit, lastNewEntry)` | "set commitIndex = min(leaderCommit, index of last new entry)" |

**关键实现细节（步骤 4-5）**：不是简单截断 prevLogIndex 之后的全部日志，而是**逐条比对**消息中的 entry 和本地同索引 entry 的 Term。只在真正出现冲突（Term 不同）时才截断并追加。保证**日志匹配特性**（§5.3）：

> "If two entries in different logs have the same index and term, then the logs are identical in all preceding entries."

#### Leader 端——处理响应（MsgAppendResponse）

```go
// 成功：更新 Match 和 Next
Match = m.Index; Next = m.Index + 1

// commit 推进（论文 §5.3-5.4）
for n := committed+1; n <= LastIndex; n++ {
    if Term(n) != currentTerm → skip    // §5.4.2：只能提交当前任期日志
    if majority Match >= n → committed = n
}

// committed 变化 → 向所有 Follower 广播新 commit
if committed > oldCommitted → sendAppend(所有 peer)
```

#### 被拒时回退（§5.3 末尾）

```go
if m.Reject → Prs[m.From].Next-- → sendAppend(m.From)
// Next 逐步回退，退到 Leader 和 Follower 日志匹配的位置即可接受
```

论文附录描述了优化（一次跳过整个任期），但简化实现逐个回退也正确。

### 3.5 心跳模块

**Leader 发心跳**（sendHeartbeat）：

心跳携带 prevLogIndex 和 prevLogTerm，供 Follower 校验日志一致性——与 AppendEntries 结构保持一致。

**Follower 收心跳**（handleHeartbeat）：

- 更新计时器（重置 electionElapsed）
- 记录当前 Leader ID
- 更新 commit：`min(LeaderCommit, LastIndex)`——不盲目信任，防止提交自己还没收到的日志

**论文**：心跳是空的 AppendEntries（§5.2）——"The leader sends periodic heartbeats (AppendEntries RPCs that carry no log entries) to all followers"。TinyKV 分成两种消息类型但共用 LogTerm/Index 字段。

**Follower 落后时的主动同步**：

Leader 收到 `MsgHeartbeatResponse` 后，检查 `Match < LastIndex`，落后则发 `sendAppend` 补日志。

### 3.6 MsgPropose 处理（Leader）

```go
// Leader.Step(MsgPropose)
lastIdx++
RaftLog.entries.append({Term: r.Term, Index: lastIdx, Data: ent.Data})
self.Match = lastIdx; self.Next = lastIdx + 1
广播 sendAppend 给所有 Follower
单节点集群 → 立即 committed = lastIdx
```

---

## 四、rawnode.go —— 上层接口

### 4.1 概念

RawNode 是 Raft 模块和上层应用（raftstore）之间的桥梁。Raft 做完决策后不直接执行——把"该做的事"打包成 `Ready` 交给上层。

### 4.2 Ready 结构体

```
Ready {
    SoftState        → Leader 是谁、当前角色（变化时才填充）
    HardState        → {Term, Vote, Commit}（必须先持久化再发消息）
    Entries          → 未持久化的日志条目
    Snapshot         → 待应用的快照
    CommittedEntries → 已提交但未应用到状态机的条目
    Messages         → 待发送给其他节点的 RPC 消息
}
```

### 4.3 四个核心方法

| 方法 | 功能 | 上层用法 |
|------|------|----------|
| `NewRawNode(config)` | 创建 RawNode，记录初始软/硬状态 | 启动时调用 |
| `HasReady()` | 检查是否有待处理数据（6项检查） | `if HasReady() { ... }` |
| `Ready()` | 打包当前待处理数据，不修改内部状态 | 返回 Ready 供处理 |
| `Advance(rd)` | 确认 Ready 已处理，更新跟踪索引 | 处理完成后调用 |

### 4.4 HasReady 的六项检查

- 软状态变化（角色/Leader 变更）
- 硬状态变化（Term/Vote/Commit 变更）
- 有未持久化条目
- 有已提交未应用条目
- 有待处理快照
- 有待发送消息

### 4.5 Ready/Advance 处理循环

```
for {
    if HasReady() {
        rd := Ready()
        save(rd.HardState, rd.Entries)  // 1. 持久化
        send(rd.Messages)                // 2. 发送消息
        apply(rd.CommittedEntries)       // 3. 应用到状态机
        Advance(rd)                      // 4. 确认完成，更新索引
    }
}
```

### 4.6 Advance 的作用

- `stabled = 最后持久化条目的索引` → 下次 Ready 不再包含
- `applied = 最后应用条目的索引` → 下次 Ready 不再包含
- 记录 prevSoftState/prevHardState → 去重，只在变化时才填充
- 清空 msgs → 已发送的消息不会重复

---

## 五、完整调用链

### 选举流程

```
tick()
  → Step(MsgHup)
    → campaign()
      → becomeCandidate()              Term++, Vote=自己
      → 群发 MsgRequestVote ──────────→ 其他节点 handleRequestVote()
                                           └→ MsgRequestVoteResponse
      ← 收集 MsgRequestVoteResponse
        → 多数票 → becomeLeader()
                     → 追加 noop 条目
                     → 广播 sendAppend ──→ 其他节点 handleAppendEntries()
                     → 单节点立即 committed = noop.Index
```

### 日志复制流程

```
客户端 Propose
  → Step(MsgPropose)
    → 追加到 RaftLog.entries
    → 更新 self.Match/Next
    → 广播 sendAppend ─────────────→ Follower handleAppendEntries()
                                       ├→ 检查 prevLogIndex/Term 匹配
                                       ├→ 逐条比对，截断冲突 + 追加新条目
                                       ├→ 更新 committed
                                       └→ MsgAppendResponse
    ← MsgAppendResponse
      → 更新 Prs[from].Match/Next
      → commit 推进（仅当前任期，多数派确认）
      → committed 变化 → 广播 sendAppend ──→ Follower committed 更新
      → committed 未变化 → 不广播（避免死循环）
```

### 心跳与同步

```
tick() → MsgBeat → Leader 群发 sendHeartbeat ──→ Follower handleHeartbeat()
                                                    ├→ 重置 electionElapsed
                                                    ├→ 更新 Lead
                                                    ├→ 更新 committed（保守检查）
                                                    └→ MsgHeartbeatResponse
    ← MsgHeartbeatResponse
      → 检查 Match < LastIndex → sendAppend 补发日志
```

---

## 六、与论文的对照总结

| 论文内容 | 章节 | 实现位置 |
|----------|------|----------|
| 三种状态及转换 | §5.1, Fig 4 | becomeFollower/Candidate/Leader |
| 任期概念 | §5.1, Fig 5 | Term 字段，Step 入口 Term 检查 |
| 选举超时 | §5.2 | tick() + randomizedElectionTimeout |
| 投票规则 | §5.2, Fig 2 | handleRequestVote |
| 日志结构 | §5.3, Fig 6 | RaftLog.entries + 哨兵 |
| AppendEntries | §5.3, Fig 2 | sendAppend / handleAppendEntries |
| 日志匹配特性 | §5.3 | handleAppendEntries 逐条比对 |
| 提交规则 | §5.3 | MsgAppendResponse 多数派检查 |
| 选举限制 | §5.4.1 | handleRequestVote 日志新旧比较 |
| 只提交当前任期 | §5.4.2, Fig 8 | commit 检查 term != r.Term → skip |
| Leader 完整性 | §5.4.3, Fig 9 | handleRequestVote 日志比较 + commit 规则 |
| 心跳 | §5.2 | sendHeartbeat / handleHeartbeat |
| 快照 | §7 | handleSnapshot（2C 实现） |
| 客户端交互 | §8 | RawNode.Propose / Ready / Advance |
