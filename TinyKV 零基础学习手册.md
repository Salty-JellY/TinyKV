# TinyKV 零基础学习手册

我仔细读完了任务书。TinyKV 不是一个需要一次性写完的“大型数据库”，而是一条层层递进的路线：

> **单机键值存储 → 单 Raft 组高可用存储 → 多 Raft 分片与调度 → MVCC 分布式事务**

任务书第 4 页的架构图也体现了这种分层关系：底层是存储引擎，中间是 Standalone Storage 或 RaftStorage，上层是 Raw API、MVCC 和事务接口；TinyScheduler 则在集群外负责 Region 调度。评分上 Project 2 占 40 分、报告占 20 分，因此新手最合理的策略是：**先保证 Project 1 和 Project 2 扎实完成，再进入 Project 3、Project 4，并从第一天开始积累报告材料。** 

我建议按 **14～16 周、每周 10～15 小时**学习。时间较紧时可以压缩周数，但不要打乱项目顺序。

---

## 一、先建立 TinyKV 的整体认识

你可以先把 TinyKV 理解成下面几层：

```text
客户端请求
    ↓ gRPC
Server 接口处理
    ↓
Raw KV / Transaction API
    ↓
Storage 抽象
    ├── StandaloneStorage：直接读写本地引擎
    └── RaftStorage：先通过 Raft 复制，再写入本地引擎
            ↓
        RaftStore
            ↓
          Raft
            ↓
       Badger KV 引擎
```

进入 Multi-Raft 后，会在 Storage 和 Raft 之间加入 Region 概念：

```text
一个完整键空间
    ↓ 按范围切分
多个 Region
    ↓
每个 Region 对应一个 Raft Group
    ↓
每个 Raft Group 有多个 Peer
    ↓
Peer 分布在不同 Store 上
```

事务部分则是在现有分布式存储之上增加：

```text
事务请求
   ↓
两阶段提交 2PC
   ↓
MVCC 多版本数据
   ↓
RaftStorage
```

官方仓库也将课程拆分为 Standalone KV、Raft KV、Multi-Raft KV 和 Transaction 四部分，并明确 TinyKV 只实现类似 TiKV 的存储层。([GitHub][1])

---

# 二、16 周学习路线

| 周次        | 学习内容                   | 最终产出                 |
| --------- | ---------------------- | -------------------- |
| 第 0 周     | 环境、仓库、项目目录             | 能执行基础构建和测试           |
| 第 1 周     | Go 基础语法                | 完成几个小型 Go 程序         |
| 第 2 周     | Go 接口、并发、测试、gRPC       | 完成内存 KV 小练习          |
| 第 3 周     | Project 1              | `make project1` 通过   |
| 第 4 周     | Raft 论文与手工模拟           | 能解释选举和日志复制           |
| 第 5 周     | Project 2A：选举          | `make project2aa` 通过 |
| 第 6 周     | Project 2A：日志与 RawNode | 2AB、2AC、2A 通过        |
| 第 7～8 周   | Project 2B             | 单 Region 高可用 KV 通过   |
| 第 9 周     | Project 2C             | 日志 GC 和 Snapshot 通过  |
| 第 10 周    | Project 3A             | 成员变更、领导权转移通过         |
| 第 11～12 周 | Project 3B             | ChangePeer、Split 等通过 |
| 第 13 周    | Project 3C             | Scheduler 基础调度通过     |
| 第 14 周    | Project 4A             | MVCC 通过              |
| 第 15 周    | Project 4B、4C          | 事务接口通过               |
| 第 16 周    | 总测试、整理报告               | 代码、结果和课程报告           |

---

# 三、阶段 0：搭建环境并熟悉仓库

## 1. 推荐环境

按照任务书建议，优先使用：

* Linux 或 WSL2；
* 16GB 以上内存；
* SSD；
* Go、Git、Make；
* VS Code 或 GoLand。

仓库 README 给出的最低要求是 Go 1.13，但最低版本并不代表最适合当前课程环境。建议优先使用老师或助教规定的版本，并记录版本，项目过程中不要随意升级。([GitHub][1])

当前官方页面位于 `talent-plan/tinykv`，使用 `course` 分支；README 中部分旧命令仍可能保留原组织名。若老师提供了课堂仓库，以课堂仓库为准。

```bash
git clone -b course https://github.com/talent-plan/tinykv.git
cd tinykv

go version
git branch
make
```

第一次操作时要记录：

```text
操作系统版本：
Go 版本：
Git 分支：
第一次 make 是否成功：
出现了哪些警告：
```

## 2. 第一遍只认识目录，不急着写代码

重点查看：

```text
raft/                    Raft 算法核心
kv/storage/              Storage 抽象与单机存储
kv/server/               Raw KV 和事务请求处理
kv/raftstore/            Raft 与 KV 状态机的结合
kv/transaction/mvcc/     MVCC 实现
scheduler/               调度器
proto/                   RPC 消息定义
Makefile                 各阶段测试入口
```

此时不要求看懂每一行，只回答三个问题：

1. 客户端请求从哪个文件进入？
2. 数据最终在哪里落盘？
3. Raft 算法和 RaftStore 分别负责什么？

---

# 四、阶段 1：补足 Go 基础

TinyKV 不要求你成为 Go 专家，但下面内容必须掌握。

## 1. 第一层：语法基础

依次学习：

```text
变量与基本类型
结构体
方法
指针
切片 Slice
Map
错误处理
包与模块
```

尤其注意切片不是普通数组，它可能共享底层数组。要能预测下面代码的结果：

```go
a := []int{1, 2, 3}
b := a[1:]
b[0] = 10
fmt.Println(a)
```

## 2. 第二层：TinyKV 高频语法

必须理解：

* `interface`：Storage、Reader 等抽象大量使用；
* 类型断言；
* `defer`：释放事务、迭代器和锁；
* `sync.Mutex`、`sync.RWMutex`；
* Channel；
* Goroutine；
* `select`；
* 匿名函数和闭包。

Go 官方 Tour 可以用于快速建立语法框架，之后通过官方测试教程掌握 `go test`、表驱动测试和失败定位。([前往开发][2])

## 3. 第三层：先做五个小练习

不要一学完语法就直接冲 TinyKV。先完成：

### 练习一：内存 KV

实现：

```go
Put(key, value)
Get(key)
Delete(key)
```

### 练习二：有序 Scan

给定：

```text
a=1
b=2
c=3
d=4
```

实现：

```text
Scan("b", "d") → b=2, c=3
```

### 练习三：Storage 接口

```go
type Storage interface {
    Get(key []byte) ([]byte, error)
    Put(key, value []byte) error
}
```

然后分别写：

```text
MemoryStorage
MockStorage
```

### 练习四：并发计数器

分别使用：

```text
Mutex
Channel
```

实现并发安全计数器。

### 练习五：表驱动测试

```go
func TestPutAndGet(t *testing.T) {
    tests := []struct {
        key   string
        value string
    }{
        {"a", "1"},
        {"b", "2"},
    }

    // ...
}
```

完成这五个练习后，TinyKV 中大量 Go 代码就不会显得完全陌生。

---

# 五、阶段 2：理解 gRPC、Proto 和存储引擎

## 1. gRPC 只需要掌握调用链

不用深入网络协议，先理解：

```text
.proto 文件
    ↓ 生成 Go 代码
客户端构造 Request
    ↓
Server 对应方法接收 Request
    ↓
调用 Storage
    ↓
返回 Response
```

你要能在 proto 文件中找到：

* Request；
* Response；
* Service；
* RPC 方法名；
* 字段编号和字段类型。

gRPC 官方文档将一次调用概括为：客户端调用生成的 Stub，服务器实现对应 Service 方法；Protocol Buffers 用于描述请求、响应和服务接口。([gRPC][3])

## 2. Column Family

TinyKV 中可以把 Column Family 暂时理解为：

> 同一个数据库中的多个逻辑键空间。

例如同一个用户键：

```text
default:user1
lock:user1
write:user1
```

它们可能属于不同 CF，互不混淆。

Project 1 使用的 Badger 本身不直接提供传统意义上的 Column Family，因此项目通过给 key 添加前缀来模拟不同 CF。官方文档还特别要求正确关闭事务和迭代器，否则容易造成资源泄漏。([GitHub][4])

---

# 六、Project 1：Standalone KV

## 1. 目标

实现单节点服务：

```text
Put
Delete
Get
Scan
```

分为两步：

1. 实现独立存储引擎；
2. 实现 Raw KV 请求处理函数。

官方文档指出，主要代码集中在：

```text
kv/storage/standalone_storage/standalone_storage.go
kv/server/raw_api.go
kv/util/engine_util/
```

验收命令：

```bash
make project1
```

([GitHub][4])

## 2. 推荐实现顺序

### 第一步：读懂接口

重点查看：

```go
type Storage interface
type StorageReader interface
type Modify struct
```

弄清楚：

```text
Start()         启动引擎
Stop()          关闭引擎
Reader()        创建一致性读取视图
Write()         批量写入
GetCF()         从指定 CF 读取
IterCF()        创建指定 CF 的迭代器
```

### 第二步：实现 Reader

先完成：

```text
Reader()
GetCF()
Close()
```

注意：

* Reader 通常对应一个只读事务或快照；
* 不要返回底层临时缓冲区的可变引用；
* 使用结束必须 Close；
* key 不存在和真正的存储错误要区分。

### 第三步：实现 Write

把一组 Modify 转换为：

```text
Put
Delete
```

尽量一次性写入，保持批量操作的原子性。

### 第四步：实现 RawGet

路径大致是：

```text
RawGetRequest
    ↓
server.RawGet
    ↓
storage.Reader
    ↓
reader.GetCF
    ↓
RawGetResponse
```

### 第五步：实现 RawPut 和 RawDelete

检查：

* CF 是否正确；
* key/value 是否直接引用了外部可变内存；
* 错误是否写入 Response。

### 第六步：实现 RawScan

这是 Project 1 最容易出错的部分。重点检查：

```text
起始 key 是否包含
扫描顺序
limit 是否严格限制条数
是否只扫描指定 CF
迭代器是否关闭
```

## 3. 完成标准

进入 Project 2 前，你应当能回答：

1. Reader 为什么要基于 Snapshot？
2. Iterator 为什么必须 Close？
3. Put 和 Delete 如何统一表示为 Modify？
4. Scan 的起点和 limit 在哪里处理？
5. Column Family 在底层怎样编码？

---

# 七、阶段 3：Raft 理论预习

Project 2 是整个课程最重要、也最难的部分。不要直接打开 TODO 开始猜。

## 1. 第一遍阅读：只看角色与选举

理解：

```text
Follower
Candidate
Leader
Term
Election Timeout
Heartbeat
RequestVote
```

手工模拟三个节点：

```text
A、B、C 都是 Follower
A 超时
A term 加一并成为 Candidate
A 给 B、C 发送 RequestVote
A 获得自己和 B 的票
A 成为 Leader
```

然后继续模拟：

* 两个节点同时参选；
* 少数节点网络隔离；
* 旧 Leader 恢复连接；
* Candidate 收到更高 term 消息。

## 2. 第二遍阅读：日志复制

理解：

```text
Log Entry
Index
Term
AppendEntries
prevLogIndex
prevLogTerm
commitIndex
matchIndex
nextIndex
```

一定要手工画出分叉日志：

```text
Leader:   1 1 2 3 3
Follower: 1 1 2 4 4
```

然后推演 Leader 如何不断降低 `nextIndex`，直到找到日志共同前缀，再覆盖冲突部分。

## 3. 第三遍阅读：安全性、持久化和快照

重点理解：

* 一个任期内一个节点最多投一票；
* term 只能递增；
* 日志匹配性质；
* Leader 完整性；
* 已提交日志不得被覆盖；
* 节点重启后哪些状态必须恢复；
* 日志被截断后怎样通过 Snapshot 恢复。

建议顺序是：先看 Raft 动画，再阅读扩展版论文，最后查看 etcd 的 `raft` 和 `raftexample`，用于理解接口设计，而不是复制代码。([Raft][5])

---

# 八、Project 2A：实现基本 Raft

主要代码：

```text
raft/raft.go
raft/log.go
raft/rawnode.go
raft/storage.go
raft/doc.go
```

官方 TinyKV 对论文做了一些工程化处理：时间由逻辑 Tick 推进，消息通过内存结构异步传递，Heartbeat 与普通 AppendEntries 分开；上层通过 RawNode 的 Ready/Advance 接口与 Raft 交互。([GitHub][6])

## 1. 先理解几个核心字段

### Raft 节点状态

```text
id
Term
Vote
State
Lead
msgs
Prs
RaftLog
electionElapsed
heartbeatElapsed
```

### RaftLog 中的三个位置

```text
committed：已经被多数节点确认，可以应用
applied：已经应用到状态机
stabled：已经持久化到稳定存储
```

通常满足：

```text
applied ≤ committed
stabled ≤ lastIndex
```

不要把 `committed` 和 `applied` 当成同一个概念。

## 2. Project 2AA：选举

推荐顺序：

```text
becomeFollower
becomeCandidate
becomeLeader
tick
campaign
RequestVote 处理
RequestVoteResponse 处理
Heartbeat 处理
```

验收：

```bash
make project2aa
```

重点不变量：

```text
Term 不倒退
发现更高 Term 时立即退回 Follower
一个 Term 内最多投一票
选举超时具有随机性
Leader 定期发送心跳
```

## 3. Project 2AB：日志复制

推荐顺序：

```text
Leader 接收 Propose
追加本地日志
广播 AppendEntries
Follower 检查 prevLogIndex 和 prevLogTerm
Follower 删除冲突日志
Follower 返回响应
Leader 更新 nextIndex 和 matchIndex
多数派复制后推进 commit
```

验收：

```bash
make project2ab
```

常见错误：

* `nextIndex` 减少时越界；
* Follower 没有删除冲突后缀；
* Leader 收到旧响应后错误更新状态；
* 少数派节点也错误提交；
* Leader 只更新了自己的 commit，没有通知 Follower；
* 空日志或快照边界发生数组越界。

## 4. Project 2AC：RawNode

RawNode 用来隔离：

```text
Raft 算法内部状态
        与
上层的持久化、网络发送和状态机应用
```

典型流程：

```text
RawNode.HasReady()
    ↓
RawNode.Ready()
    ↓
上层持久化 Entries / HardState / Snapshot
    ↓
发送 Messages
    ↓
应用 CommittedEntries
    ↓
RawNode.Advance()
```

验收：

```bash
make project2ac
make project2a
```

官方文档明确要求正确处理 Ready 和 Advance，否则同一批状态可能被重复持久化或遗漏。([GitHub][6])

---

# 九、Project 2B：在 Raft 上构建 KV

这是从“实现算法”跨越到“构建分布式系统”的关键阶段。

## 1. 三个核心概念

```text
Store：一个 tinykv-server 实例
Peer：某个 Store 上的一个 Raft 节点
Region：同一个 Raft 组中的 Peer 集合
```

Project 2 做了简化：

```text
一个 Store 只有一个 Peer
整个集群只有一个 Region
```

Project 3 才会进入多 Region。([GitHub][6])

## 2. 一次写请求的完整路径

你必须自己画一遍：

```text
客户端 Put
   ↓
RaftStorage.Write
   ↓
构造 RaftCmdRequest
   ↓
发送给对应 Peer
   ↓
Leader Propose
   ↓
Raft 日志复制
   ↓
日志被多数派提交
   ↓
apply committed entry
   ↓
写入 kvdb
   ↓
callback 返回客户端
```

读请求也不能简单绕过 Raft，否则可能从旧 Leader 或落后节点读到过期结果。

## 3. 持久化内容

TinyKV 将状态分为：

```text
RaftLocalState
RaftApplyState
RegionLocalState
```

同时使用：

```text
raftdb：保存 Raft 日志和 Raft 状态
kvdb：保存真正的用户 KV 和 Region 状态
```

`PeerStorage.SaveReadyState` 是这一部分的重要入口。([GitHub][6])

## 4. Ready 处理顺序

建议严格遵守：

```text
1. 保存 Snapshot、Entries、HardState
2. 发送 Raft Messages
3. 应用 CommittedEntries
4. 更新 applied index
5. 调用 Advance
```

应用一批 committed entries 时，业务修改和 `applied index` 应尽可能放进同一个 WriteBatch，避免崩溃后出现“数据写了但进度没写”或“进度写了但数据没写”的不一致。官方 Project 2 文档也强调了原子 WriteBatch、错误响应和重复测试的重要性。([GitHub][6])

## 5. 重点错误类型

必须正确处理：

```text
ErrNotLeader
ErrStaleCommand
RegionNotFound
StoreNotMatch
```

特别是 callback：请求只有在日志真正提交并应用之后才能返回成功。

验收：

```bash
make project2b
```

---

# 十、Project 2C：日志压缩与快照

## 1. 为什么需要日志 GC

长期运行后：

```text
Raft Log = 日志 1 + 日志 2 + …… + 日志 N
```

如果永不删除，会无限增长。

解决方法：

```text
状态机运行到 index = 10000
    ↓
生成包含当前状态的 Snapshot
    ↓
保留必要元数据
    ↓
删除较旧日志
```

## 2. 两件事不能混淆

### Log Compaction

删除已经不再需要的旧日志。

### Snapshot Installation

当 Follower 落后太多，Leader 已经没有它需要的旧日志时，直接给它发送状态快照。

## 3. 实现顺序

```text
Raft 层接收和恢复 Snapshot
PeerStorage 生成 Snapshot
处理 CompactLog 管理命令
更新 truncated state
异步删除旧日志
落后节点应用 Snapshot
```

先更新截断元数据，再异步删除物理日志，可以避免删除过程阻塞主 Raft 工作线程。官方文档将快照生成、快照应用和日志删除分别交给后台 worker 处理。([GitHub][6])

验收：

```bash
make project2c
```

---

# 十一、Project 3：Multi-Raft KV

Project 3 的难点不再是单个 Raft 算法，而是：

> 大量 Raft Group 如何共同管理一个完整键空间。

每个 Region 负责一段范围：

```text
Region 1: [a, g)
Region 2: [g, n)
Region 3: [n, z)
```

每个 Region 都拥有自己的 Leader、日志和 Peer。([GitHub][7])

## Project 3A：成员变更与 Leader Transfer

### 成员变更

例如：

```text
原成员：A、B、C
新增成员：D
```

成员变化会改变多数派数量，因此不能简单修改一个列表。

TinyKV 这一部分主要实现单次增加或删除一个 Peer 的配置变更。

### Leader Transfer

例如将领导权：

```text
A → B
```

用途包括：

* 节点维护；
* 负载均衡；
* 调度器调整 Leader 分布。

验收：

```bash
make project3a
```

---

## Project 3B：管理命令和 Region Split

需要支持：

```text
CompactLog
TransferLeader
ChangePeer
Split
```

### RegionEpoch

每个 Region 带有版本信息：

```text
conf_ver：Peer 配置发生变化时增加
version：Region 范围发生变化时增加
```

Region Split 后，旧请求可能还携带旧 Epoch，因此必须拒绝过期请求，防止错误写入已经变化的 Region。([GitHub][7])

### Split 示例

原 Region：

```text
[a, z)
```

在 `m` 处分裂：

```text
旧 Region：[a, m)
新 Region：[m, z)
```

处理时要关注：

* split key 合法性；
* 新 Region ID 和 Peer ID；
* 原 Region 的 end key；
* 新旧 Region 的 Epoch；
* Region 元数据持久化；
* 新 Peer 注册和启动。

验收：

```bash
make project3b
```

---

## Project 3C：Scheduler

Scheduler 通过 Store 和 Region 心跳维护集群状态，然后生成调度操作。

大致流程：

```text
Store / Region 定期发送心跳
    ↓
Scheduler 更新缓存
    ↓
发现负载不均衡
    ↓
创建 Operator
    ↓
AddPeer
    ↓
TransferLeader
    ↓
RemovePeer
```

在处理心跳时要利用 RegionEpoch 过滤过期信息，否则旧心跳可能覆盖新 Region 状态。官方调度器部分要求实现心跳处理和基础 Region Balance，并通过 AddPeer、TransferLeader、RemovePeer 组合完成 Region 迁移。([GitHub][7])

验收：

```bash
make project3c
```

---

# 十二、Project 4：事务与 MVCC

Project 4 要解决的问题是：

```text
两个客户端同时修改同一个 key，谁成功？
一个事务读到的数据是否保持一致？
事务的一组修改是否全部成功或全部失败？
```

TinyKV 提供 Snapshot Isolation，并采用类似 Percolator 的两阶段提交协议。([GitHub][8])

## Project 4A：MVCC

TinyKV 使用三个 Column Family：

```text
default CF：保存真正的 value
lock CF：保存尚未提交事务的锁
write CF：保存已提交版本的元数据
```

例如事务：

```text
start_ts = 10
commit_ts = 20
key = user1
value = Alice
```

可能形成：

```text
default:user1@10 → Alice
write:user1@20   → start_ts=10
```

读取时间戳为 15 的事务看不到它，读取时间戳为 25 的事务可以看到它。

编码时需要保证：

```text
key 升序
同一个 key 的 timestamp 降序
```

这样扫描时可以快速找到不大于读取时间戳的最新版本。官方文档要求实现 MVCC Transaction、编码键以及对三个 CF 的原子修改。([GitHub][8])

验收：

```bash
make project4a
```

## Project 4B：Get、Prewrite、Commit

### Prewrite

检查：

```text
是否存在写冲突
是否已有锁
```

无冲突则：

```text
value 写入 default CF
lock 写入 lock CF
```

### Commit

```text
删除 lock
向 write CF 写入提交记录
```

TinyKV 还使用本地 latch，避免同一个节点内多个线程同时修改同一个 key 时发生竞态。([GitHub][8])

验收：

```bash
make project4b
```

## Project 4C：异常处理接口

实现：

```text
KvScan
KvCheckTxnStatus
KvBatchRollback
KvResolveLock
```

重点场景：

```text
客户端 Prewrite 后宕机
锁超过 TTL
Primary 已提交但 Secondary 未提交
事务主动回滚
批量清除遗留锁
```

`CheckTxnStatus` 负责检查 Primary Lock，`ResolveLock` 根据事务最终状态批量提交或回滚锁。([GitHub][8])

验收：

```bash
make project4c
```

---

# 十三、推荐测试顺序

官方 Makefile 已经按学习阶段划分了测试目标：

```bash
make project1

make project2aa
make project2ab
make project2ac
make project2a
make project2b
make project2c

make project3a
make project3b
make project3c

make project4a
make project4b
make project4c
```

不要刚写完大量代码再统一测试。正确节奏是：

```text
写一个小函数
→ 编译
→ 跑最小测试
→ 修复
→ 提交 Git
→ 再写下一个函数
```

需要特别注意：Makefile 中部分 Project 2、Project 3 聚合测试命令带有 `|| true`，因此某个测试失败时，整个 `make` 命令未必返回失败状态。**不能只看最后退出码，要逐条检查测试输出。** 必要时复制具体的 `go test` 命令单独执行。([GitHub][9])

---

# 十四、分布式系统 Debug 方法

## 1. 日志必须包含上下文

不要只写：

```text
append failed
```

应该写成：

```text
region=2 peer=5 node=3
term=8 role=Leader
msg=AppendResponse
index=120 commit=117 applied=116
```

推荐日志字段：

```text
store_id
region_id
peer_id
node_id
term
role
leader_id
message_type
log_index
commit_index
applied_index
```

## 2. 先找“不变量”被谁破坏

遇到错误时，不要盲目改条件，先问：

```text
Term 是否倒退？
一个任期是否投了两票？
committed 是否超过 lastIndex？
applied 是否超过 committed？
已经提交的日志是否被覆盖？
RegionEpoch 是否变旧？
锁是否被提前删除？
```

## 3. 重复运行不稳定测试

```bash
for i in $(seq 1 30); do
    make project2aa || break
done
```

对于偶发失败：

```text
固定日志格式
保留第一次失败输出
比较成功与失败运行
找到第一处分歧，而不是最后一个报错
```

## 4. 每完成一个小阶段就提交

建议 Git 记录：

```text
p1: implement standalone reader
p1: implement raw scan
p2aa: implement leader election
p2ab: handle append rejection
p2b: apply committed commands atomically
p3b: implement region split
p4a: implement mvcc scanner
```

出现严重问题时，可以快速回到上一个稳定状态。

---

# 十五、课程报告从第一天开始写

报告占 20 分，不应等代码全部完成后才补。任务书要求包括项目实现、论文和算法学习记录、整体架构理解、测试结果、总结与心得。

建议每天记录：

```text
日期：
今日目标：
阅读内容：
修改文件：
核心原理：
运行测试：
错误现象：
错误原因：
解决方法：
仍未解决的问题：
```

最终报告可以采用：

```text
1 课程任务概述
2 TinyKV 整体架构
3 Project 1 Standalone KV
4 Project 2 Raft KV
  4.1 Raft 算法原理
  4.2 领导者选举
  4.3 日志复制
  4.4 RaftStore
  4.5 日志压缩与快照
5 Project 3 Multi-Raft KV
6 Project 4 Transaction
7 测试与调试记录
8 总结与心得
```

每一项目都写：

```text
目标
原理
关键数据结构
请求流程
实现内容
测试结果
典型 Bug
```

---

# 十六、网上资源的阅读顺序

不要同时打开几十篇博客。按下面顺序即可。

## 第一组：Go

1. A Tour of Go；
2. Go 官方测试教程；
3. Channel、Interface、Mutex 官方说明。([前往开发][2])

## 第二组：Project 1

1. TinyKV Project 1 官方文档；
2. Storage、Reader、Modify 接口；
3. Badger 相关代码；
4. gRPC 和 Protocol Buffers 基础。([GitHub][4])

## 第三组：Raft

1. Raft 动画；
2. Raft 扩展版论文；
3. TinyKV Project 2 文档；
4. etcd/raft；
5. raftexample。([Raft][5])

阅读 etcd 时只回答：

```text
它如何表示 Ready？
它如何发送 Message？
它如何持久化 Entry？
它如何应用 committed entry？
```

不要试图一开始读完整个 etcd。

## 第四组：Multi-Raft

1. TinyKV Project 3 文档；
2. TiKV 架构介绍；
3. Region、Peer、Store、PD 调度相关材料。([GitHub][7])

## 第五组：事务

1. TinyKV Project 4 文档；
2. TiKV 的 Percolator 事务说明；
3. Google Percolator 论文；
4. 最后再回头阅读 MVCC 代码。([GitHub][8])

---

# 十七、你现在前三天应该做什么

## 第一天

```text
1. 配置 WSL2/Linux、Go、Git、Make
2. 克隆 course 分支
3. 执行 make
4. 浏览项目目录
5. 阅读任务书第 2 章
6. 画出 TinyKV 五层架构图
```

## 第二天

```text
1. 学习 Go 的 struct、method、pointer
2. 学习 Slice 和 Map
3. 写一个 MemoryKV
4. 给 MemoryKV 写 go test
```

## 第三天

```text
1. 学习 interface 和 defer
2. 学习 Mutex、Goroutine、Channel
3. 为 MemoryKV 增加并发安全
4. 实现有序 Scan
5. 开始阅读 Storage 接口
```

前三天不要碰 Raft。先把 Go、测试方式、Storage 抽象和项目目录熟悉起来，后面的学习曲线会平缓很多。

[1]: https://github.com/talent-plan/tinykv "GitHub - talent-plan/tinykv: A course to build distributed key-value service based on TiKV model · GitHub"
[2]: https://go.dev/tour/?utm_source=chatgpt.com "A Tour of Go"
[3]: https://grpc.io/docs/what-is-grpc/introduction/?utm_source=chatgpt.com "Introduction to gRPC"
[4]: https://github.com/talent-plan/tinykv/blob/course/doc/project1-StandaloneKV.md "tinykv/doc/project1-StandaloneKV.md at course · talent-plan/tinykv · GitHub"
[5]: https://raft.github.io/raft.pdf?utm_source=chatgpt.com "In Search of an Understandable Consensus Algorithm"
[6]: https://github.com/talent-plan/tinykv/blob/course/doc/project2-RaftKV.md "tinykv/doc/project2-RaftKV.md at course · talent-plan/tinykv · GitHub"
[7]: https://github.com/talent-plan/tinykv/blob/course/doc/project3-MultiRaftKV.md "tinykv/doc/project3-MultiRaftKV.md at course · talent-plan/tinykv · GitHub"
[8]: https://github.com/talent-plan/tinykv/blob/course/doc/project4-Transaction.md "tinykv/doc/project4-Transaction.md at course · talent-plan/tinykv · GitHub"
[9]: https://github.com/talent-plan/tinykv/blob/course/Makefile "tinykv/Makefile at course · talent-plan/tinykv · GitHub"
