# Project1 单机 KV

在本项目中，你将构建一个支持列族（Column Family）的单机键值存储 [gRPC](https://grpc.io/docs/guides/) 服务。"单机"意味着只有一个节点，不是分布式系统。[列族](https://en.wikipedia.org/wiki/Standard_column_family)（以下简称 CF）类似于键命名空间，即同一个键在不同列族中的值互不影响。你可以简单地将多个列族视为多个独立的小型数据库。CF 用于在 Project 4 中支持事务模型，届时你将理解 TinyKV 为何需要 CF。

该服务支持四种基本操作：Put/Delete/Get/Scan。Put 将指定 CF 中某个键的值替换为新值，Delete 删除指定 CF 中某个键的值，Get 获取指定 CF 中某个键的当前值，Scan 获取指定 CF 中一系列键的当前值。

本项目分为两个步骤：

1. 实现独立的存储引擎
2. 实现 Raw 键值服务处理函数

### 代码

gRPC 服务端在 `kv/main.go` 中初始化，它包含一个 `tinykv.Server`，该 Server 提供了名为 `TinyKv` 的 gRPC 服务。服务由 [protocol-buffer](https://developers.google.com/protocol-buffers) 在 `proto/proto/tinykvpb.proto` 中定义，RPC 请求和响应的细节在 `proto/proto/kvrpcpb.proto` 中定义。

通常你不需要修改 proto 文件，因为所有必要的字段已经定义好了。但如果确实需要修改，可以修改 proto 文件后运行 `make proto` 来更新相关的 Go 生成代码。

此外，`Server` 依赖一个 `Storage` 接口，你需要在 `kv/storage/standalone_storage/standalone_storage.go` 中为该独立存储引擎实现此接口。一旦 `StandaloneStorage` 中实现了 `Storage` 接口，你就可以用其为 `Server` 实现 Raw 键值服务。

#### 实现独立存储引擎

第一个任务是实现 [badger](https://github.com/dgraph-io/badger) 键值 API 的包装。gRPC 服务端依赖的 `Storage` 接口定义在 `kv/storage/storage.go` 中。在此上下文中，独立存储引擎就是对 badger 键值 API 的包装，通过两个方法提供：

```go
type Storage interface {
    // ...
    Write(ctx *kvrpcpb.Context, batch []Modify) error
    Reader(ctx *kvrpcpb.Context) (StorageReader, error)
}
```

`Write` 应提供将一系列修改应用到内部状态（在此情况下就是 badger 实例）的能力。

`Reader` 应返回一个 `StorageReader`，支持在快照上进行键值的点查和扫描操作。

目前你不需要考虑 `kvrpcpb.Context`，它将在后续项目中使用。

> 提示：
>
> - 应使用 [badger.Txn](https://godoc.org/github.com/dgraph-io/badger#Txn) 来实现 `Reader` 函数，因为 badger 提供的事务处理器能提供一致的键值快照。
> - Badger 不支持列族。`engine_util` 包（`kv/util/engine_util`）通过给键添加前缀来模拟列族。例如，属于特定列族 `cf` 的键 `key` 存储为 `${cf}_${key}`。它封装了 badger 以提供带 CF 的操作，同时提供了许多有用的辅助函数。因此，所有读写操作都应通过 `engine_util` 提供的方法来完成。请阅读 `util/engine_util/doc.go` 了解更多。
> - TinyKV 使用的是 badger 原版的 fork 版本（包含一些修复），因此请使用 `github.com/Connor1996/badger` 而非 `github.com/dgraph-io/badger`。
> - 别忘了对 badger.Txn 调用 `Discard()`，并在丢弃前关闭所有迭代器。

#### 实现服务处理函数

本项目的最后一步是使用已实现的存储引擎来构建 Raw 键值服务处理函数，包括 RawGet/RawScan/RawPut/RawDelete。处理函数已定义好，你只需在 `kv/server/raw_api.go` 中填充实现。完成后，运行 `make project1` 通过测试套件。
