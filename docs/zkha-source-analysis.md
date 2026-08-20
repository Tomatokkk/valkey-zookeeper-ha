# Valkey 8.1.9 ZooKeeper HA 源码接入分析

本实现基于压缩包中的原生 Valkey 8.1.9 源码逐项定位，不依赖 BCS 私有接口。

## 已确认的核心入口

- 启动和配置：`src/server.c` 的 `main()`、`initServer()`；`src/config.c` 的 `loadServerConfig()` 和 `static_configs`。
- 关闭：`src/server.c` 的 `prepareForShutdown()`、`finishShutdown()`。
- 全局状态：`src/server.h` 的 `struct valkeyServer`。
- 客户端：`src/server.h` 的 `client`；`src/networking.c` 的 `freeClient()`、`lookupClientByID()`。
- RESP 解析与 Pipeline：`src/networking.c` 的 `processInputBuffer()`、`processCommandAndResetClient()`；客户端输入中一条完整命令解析为 `argc/argv` 后进入 `processCommand()`。
- 命令表和标志：`src/server.h` 的 `struct serverCommand`、`CMD_WRITE`、`CMD_READONLY`；生成表在 `src/commands.def`。
- 执行：`src/server.c` 的 `processCommand()`、`getCommandFlags()`、`call()`。
- 网络抽象：`src/connection.h` 的 `connection`、`connCreate()`、`connConnect()`、读写 handler；TCP 类型由 `connectionTypeTcp()` 提供。
- 事件循环：`src/ae.c`/`src/ae.h`；服务端通过 `aeCreateFileEvent()` 和 `aeCreateTimeEvent()` 接入。
- 输出：`src/networking.c` 的 `addReplyProto()`、`addReplyError()` 和异步发送 handler。
- 事务：`src/multi.c` 的 `queueMultiCommand()`、`execCommand()`、`discardTransaction()`。
- Lua/Functions：`src/eval.c`、`src/functions.c`、`src/scripting_engine.c`；动态写标志由 `getCommandFlags()` 结合 `evalGetCommandFlags()`/`fcallGetCommandFlags()` 计算。
- 原生复制：`src/replication.c` 的 `replicationSetPrimary()`、`replicationUnsetPrimary()`、`replicationCron()`；状态在 `server.primary_host`、`server.primary_port`、`server.repl_state`。
- INFO：`src/server.c` 的 `genValkeyInfoString()`。
- 构建：`src/Makefile` 的 `ENGINE_SERVER_OBJ`、`FINAL_CFLAGS`、`FINAL_LIBS`。

## 接入位置

- 写权限判断：命令已解析、存在性/参数/ACL/Cluster 检查完成后，原生 OOM、磁盘错误、只读 replica 检查和 `call()` 之前。这样 Follower 写请求不会进入本地执行路径；Leader 在紧邻 `call()` 前再次检查原子 write gate。
- 事件循环：ZooKeeper 线程只修改原子 write gate 并把事件写入 pipe；pipe 的 readable handler 在 Valkey 主线程应用角色、endpoint 和复制状态。Follower 用 `zoo_wget()` 只监听直接前驱，节点重新计算角色后更新自身临时节点版本，使 endpoint 沿候选链传播。Forwarder 使用 `connection` 的异步 connect/read/write handler 和 1ms time event。
- 客户端生命周期：Pending 保存 `client_id` 和入队时的 `db_id`，响应时用 `lookupClientByID()` 回查；`freeClient()` 通知 Forwarder 把相关 Pending 标记为取消，不长期持有裸 `client *`。
- RESP 转发：使用解析后的 `argc/argv` 重建规范的完整 RESP 数组；请求按 `db_id` 进入完全独立的连接池，再按客户端 ID 固定映射到池内连接。达到请求数/字节阈值时立即成批，不足阈值的余量在 `beforeSleep` 冲刷。每条连接建立后先完成 `SELECT db` 握手才发送业务 Batch；连接内 Pending FIFO 与响应帧一一对应，同一前端客户端存在未完成 Pending 时暂挂后续命令，不要求不同客户端或不同 DB 之间的绝对执行顺序。
- 复制协调：只调用 Valkey 8.1.9 既有 `replicationSetPrimary()`/`replicationUnsetPrimary()`，不重写复制协议。

## 低侵入边界

原文件只改动 `server.h`、`server.c`、`networking.c`、`config.c` 和 `src/Makefile`。选主、状态、转发、Pending、复制协调均位于独立 `zk_*` 文件，公共入口集中在 `zkha.c`/`zkha.h`。
