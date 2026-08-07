# ZooKeeper HA 向 BCS 移植说明

本文只描述后续人工适配边界；当前实现没有获得、引用或声称适配任何 BCS 私有接口。

## Valkey 8.1.9 原文件修改

- `src/server.h`：增加编译期开关下的配置字段；`client` 增加事务开始时的角色 generation。
- `src/config.c`：注册 `zk-*` 配置和复制模式枚举。
- `src/server.c`：启动校验、初始化、cron、命令门控、执行前复核、shutdown、INFO 调用点。
- `src/networking.c`：客户端释放前通知 Pending 管理。
- `src/Makefile`：`BUILD_ZK_HA=yes`、头文件/库检测、对象和链接参数。

## 增加的调用点

- 配置加载后：`zkhaValidateConfig()`。
- event loop 建立后：`zkhaInit()`。
- `serverCron()`：`zkhaCron()`。
- `processCommand()`：`zkhaHandleCommand()`；紧邻本地执行前 `zkhaVerifyLocalWrite()`。
- `freeClient()`：`zkhaClientDisconnected(c->id)`。
- `prepareForShutdown()`：`zkhaBeginShutdown()`。
- `genValkeyInfoString()`：`zkhaAppendInfo()`。

## 依赖的结构和标志

- `server`：监听端口、事件循环、主进程 PID/启动时间、复制状态、出站绑定地址，以及新增 `zk_*` 配置字段。
- `client`：`id`、`argc/argv`、`cmd`、`db`、`flag.multi`、新增 `zkha_role_generation`。
- 命令：`CMD_WRITE`、`CMD_READONLY`、`CMD_BLOCKING`、`CMD_ADMIN`、`CMD_PUBSUB`、`CMD_MODULE` 和 ACL category。

## 依赖的网络与复制接口

- 网络：`connectionTypeTcp()`、`connCreate()`、`connConnect()`、`connRead()`、`connWrite()`、read/write handler 和 `addReplyProto()`。
- 客户端安全回查：`lookupClientByID()`。
- 复制：`replicationSetPrimary()`、`replicationUnsetPrimary()`、`server.primary_host/primary_port/repl_state`。

## 可直接复用的独立模块

- `zk_adapter.*`：ZooKeeper session、线程和主循环投递。
- `zk_election.*`：临时顺序节点、最小序号和前驱 watch。
- `zk_leader_state.*`：generation、endpoint 和原子 write gate。
- `zk_pending.*`：请求对象、RESP 编码和 RESP2/RESP3 帧解析。
- `zk_forwarder.*`：连接池、Batch、Pipeline、FIFO、超时和清理。
- `zk_replication.*`：可整体关闭/替换的 Valkey 原生复制协调。

## BCS 中必须重新核对

1. `processCommand()`/`call()` 是否保留同样的检查顺序和内部客户端豁免语义。
2. `client` 是否仍由 64 位唯一 ID 索引，以及释放回调位置是否等价。
3. BCS 的网络连接抽象、事件循环线程模型、输出缓冲和 IO 线程约束。
4. 命令 flags 和 Lua/Functions 动态 flags 是否与原生 8.1.9 一致。
5. primary/replica 内部接口和复制状态字段是否被二次开发改名或包装。
6. 认证、TLS、多 DB、Cluster、模块命令等 BCS 产品策略。
7. 构建系统、ZooKeeper 动态库部署路径、日志与 INFO 扩展规范。

移植时应先关闭 `zk_replication` 协调层，只验证选主、fencing 和 Forwarder；再按 BCS 的复制实现替换该单独模块。
