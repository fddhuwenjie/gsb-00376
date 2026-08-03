# CRDT 协同编辑器：收敛链路说明

本项目是一个基于自研 RGA（Replicated Growable Array）的实时协同编辑器。
后端使用 Python + FastAPI + WebSocket + SQLite，前端使用 React + TypeScript。
**不依赖任何第三方 CRDT 服务或库**，RGA 算法在前后端各有一份字节兼容的实现。

本文档说明操作信封、确认水位、快照与 tombstone 压缩的安全条件，以及测试种子和实际运行结果。

---

## 1. 从仓库根目录启动与测试

所有命令都在**仓库根目录** `gsb-00376/` 下执行。

### 1.1 依赖

后端（Python 3.11）：

```powershell
C:\Python311\python.exe -m pip install -r backend/requirements.txt
```

前端：

```powershell
cd frontend
npm install
cd ..
```

### 1.2 启动

后端（默认 `0.0.0.0:8000`，可用 `HOST`/`PORT` 覆盖）：

```powershell
C:\Python311\python.exe backend/main.py
```

前端（开发服务器 `http://localhost:5173`，已代理 `/ws` 到后端）：

```powershell
cd frontend
npm run dev
```

在两个浏览器窗口打开 `http://localhost:5173/?doc=default` 即可体验双人协同。

### 1.3 测试（根目录统一入口）

后端测试（pytest 配置见根目录 [pytest.ini](file:///e:/gsb/gsb-00376/pytest.ini)，自动把 `backend/` 加入 `pythonpath`，使用临时 SQLite 库）：

```powershell
C:\Python311\python.exe -m pytest -v
```

前端单元测试：

```powershell
cd frontend ; npm test
```

前端生产构建（含 `tsc` 类型检查）：

```powershell
cd frontend ; npm run build
```

---

## 2. 统一操作信封

前后端共享同一个操作信封，定义见
[Envelope](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L39-L90)（Python）和
[Envelope](file:///e:/gsb/gsb-00376/frontend/src/crdt/rga.ts#L9-L16)（TypeScript）。

```jsonc
{
  "documentId": "default",   // 逻辑文档
  "actorId":    "alice",     // 发起方客户端 ID
  "seq":         3,          // 同一 actor 单调递增（1..N）
  "opId":       "alice:3",   // 全局唯一 ID，恒等于 `${actorId}:${seq}`
  "deps":       ["alice:2"], // 必须先观测到的 opId 列表
  "payload":    { "type": "insert", "afterId": "alice:2", "char": "a" }
}
```

`payload.type` 只有两种：

- `insert`：`{ afterId: string|null, char: string }`，在 `afterId` 之后插入字符；`null` 表示插入到链头。
- `delete`：`{ targetId: string }`，按**元素 ID** 删除，而不是按位置。

关键不变量：

1. **同一 actor 的 `seq` 单调递增**，`opId = actorId:seq` 全局唯一，用于去重。
2. **opId 全局去重**：服务端和客户端都维护 `seen`/`log_by_id`，重复、乱序重放、重连重放同一信封都是幂等的，不会产生重复字符。
3. **并发插入的确定性顺序**：同一锚点下的并发插入按 `compare_ids`（actor 字典序，再 seq 升序）排列，这是收敛的平局判定规则。

---

## 3. 乱序、pending 与删除语义

### 3.1 序号缺口缓冲（buffer）

每个 actor 的操作必须按连续序号整合。若 `seq=N+2` 先到而 `seq=N+1` 未到，
后者进入该 actor 的 `buffer`，水位停在 `N`，直到缺口被补上才连续 drain。
见 [_drain_actor](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L615-L632)。

### 3.2 依赖未满足进入 pending

当序号连续但 `deps` 未满足（典型情况：插入的前驱 `afterId` 还没到达），
信封进入 `pending`。依赖一旦满足，按**确定性的 `(actorId, seq)` 升序**释放，
保证不同客户端以任意消息顺序处理同一操作集时整合顺序一致。
见 [_release_pending](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L634-L649)。

### 3.3 删除引用元素 ID，删除先于插入也生效

删除通过 `targetId` 引用被删节点，而不是位置：

- 若目标节点已存在，直接置为 tombstone（`visible=false`）。
- 若目标插入还没到达，信封在 Document 层因 `deps` 进入 `pending`；当插入到达、
  缺口闭合后，删除被释放并把节点标记为 tombstone，**最终一定生效**。
- RGA 内核还维护 `pending_deletes`，覆盖“删除操作本身已整合但目标节点物理上尚未创建”的边界情形，使节点“出生即已删除”。

### 3.4 光标锚定元素 ID

光标锚定到元素 ID（`anchor`）和方向（`anchorDir`）。锚点被删除或被压缩物理移除后，
光标按 `resolveCursor` 确定性地移动到最近的可见元素：优先沿指定方向，找不到再反向。
见 [resolveCursor](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L287-L317)。

---

## 4. 确认水位（Acknowledgement Watermark）

### 4.1 服务端确认只能推进连续序号

服务端整合某个 actor 的操作后，在 `op_ack` 中返回该 actor 当前的连续水位 `watermark`。
客户端 [_confirmUpTo](file:///e:/gsb/gsb-00376/frontend/src/crdt/rga.ts#L605-L613)
**只允许水位连续前进**：`seq N` 被确认当且仅当 `1..N` 全部被确认。乱序到达的确认不会让水位跳跃。

`op_ack.status` 有三种，对应时间线的四种状态：

| status | 含义 | 客户端时间线状态 | 是否从重发队列移除 |
|---|---|---|---|
| `integrated` | 已整合进文档，水位推进 | `confirmed`（已确认） | 是 |
| `buffered` | 服务端已收到但因缺口/依赖暂存 | `pending` | 否（重连时重发） |
| `duplicate` | 重复 opId，已去重 | `duplicate`（去重） | 是 |

此外，本地刚产生、尚未收到任何 ack 的操作为 `unconfirmed`（未确认）。
这四个状态正是工具栏和操作时间线所展示的状态。

### 4.2 每个观察者的 ack 前沿

客户端通过 `ack` 消息周期性上报自己的版本向量。服务端在
[update_ack](file:///e:/gsb/gsb-00376/backend/main.py#L117-L122) 维护
`ack_frontier[observer][origin] = 该观察者已确认的 origin 的最高 seq`，
作为压缩安全性的依据。

---

## 5. 持久化快照与 tombstone 压缩

### 5.1 快照内容与可验证哈希

快照（持久化到 SQLite `snapshots` 表）包含：

- `rga`：节点链表（id、char、visible、afterId/beforeId）；
- `versionVector` / `baseVersionVector`：快照基准版本向量；
- `compactedFrontier`：已压缩水位；
- `visibleHash`：可见文本的 SHA-256，规范格式为每行 `id|char`；
- `structureHash`：全结构（含 tombstone）的 SHA-256，每行 `id|char|visible(0/1)`。

前后端使用完全相同的哈希规范（UTF-8、`\n` 连接），因此跨语言哈希可比对，
客户端加载快照后会校验哈希。

### 5.2 压缩安全条件

只有当**所有已知 actor 的确认水位都越过某个 tombstone 的“插入”和“删除”操作**时，
该 tombstone 才能被物理删除。[maybe_compact](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L727-L850)
计算 GC 前沿：

```
gc_frontier[origin] = min over all observers a of ack_frontier[a][origin]
```

即对每一个 origin actor，取**所有观察者中确认得最慢的那个**的水位。
一个 tombstone 可被移除当且仅当：

- 创建它的 insert 的 `seq <= gc_frontier[insert_actor]`；
- 隐藏它的 delete 的 `seq <= gc_frontier[delete_actor]`；
- 没有任何 buffer/pending 中的信封把它当作 `afterId` 锚点或 delete 目标引用。

从未上报过 ack 的 actor 贡献水位 0，会阻止涉及它的压缩，直到它重连并追平。
这保证了任何晚到/重连的客户端在追数据时仍能正确重建状态。

### 5.3 快照冻结（本次修复的核心缺陷）

压缩必须在物理移除节点**之前**冻结一份快照：冻结的 `rga` 状态、`baseVersionVector`
和两个哈希必须描述**同一瞬间**。

此前的实现存在严重缺陷：发送给重连客户端的快照应是压缩时刻的状态，但代码却在压缩
之后才调用 `rga.snapshot()`，得到的是包含压缩后新操作的“活”状态，而 `baseVersionVector`
仍停留在压缩时刻。后果是：快照里已经包含的新操作，又会作为 delta 重放一遍，造成
**重复字符**，且哈希与基准状态不匹配导致校验失败。

修复：

- 在 [maybe_compact](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L779-L782) 物理删除前用
  `frozen_rga / frozen_visible_hash / frozen_structure_hash / frozen_base_vv` 固化状态；
- [snapshot_for_client](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L677-L702)
  返回冻结快照，且 `versionVector == baseVersionVector`；
- 持久化（[main.py](file:///e:/gsb/gsb-00376/backend/main.py#L158-L176) 的两处保存）
  写入冻结的快照和哈希，而不是压缩后的活状态；
- 前端 [applySnapshot](file:///e:/gsb/gsb-00376/frontend/src/crdt/rga.ts#L698-L755)
  优先使用 `baseVersionVector` 重建基准状态，再应用其后的 delta。

这保证了不变量 **`snapshot + delta == 当前状态`**，已压缩操作绝不会被重新注入。

### 5.4 旧向量重连

[snapshot_for_client](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L668-L702)
判断：只要客户端版本向量在任一 actor 上落后于 `compactedFrontier`，
就**必须下发新快照**，而不是尝试重放已压缩的信封。客户端加载快照后版本向量等于
`baseVersionVector`，服务端再把基准之后的信封作为 `operations`（delta）下发。

---

## 6. 单连接与旧连接隔离

前端 [WebSocketClient](file:///e:/gsb/gsb-00376/frontend/src/network/websocket.ts#L50-L239)
保证同一文档同一时刻只有一个活动 socket：

- 每次连接分配递增的 `currentConnectionId`，只有当前连接的回调会生效；
- 每条连接由服务端 [register_conn](file:///e:/gsb/gsb-00376/backend/main.py#L105-L109)
  分配递增的 `epoch`，客户端在 `op` 消息中带上 epoch；
- 服务端丢弃 epoch 不匹配的旧连接迟到消息
  （[main.py#L242-L243](file:///e:/gsb/gsb-00376/backend/main.py#L242-L243)），
  前端也忽略 `currentConnectionId` 不匹配的消息。

因此旧连接的迟到消息不可能覆盖新连接拿到的快照或状态。

---

## 7. 测试：固定种子随机轨迹与双客户端协议

### 7.1 固定种子与三种排列

轨迹生成使用固定种子 **`SEED = 20240517`**（Python 用 `random.Random(seed)`，
前端用同种子的 `mulberry32`），生成多 actor 的插入/删除序列。

对**同一组信封**，至少以三种排列投递给独立副本：

1. 生成顺序（in-order）；
2. 逆序（reverse）；
3. 固定种子洗牌（shuffled，种子 `SEED+1`）。

投递后断言所有副本的：**可见文本、版本向量、visibleHash、structureHash 完全一致**，
并再次重放全部信封验证幂等。该参数化测试覆盖 40 / 80 / 150 步三种规模。

- 后端：[test_trajectory.py](file:///e:/gsb/gsb-00376/backend/tests/test_trajectory.py)
- 前端：[crdt.test.ts](file:///e:/gsb/gsb-00376/frontend/test/crdt.test.ts)

### 7.2 双客户端 WebSocket 协议测试

[test_protocol.py](file:///e:/gsb/gsb-00376/backend/tests/test_protocol.py)
用 Starlette `TestClient` 驱动真实 FastAPI 应用，覆盖：

- 双客户端收敛与广播、重复投递去重；
- 旧 epoch 消息被静默丢弃；
- 断线重连重放不产生重复字符；
- 压缩后过期向量重连必须收到新快照，且已压缩 opId 不会出现在 delta 中；
- 删除先于插入到达（delete-before-insert）最终生效。

### 7.3 实际结果

后端（仓库根目录执行 `pytest -q`）：**30 passed**，包含收敛轨迹、双客户端协议、
多文档事务以及评论和建议修改测试。前端（`cd frontend; npm test`）：**18 passed**。
前端生产构建 `npm run build`（含 `tsc` 类型检查）成功。

---

## 8. 多文档原子事务

在统一信封、版本向量和快照恢复的基础上，支持一次用户命令同时修改**正文、标题和引用关系**，
所有子操作共享一个 `transactionId`。客户端在事务依赖齐备后**整体显示**，断线或部分消息到达时
绝不暴露半完成状态。

### 8.1 信封扩展

信封新增可选字段 `transactionId`，并新增以下 `payload.type`：

| 类型 | 作用 | 字段 |
|---|---|---|
| `set_title` | 设置文档标题（LWW 寄存器） | `title` |
| `add_ref` | 增加一条跨文档引用（add-wins 集合） | `ref` |
| `remove_ref` | 移除引用 | `ref` |
| `tx_commit` | 事务提交屏障 | `transactionId`、`members[]`、`docIds[]` |
| `tx_cancel` | 事务取消屏障 | 同上 |

一个用户命令产生若干**成员信封**（各自携带自己的 `documentId`，可属于不同文档，共享
`transactionId = ${actorId}:${firstSeq}`），最后产生一个 `tx_commit`（或 `tx_cancel`）屏障。
屏障的 `members` 是 `{documentId, opId}` 列表，`docIds` 列出事务所触及的全部文档。

### 8.2 原子可见性与顺序屏障

- 成员信封先整合进各自文档：文本节点挂入 RGA 链表但因事务未提交而**不可见**；
  事务内删除用 `deleteTransactionId` 延迟生效，取消时可回滚。
- 标题/引用等寄存器在事务打开期间**暂存**，提交时才应用。
- 发起 actor 在收到屏障前被阻塞：同事务的连续成员放行，但其后的无关操作不能越过屏障
  （[_drain_actor](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L788-L845)）。
  这保证每个副本都在同一个原子边界让事务生效。
- `tx_commit` 到达且其声明的本文档成员全部整合后，才调用 `commit_transaction` 一次性置为可见；
  若成员缺失则屏障进入 pending，成员到达后再释放。
- `tx_cancel` 总是可应用（取消优先），迟到成员出生即处于已取消事务，保持不可见。

### 8.3 跨文档协调

- 服务端 [ingest_tx](file:///e:/gsb/gsb-00376/backend/main.py#L104-L130)
  把成员信封路由到其 `documentId`，把提交/取消屏障扇出到 `docIds` 中的每个文档。
- 每个文档只应用属于自己的成员，屏障在各文档分别提交，共享同一 `transactionId`。
- 跨文档事务中，发往其他文档的 seq 不会到达本文档，因此 drain 在连续 seq 缺口处会通过
  [_find_ready_barrier](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L858-L888)
  查找可提交的屏障，并用 [_integrate_tx_members_from_buffer](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L940-L975)
  把本文档成员按 seq 顺序从 buffer 中拉出整合（跳过属于其他文档的 seq）。
- 屏障的跨文档 `deps` 不参与本机版本向量检查，改由 `_can_resolve_barrier` 按本文档成员是否齐全决定。

### 8.4 事务哈希

[transaction_hash](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L1219-L1252)
对成员集合做**与顺序无关**的规范化哈希（成员按 `(documentId, opId)` 排序后 JSON 序列化再 SHA-256），
所有客户端对同一事务得到相同哈希。提交成功时服务端在 `op_ack` 中返回 `transactionHash`。
文档整体状态用 [state_hash](file:///e:/gsb/gsb-00376/backend/crdt_core.py#L1192-L1197)
覆盖文本、标题、引用和版本向量，用于验证最终文档集合一致。

### 8.5 幂等、重复与重启

- 成员和屏障信封沿用 `opId` 全局去重；事务内重复、乱序、重放都不产生额外字符
  （`resolved_tx` 记录已提交/取消的事务，重放屏障为 no-op）。
- `transactionId` 与 `resolvedTx`、标题、引用一起持久化到 SQLite，
  服务重启后从 envelope 日志重放能恢复到完全相同的提交状态与状态哈希。

### 8.6 事务测试

- 核心单元测试 [test_transactions.py](file:///e:/gsb/gsb-00376/backend/tests/test_transactions.py)：
  提交前不可见、部分投递阻塞后释放、幂等重放、取消不显示文本、事务内删除可回滚、
  跨文档成员+屏障、标题+引用、三种排列收敛一致。
- 协议测试 [test_protocol.py](file:///e:/gsb/gsb-00376/backend/tests/test_protocol.py)：
  WS 上原子提交+重复确认（`test_transaction_commits_atomically_over_ws`）、
  服务重启重放事务（`test_server_restart_replays_transaction`）、
  跨文档屏障扇出（`test_cross_document_transaction_fans_out`）。
- 前端 [crdt.test.ts](file:///e:/gsb/gsb-00376/frontend/test/crdt.test.ts)：
  同步覆盖不可见→原子可见、取消、部分投递、幂等、跨文档引用、本地乐观提交和三排列收敛。

---

## 9. 文件索引

- 后端 CRDT 内核：[crdt_core.py](file:///e:/gsb/gsb-00376/backend/crdt_core.py)
- 后端 WebSocket/快照接口：[main.py](file:///e:/gsb/gsb-00376/backend/main.py)
- SQLite 持久化：[database.py](file:///e:/gsb/gsb-00376/backend/database.py)
- 前端 CRDT 内核：[rga.ts](file:///e:/gsb/gsb-00376/frontend/src/crdt/rga.ts)
- 前端单连接 WebSocket：[websocket.ts](file:///e:/gsb/gsb-00376/frontend/src/network/websocket.ts)
- 前端编辑器状态/时间线：[useEditor.ts](file:///e:/gsb/gsb-00376/frontend/src/hooks/useEditor.ts)
- 后端测试：[backend/tests/](file:///e:/gsb/gsb-00376/backend/tests)
- 前端测试：[frontend/test/crdt.test.ts](file:///e:/gsb/gsb-00376/frontend/test/crdt.test.ts)
