# CRDT 协同编辑器

基于自研 RGA 的多人协同编辑器：Python (FastAPI + WebSocket + SQLite) 后端，
React + TypeScript 前端，不引入第三方 CRDT 服务。完整覆盖离线、乱序、重复、
重连重放与快照/tombstone 压缩收敛链路。

## 启动与测试（统一从仓库根目录执行）

```bash
npm run setup          # 安装后端（pip）与前端（npm）依赖
npm run dev:backend    # 启动后端  http://localhost:8000
npm run dev:frontend   # 启动前端  http://localhost:5173
npm test               # 后端 pytest + 前端 vitest
npm run build          # 前端构建（tsc && vite build）
```

## 操作信封（前后端统一）

所有操作（WS 消息、SQLite 存储、快照增量）使用同一信封：

```json
{
  "documentId": "doc1",
  "actorId": "site-A",
  "seq": 3,
  "opId": "site-A:3",
  "deps": ["site-A:2", "site-B:5"],
  "payload": { "type": "insert", "nodeId": "site-A:3", "char": "x", "originLeft": "site-A:2" }
}
```

- **seq 单调**：同一 actor 的 seq 从 1 开始严格 +1 递增；
- **opId 全局去重**：`opId = ${actorId}:${seq}`，服务端 `UNIQUE(doc_id, op_id)` +
  水位判断，客户端 seen 集合 + 版本向量判断；
- **deps 因果依赖**：必含本 actor 前一操作（`seq-1`）；insert 额外依赖
  `originLeft` 元素，delete 额外依赖目标元素 `targetId`；
- 删除 payload：`{ "type": "delete", "targetId": "<元素opId>" }`，只引用元素 ID。

**pending 与释放**：依赖未到达的操作进入 pending 缓冲区；每当有操作落地，
扫描 pending 并按 **(actorId, seq) 升序** 的确定性规则释放所有依赖已齐的操作。
删除先于插入到达时同样经 pending 等待，插入到达后级联生效。重复投递、乱序、
重连重放均不会重复字符（协议测试与引擎测试均有断言）。

**收敛**：insert 位置只由 `originLeft` 与元素 ID 全序（先 actorId 字典序、再
seq 数值序）决定，与应用顺序无关。同一操作集以任意顺序应用后，各副本的
**文本、版本向量、状态哈希完全一致**。

## 确认水位（ack watermark）

服务端为每个 (文档, actor) 维护**已连续存储的最大 seq**（`watermarks` 表），
确认只能推进连续序号：

| 收到 seq | 处理 | op_ack.status |
|---|---|---|
| `seq <= watermark` | 丢弃（重连重放/重复） | `duplicate` |
| `seq == watermark+1` | 入库、水位 +1、广播 | `ok` |
| `seq > watermark+1` | 不入库，要求按序重发 | `out_of_order` |

客户端断线期间的本地操作记入离线队列，重连后按 seq 升序重发；服务端按水位
去重。前端时间线区分四种状态：**未确认 →（ack）→ 已确认**、**pending**
（等待依赖）、**去重**。

## 快照与 tombstone 压缩

快照（`snapshots` 表 + welcome 下发）：

```json
{ "documentId": "...", "version": {"A": 3, "B": 1},
  "nodes": [["A:2","b",true,null], ...], "redirects": {"A:1": null},
  "hash": "<sha256>" }
```

哈希 = `sha256(canonical(version, nodes, redirects))`，规范化串中字符以码点
数值表示，TS 与 Python 实现**逐字节一致**（跨语言对拍测试锁定同一值），
任一端导入前重算校验，损坏即拒绝。

**压缩安全条件**（`backend/doc_state.py::compact_doc`，全部满足才可压缩）：

1. 已知 actor 集合 K = 出现过服务端水位的 actor ∪ 上报过版本向量的 actor；
2. 每个 actor 的确认水位 = 其上报的连续确认序号（作者对本人操作取服务端水位）；
3. 压缩地平线 `horizon[a] = min(所有 k∈K 对 a 的确认水位)`；
4. tombstone 节点（插入 `a:sa`，删除 `b:sb`）可物理移除 ⟺
   `horizon[a] >= sa` 且所有针对它的删除 `(b,sb)` 满足 `horizon[b] >= sb`。

压缩时：低于地平线的操作从日志删除、tombstone 物理移除并记录
`redirect → 左侧最近幸存元素`（引用已压缩元素的后续插入在各副本仍落到
确定性一致的位置）、快照持久化。任一已知 actor 未上报/未越过 tombstone 时
压缩被阻止（协议测试 `test_compaction_blocked_until_all_actors_acknowledge`）。

**过期向量重连**：hello 携带向量 v 过期 ⟺ `∃a: v[a] < horizon[a]`。过期客户端
必须取得新快照（+ 快照后增量），不能重放已压缩操作；其重发的旧操作
`seq <= 水位`，服务端按 `duplicate` 去重，不会重新注入
（`test_compaction_stale_snapshot_and_no_reinjection`）。

**单活动 socket**：前端每次 connect 递增 epoch，旧 epoch 连接的任何迟到消息
（含旧 welcome/快照）一律丢弃；服务端同 actor 新连接顶替旧连接（关闭码 4000），
旧连接的断开事件也不会顶掉新连接。

**光标锚定**：光标锚定元素 ID（位于该元素之后）。目标被删除后按确定性方向
（向文档头）移动到最近可见元素之后；并发插入时位置由各副本独立解析且一致。

## 多文档原子事务

一次用户命令可以同时修改正文、标题和引用关系（可跨文档），所有子操作共享
`transactionId`（信封增加可选字段）：

```json
{ "documentId": "doc1", "actorId": "A", "seq": 7, "opId": "A:7",
  "deps": ["A:6"],
  "payload": { "type": "set_ref", "refId": "link", "targetDoc": "doc2" },
  "tx": { "id": "A#tx3", "index": 2, "count": 5 } }
```

- **成员仍是普通信封**：actor/seq/opId/deps 与确认水位机制完全不变
  （每个成员使用所在文档内的连续 seq；opId 在单文档内唯一，
  TxManager 与数据库均按 `documentId+opId` 复合键去重）。
- **原子显示**：TxManager（[tx.ts](frontend/src/crdt/tx.ts) ↔
  [tx_manager.py](backend/tx_manager.py)）在 **全部 count 个成员到达且依赖
  齐备前** 不把任何成员交给文档引擎——部分投递、断线、乱序都不暴露半完成
  状态；齐备后按 index 顺序一次性生效。服务端同样经 TxManager 路由，
  状态接口与快照永远不含半完成事务；`tx` 字段随操作持久化，
  **服务重启后重放仍走事务路径**。
- **标题与引用是确定性寄存器**：`set_title` / `set_ref` 按 (actorId, seq)
  全序 LWW，与到达顺序无关；随快照持久化并计入状态哈希。
- **依赖判定的文档隔离**：信封 deps 永远指向同一文档内的操作；
  兄弟成员按文档分组判定（回归测试：跨文档相同 opId 不得互相满足依赖）。
- **事务取消**：作者以 `commitCancel` 替代 `commit` 发送取消标记
  （`tx_cancel` payload，`tx.cancel=true`，占作者下一个连续 seq）。
  取消标记先被副本知晓时，该事务成员永久为 no-op
  （只占位推进版本向量）。取消仅在成员尚未传播时有效。
- **收敛**：不同事务之间仍按既有 RGA 规则收敛；事务内部重复、乱序、重放
  不产生额外字符。**文档集合哈希**（各文档状态哈希的组合）与 **事务哈希**
  （txId → 解析状态 + 成员 opId 列表）跨副本一致。

## 评论与建议修改

基于稳定元素 ID 与原子事务的协作审阅能力（payload：`add_comment` /
`resolve_comment` / `propose_suggestion` / `accept_suggestion` /
`reject_suggestion`，随快照持久化并计入状态哈希）：

- **评论锚点引用字符 ID 区间** `[anchorStart, anchorEnd]`（含端点）：
  正文并发插入/删除后，锚点经链表位置与 tombstone redirect 确定性解析为
  可见区间，各副本位置一致；**区间完全删除时评论保留为可解释的
  `orphaned` 状态**（含压缩后：锚点命中 redirect 表仍判定孤立）；
  显式解决 → `resolved`（派生优先级 resolved > orphaned > open）。
- **建议修改**记录锚点区间、替换文本与 `leftOf`（区间左邻，跨客户端共享的
  确定性插入锚点）。**接受建议生成普通 CRDT 事务**
  `[accept_suggestion, ...deletes, ...inserts]`：删除按元素 ID（天然幂等），
  替换文本使用共享确定性 nodeId（`accept/{suggestionId}:{i}`）——
  **重复接受、旧客户端接受、并发接受都不会重复修改正文**
  （本地守卫 + 结构幂等 + 事务去重三重保证）；**拒绝只改变建议状态**，
  不动正文。裁定状态取 accept/reject 中 (actorId, seq) 较大一方，
  平手优先 accepted，与到达顺序无关。
- **三客户端排列测试**（`frontend/test/comments.test.ts` ↔
  `backend/tests/test_comments.py` + 协议用例）：重叠建议、锚点删除、
  离线评论重放、接受与正文编辑并发、快照恢复、tombstone 压缩，以及
  固定种子（31、20260802）120 步混合轨迹以 **4 种排列**重放——
  最终文本、评论状态、建议状态、状态哈希、事务哈希全部收敛。

## 测试种子与实际结果

```bash
npm test        # 32 passed (backend) + 35 passed (frontend)
npm run build   # tsc && vite build 成功
```

- **固定种子随机轨迹收敛**（`frontend/test/convergence.test.ts`、
  `backend/tests/test_engine.py`）：种子 **7、1234、20260802**，
  每种子 3 actor × 150 步随机轨迹（插入/删除/断线分区/乱序投递），
  再以 **1 种排序 + 3 种随机排列（共 4 种 ≥ 3）** 投递给全新副本并逐条重放
  去重——文本、版本向量、哈希全部一致，pending 清零。实测通过。
- **固定种子多事务轨迹收敛**（`frontend/test/tx.test.ts`、
  `backend/tests/test_tx.py`）：种子 **11、20260802**，2 文档 × 3 actor ×
  90 步（多文档事务/单操作/删除混合），4 种排列重放——文档集合哈希与
  事务哈希全部一致。实测通过。
- **双客户端协议测试**（`backend/tests/test_protocol.py`，真实 WebSocket
  服务端 + 临时 SQLite）13 个用例：插入/删除收敛、断线重连增量补齐、
  duplicate/out_of_order/重连重放、单活动 socket 顶替（4000）、
  压缩 + 过期向量快照 + 防重注入、压缩安全条件阻止/放行、删除先于插入、
  **跨文档事务原子性（部分投递不暴露半完成状态）、事务成员重复确认、
  事务取消、服务重启（事务中途重启不暴露半状态、水位不丢）**，
  **三客户端并发接受建议（正文不重复、状态与哈希收敛）、
  评论锚点删除后各端一致 orphaned**。实测通过。
- **跨语言哈希对拍**：`canonicalString`/`canonical_string` 与
  `stateHash`/`state_hash` 在 TS 与 Python 侧断言同一期望值
  `e40dac6c…457a58`（含寄存器行），保证快照哈希跨端可验证。

## 目录结构

```
backend/
  crdt_engine.py    # Python 确定性 RGA 引擎（与前端逐行对应）
  tx_manager.py     # 多文档原子事务管理器
  database.py       # SQLite：信封(tx)/水位/向量/地平线/快照/光标
  doc_state.py      # 文档状态 + 事务路由 + 压缩安全逻辑
  main.py           # FastAPI + WS 协议
  connection_manager.py
  tests/            # pytest：引擎收敛 + 事务 + 双客户端协议
frontend/
  src/crdt/envelope.ts   # 信封(tx)、快照、sha256、规范化串
  src/crdt/rga.ts        # TS 确定性 RGA 引擎（含寄存器）
  src/crdt/tx.ts         # 多文档原子事务管理器
  src/network/websocket.ts  # 单活动 socket（epoch 守卫）
  src/network/offline.ts    # 离线队列 + 本地快照
  src/hooks/useEditor.ts    # 信封流、事务命令、评论/建议、光标锚定、四态 opLog
  src/components/           # Editor / Timeline / Toolbar / CommentsPanel（评论与建议）
  test/                     # vitest：基础算法 + 固定种子收敛 + 事务 + 评论/建议
```
