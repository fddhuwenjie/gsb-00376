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

## 测试种子与实际结果

```bash
npm test        # 13 passed (backend) + 18 passed (frontend)
npm run build   # tsc && vite build 成功
```

- **固定种子随机轨迹收敛**（`frontend/test/convergence.test.ts`、
  `backend/tests/test_engine.py`）：种子 **7、1234、20260802**，
  每种子 3 actor × 150 步随机轨迹（插入/删除/断线分区/乱序投递），
  再以 **1 种排序 + 3 种随机排列（共 4 种 ≥ 3）** 投递给全新副本并逐条重放
  去重——文本、版本向量、哈希全部一致，pending 清零。实测通过。
- **双客户端协议测试**（`backend/tests/test_protocol.py`，真实 WebSocket
  服务端 + 临时 SQLite）7 个用例：插入/删除收敛、断线重连增量补齐、
  duplicate/out_of_order/重连重放、单活动 socket 顶替（4000）、
  压缩 + 过期向量快照 + 防重注入、压缩安全条件阻止/放行、删除先于插入。
  实测 13/13 通过。
- **跨语言哈希对拍**：`canonicalString`/`canonical_string` 与
  `stateHash`/`state_hash` 在 TS 与 Python 侧断言同一期望值
  `a2356886…9e7fd4`，保证快照哈希跨端可验证。

## 目录结构

```
backend/
  crdt_engine.py    # Python 确定性 RGA 引擎（与前端逐行对应）
  database.py       # SQLite：信封/水位/向量/地平线/快照/光标
  doc_state.py      # 文档状态 + 压缩安全逻辑
  main.py           # FastAPI + WS 协议
  connection_manager.py
  tests/            # pytest：引擎收敛 + 双客户端协议
frontend/
  src/crdt/envelope.ts   # 信封、快照、sha256、规范化串
  src/crdt/rga.ts        # TS 确定性 RGA 引擎
  src/network/websocket.ts  # 单活动 socket（epoch 守卫）
  src/network/offline.ts    # 离线队列 + 本地快照
  src/hooks/useEditor.ts    # 信封流、光标锚定、四态 opLog
  src/components/           # Editor / Timeline（四态时间线）/ Toolbar
  test/                     # vitest：基础算法 + 固定种子收敛
```
