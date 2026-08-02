# CRDT 协同编辑器

离线优先、乱序容忍、幂等去重、可验证收敛的协同富文本编辑器。后端为
Python + FastAPI + WebSocket + SQLite，前端为 React + TypeScript + Vite，
协同算法为自研 **RGA（Replicated Growable Array）**。前后端共用同一套
**操作信封**、同一套 RGA 集成规则与同一套 SHA‑256 状态哈希，因此任意一组操作
无论以什么顺序送达，两端都会收敛到**相同的文本、版本向量和哈希**。未引入任何
第三方 CRDT 服务或库。

---

## 从仓库根目录启动与测试

所有命令都从仓库根目录执行。

### 安装依赖

```bash
# 后端（Python 3.11+）
pip install -r requirements.txt
# 前端（Node 18+）
cd frontend && npm install
```

或使用 `make install`（Windows 无 make 时见下方脚本）。

### 运行测试（后端 pytest + 前端 vitest）

```bash
make test
# 或跨平台脚本：
scripts/test.cmd      # Windows
bash scripts/test.sh  # macOS / Linux
```

### 前端生产构建

```bash
cd frontend && npm run build      # 等价 make build
```

### 启动开发环境

```bash
make backend      # FastAPI + WS，:8000
make frontend     # Vite dev server，:5173
# 或一键：
scripts/dev.cmd   # Windows
bash scripts/dev.sh
```

> Windows 提示：脚本优先使用 `py` 启动器，以规避 WindowsApps 的
> `python.exe` 占位符在非交互 shell 中返回 9009 的问题。

浏览器打开 `http://localhost:5173/?doc=demo`，用两个窗口打开同一 URL 即可协同。

---

## 操作信封（Operation Envelope）

前后端唯一的操作载体，定义见
[backend/envelope.py](file:///e:/gsb/gsb-00376/backend/envelope.py) 与
[frontend/src/crdt/envelope.ts](file:///e:/gsb/gsb-00376/frontend/src/crdt/envelope.ts)（逐字节对齐）：

```json
{
  "documentId": "doc",
  "actorId": "actor_ab12",
  "seq": 7,
  "opId": "actor_ab12:7",
  "deps": ["actor_ab12:6"],
  "payload": { "type": "insert", "char": "H", "originLeft": "actor_ab12:6" }
}
```

不变量（两端强制）：

| 字段 | 含义与约束 |
|------|-----------|
| `documentId` | 目标文档 |
| `actorId` | 作者副本 ID |
| `seq` | **同一 actor 单调递增**（1,2,3…），永不复用 |
| `opId` | 全局唯一，恒等于 `${actorId}:${seq}`，是**去重身份** |
| `deps` | 集成前必须先到达的前驱 opId（插入=originLeft；删除=target） |
| `payload` | `insert{char, originLeft}` 或 `delete{target}` |

关键设计：

- **元素身份即 opId。** 插入产生的 RGA 元素其 ID 就是该插入的 `opId`；删除以
  `target` 引用元素 ID，因此“删除引用元素 ID”天然成立。
- **全局去重。** RGA 与 SQLite 都以 `opId` 判重（`UNIQUE(doc_id, op_id)`），
  重复、乱序、重连重放都不会重复字符。
- **确定性释放。** `deps` 未满足的操作进入 pending 缓冲；依赖到齐后按
  `compareIds`（seq 升序，actorId 字典序兜底）确定性顺序释放。
- **删除先于插入。** 删除的 target 尚未到达时记为 orphan tombstone，目标插入
  一落地立即被标记为不可见，最终生效。

RGA 采用**树 + 前序 DFS**模型：每个元素的父节点是它的 `originLeft`，同一父节点
的兄弟按 id 降序排列，文档顺序由前序遍历确定。父链与兄弟序都是元素的固有属性，
因此遍历结果与送达顺序无关——这就是收敛性的来源。

---

## 确认水位（Confirmation Watermark）

见 [backend/document_service.py](file:///e:/gsb/gsb-00376/backend/document_service.py)
`_advance_watermark`。

- 服务端为每个 actor 维护 `confirmed_seq`：**已连续接受的最高 seq**。
- 收到操作后，只沿**连续序号**推进水位：遇到缺口（缺某个 seq）立即停止，
  绝不跳过。因此 ack 永远不会为服务端尚未真正收到的操作声称“已持久化”。
- 每条操作返回 `ack{opId, status, watermark}`，`status ∈ {applied, duplicate}`。

示例：actor A 依次收到 seq 1、3（缺 2）→ 水位停在 1；补齐 seq 2 后 → 水位跳到 3。
（见 `test_watermark_only_advances_over_contiguous_seqs`）

---

## 快照与 tombstone 压缩

- **快照**（[rga.py](file:///e:/gsb/gsb-00376/backend/rga.py) `snapshot`）序列化全部
  存活元素（含 tombstone）、**版本向量**与**可验证 SHA‑256 哈希**。每累计
  `SNAPSHOT_EVERY` 条操作自动落一份快照。
- **压缩安全条件**：一个由 actor A 在 seq s 创建的 tombstone，**仅当所有已知
  actor 的确认水位都满足 `watermark[A] >= s`** 且它不再被任何存活元素的
  `originLeft` 引用、也不被任何 pending 操作等待时，才可物理删除。这保证不会有
  任何副本仍需要该 tombstone 来定位迟到插入。
- 压缩后写新快照，并按快照的版本向量**修剪日志**（`prune_operations_covered_by_snapshot`）：
  只删除 `seq <= vv[actor]` 的日志条目。

**旧客户端携带过期向量重连**（`sync_payload`）：若客户端版本向量落后于快照
版本向量（说明它缺失的操作已被压缩、日志无法重放），服务端返回
`mode: "snapshot"` 的完整快照让其干净重置，**绝不把已压缩操作作为单条操作重新
注入**；否则返回 `mode: "incremental"` 的增量操作流。
（见 `test_stale_reconnect_gets_snapshot_not_recompacted_ops`）

---

## 前端连接与时间线

见 [frontend/src/network/websocket.ts](file:///e:/gsb/gsb-00376/frontend/src/network/websocket.ts)
与 [frontend/src/hooks/useEditor.ts](file:///e:/gsb/gsb-00376/frontend/src/hooks/useEditor.ts)。

- **单一活动 socket**：每次 `connect()` 先拆除旧 socket，并用递增的
  *generation* 标记新 socket；非当前 generation 上到达的任何消息都被丢弃。
  服务端亦为每个 actor 维护 *epoch*，旧连接的迟到消息与迟到 `close` 都不会覆盖
  已重连到新快照的客户端（见
  [backend/connection_manager.py](file:///e:/gsb/gsb-00376/backend/connection_manager.py)）。
- **时间线状态**：每条本地操作区分四态——**未确认**（已本地应用、待 ack）、
  **已确认**（收到 applied/duplicate ack）、**pending**（缺依赖，在 RGA 缓冲中）、
  **去重**（收到 duplicate ack）。UI 面板实时展示，见
  [Timeline.tsx](file:///e:/gsb/gsb-00376/frontend/src/components/Timeline.tsx)。
- **离线**：未确认操作持久化到 localStorage；重连后在 `sync` 中重放（opId 去重
  保证不重复字符）。
- **光标锚定**：光标锚定到元素 ID 而非整数偏移；目标被删后
  `resolveCursor` 确定性地移动到最近可见元素（先右后左）。

---

## 测试：种子、覆盖与实际结果

统一入口：`make test` / `scripts/test.cmd`。

### 后端 —— [backend/tests](file:///e:/gsb/gsb-00376/backend/tests)

- `test_convergence.py`：**固定种子随机轨迹**测试。对每个种子生成 40 条多 actor
  并发操作，再以因果序 + 15 个随机排列分别应用到全新副本，断言文本、版本向量、
  哈希唯一收敛；另含一个 4 操作轨迹的**全排列（4! 穷举）**收敛证明，以及显式的
  ≥3 排列（含删除先于插入的完全逆序）证明。
- `test_protocol.py`：**双客户端协议**测试，直接驱动 `DocumentService`，覆盖不同
  顺序收敛、连续水位、去重上报、快照生成、安全压缩、压缩被水位阻挡、过期向量
  重连取快照、增量同步。
- `test_transactions.py` / `test_workspace_protocol.py`：**多文档原子事务**测试，
  覆盖跨文档原子提交、部分投递隐藏半状态、两事务交叉引用、乱序+重复收敛、取消
  撤回、服务重启恢复、连续水位与去重确认。
- `test_review.py` / `test_review_protocol.py`：**评论与建议**测试（见下）。

固定种子与实际收敛结果（`build_random_trace(seed, ['A','B','C'], 40)`）：

| seed | 操作数 | 收敛文本 | 状态哈希(前12) |
|------|-------|----------|----------------|
| 1    | 40 | `higjdd` | `8b07ee4716ef` |
| 7    | 40 | `cidgieccidbijf` | `3d103c7f302c` |
| 42   | 40 | `edadhaecdcccacfibie` | `32fad4d2e486` |
| 1337 | 40 | `gjdjdajafddcgfcfdf` | `1a98b625c24e` |
| 2024 | 40 | `cbdfbjegjdhcgfieedbehj` | `1a36c1908151` |

### 评论与建议修改（Review）

在稳定元素 ID、版本向量和原子事务之上，
[backend/review.py](file:///e:/gsb/gsb-00376/backend/review.py)（+ 逐字节对齐的
[frontend/src/crdt/review.ts](file:///e:/gsb/gsb-00376/frontend/src/crdt/review.ts)）
实现评论与建议修改：

- **锚点 = 字符 ID 区间** `[anchorStart, anchorEnd]`（稳定元素 ID）。正文并发插入/
  删除后不移动锚点，而是对收敛后的正文 RGA **重新解析**为三态：`pending`（锚点
  元素尚未到达）、`anchored`（区间内仍有可见元素）、`orphaned`（区间被整体删除）。
  orphaned 保留为**可解释状态**，压缩时锚点 tombstone 被 `keep_ids` 钉住不删。
- **接受建议 = 确定性 CRDT 事务**：接受时由合成 actor `acc:<suggestionId>` 以确定
  seq 生成"删除区间内用户字符 + 插入替换文本"的普通 CRDT 操作。opId 是建议的纯
  函数，因此**重复接受、旧客户端接受、并发接受产生完全相同的 opId**，被既有
  opId 去重折叠，正文**只改一次**。**拒绝仅改状态**，不动正文；接受在并发中胜过拒绝。
- **review_hash**：对可见正文 + 评论/建议状态求 SHA‑256，**对 tombstone 压缩不变**。

评论/建议实际收敛结果（多排列 + 重复/离线批次均收敛到唯一结果）：

| 场景 | 结果 | review 哈希(前12) |
|------|------|-------------------|
| `Hello` 上接受 `ell→ELL` | `HELLo` | `b3f60f308f13` |
| 重叠建议 `ell→ELL` + `llo→XYZ` 皆接受 | `HELLXYZ` | `be4137c97dc0` |
| 评论锚 `ell` 后删除 e/l/l | `Ho`，评论 `orphaned` | `a2ebc80f3ad0` |

- `test_review.py`：**三客户端不同排列**收敛测试，覆盖重叠建议、锚点删除
  （orphaned）、离线评论、接受与正文编辑并发、重复/旧/并发接受不重复改正文、
  拒绝仅改状态、接受胜过拒绝、快照恢复、tombstone 压缩哈希不变、小规模全排列穷举。
- `test_review_protocol.py`：驱动 `ReviewService` + 真实 SQLite，覆盖去重确认、
  连续水位、重复/并发接受不双改、**服务重启恢复**、压缩保留 orphaned、增量同步。

### 前端 —— [frontend/test](file:///e:/gsb/gsb-00376/frontend/test)

同样的种子（`[1,7,42,1337,2024]`，mulberry32 PRNG）与场景，另加
**跨实现一致性断言**（`crdt.test.ts` 单文档、`workspace.test.ts` 多文档事务、
`review.test.ts` 评论/建议）：

- `"Hi"` 操作集哈希 = `43cb257ac2835a95a59d7c0173ce529239b6db7d568516591eb1777cd9758cc3`
- 5 操作轨迹（含删除先于插入的逆序排列）三种排列均收敛到
  `ZHX`，哈希 = `5d22546e60e9cc4ee09ee60fb81abd485f1d90b82f5740c6f52d609be061e890`
- Review 夹具（`Hello` 上接受 `ell→ELL`）review 哈希 =
  `b3f60f308f1300740fbfd0cfd3b7d27b2d47f5cd8cde32c43e215929a2a151c7`

这些值均由 Python 参考实现计算得出，前端断言与之逐字符相等，证明前后端 RGA、
事务不动点、评论/建议解析与 SHA‑256 完全一致。

### 实际运行结果

```
=== Backend tests (pytest) ===
52 passed
=== Frontend tests (vitest) ===
Test Files  3 passed (3)
     Tests  27 passed (27)
All tests passed.
```

前端生产构建：

```
> tsc && vite build
✓ built in ~1.7s
```

---

## 目录结构

```
requirements.txt          根依赖（含后端 + pytest）
Makefile                  统一入口：install / test / build / backend / frontend
scripts/                  Windows(.cmd) 与 Unix(.sh) 的 test / dev 脚本
backend/
  envelope.py             操作信封、reference 载荷、事务链接、元素 ID 全序
  rga.py                  RGA 引擎：pending 缓冲、tombstone、版本向量、哈希、压缩
  workspace.py            多文档事务：原子可见性不动点、文档集合/事务哈希
  database.py             SQLite：操作日志 / 快照 / 水位 / 光标 / 工作区事务
  document_service.py     权威文档服务：确认水位、快照、压缩、过期重连同步
  workspace_service.py    工作区服务：事务持久化、确认水位、重启恢复、同步
  connection_manager.py   单活动 socket（epoch）连接管理
  main.py                 FastAPI REST + WebSocket（文档 + 工作区事务）
  pytest.ini              pytest 配置（asyncio 自动模式）
  tests/                  收敛 / 协议 / 事务 / 事务协议测试
frontend/
  src/crdt/envelope.ts    信封 + reference + 事务链接（对齐 Python）
  src/crdt/rga.ts         RGA（对齐 Python）
  src/crdt/workspace.ts   多文档事务不动点（对齐 Python）
  src/crdt/sha256.ts      同步 SHA‑256（与 hashlib 一致）
  src/network/websocket.ts单活动 socket 客户端（generation）
  src/network/workspaceClient.ts 工作区 socket 客户端（generation）
  src/network/offline.ts  离线持久化（actorId / seq / 未确认操作）
  src/hooks/useEditor.ts  单文档集成层：四态时间线、光标锚定、快照重连
  src/hooks/useWorkspace.ts 工作区集成层：原子命令、取消、事务哈希
  src/components/         Editor / Toolbar / StatusPanel / WorkspacePanel
  test/crdt.test.ts       vitest：单文档收敛 + 跨实现一致性
  test/workspace.test.ts  vitest：多文档事务收敛 + 跨实现一致性
```

## WebSocket 协议摘要

单文档 `/ws/{docId}`：
客户端 → 服务端：`hello{actorId,userName,versionVector}`、`op{envelope}`、
`batch{operations}`、`cursor{anchor}`、`compact{}`、`ping{t}`。
服务端 → 客户端：`sync{mode,snapshot?,operations,versionVector,hash,watermark,epoch}`、
`op{envelope}`、`ack{opId,status,watermark}`、`cursor{actorId,userName,anchor}`、
`presence{actors}`、`compacted{...}`、`pong{t}`。

工作区 `/ws/workspace/{workspaceId}`（多文档原子事务）：
客户端 → 服务端：`hello{actorId,userName,versionVector}`、`txn{operations}`、
`txn_cancel{transactionId}`、`ping{t}`。
服务端 → 客户端：`sync{operations,cancellations,documents,references,versionVector,
documentSetHash,transactionHashes,watermark,epoch}`、`txn{operations}`、
`txn_cancelled{transactionId,documentSetHash}`、
`ack{results,watermark,transactionId,committed,transactionHash}`、
`presence{actors}`、`pong{t}`。
