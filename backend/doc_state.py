"""
服务端文档状态：内存中的权威 RGA 引擎 + 快照与 tombstone 压缩。

压缩安全条件（全部满足才可压缩某 tombstone）：
1. 设已知 actor 集合 K = 出现过水印的 actor ∪ 上报过版本向量的 actor；
2. 每个 actor 的确认水位 = 其连续确认序号（客户端上报的版本向量，
   作者本人对其自身操作的水印取服务端存储水位）；
3. 对作者 a 的压缩地平线 horizon[a] = min(所有 k∈K 对 a 的确认水位)；
4. tombstone 节点 n（插入 a:sa，删除 b:sb）可物理移除 ⟺
   horizon[a] >= sa 且所有针对 n 的删除 (b,sb) 满足 horizon[b] >= sb。

过期向量检测：客户端 hello 携带向量 v 过期 ⟺ ∃a: v[a] < horizon[a]。
过期客户端必须取得新快照，不能把已压缩操作重新注入（其 seq <= 水位，
  服务端按 duplicate 去重）。
"""

from __future__ import annotations

from typing import Optional

from crdt_engine import RgaEngine
from tx_manager import TxManager
from database import (
    get_all_operations,
    get_all_watermarks,
    get_actor_vectors,
    get_horizon,
    set_horizon,
    get_latest_snapshot,
    save_snapshot,
    delete_operations_below,
)


class DocState:
    def __init__(self, doc_id: str):
        self.doc_id = doc_id
        self.engine = RgaEngine("server", doc_id)


_states: dict[str, DocState] = {}


def _missing_engine(doc_id: str) -> RgaEngine:
    raise KeyError(f"doc state not loaded: {doc_id}")


# 服务端全局事务管理器：事务成员在解析前不进入任何文档引擎，
# 保证快照/状态接口永远不暴露半完成事务。
txm = TxManager("server", _missing_engine)


async def get_state(doc_id: str) -> DocState:
    state = _states.get(doc_id)
    if state is None:
        state = DocState(doc_id)
        _states[doc_id] = state
        txm.engines[doc_id] = state.engine
        # 重启恢复：操作日志经 TxManager 重放，未解析事务不会进入引擎
        ops = await get_all_operations(doc_id)
        for env in ops:
            txm.route(env)
    return state


async def route_op(doc_id: str, env: dict):
    """新确认的操作路由到引擎（事务成员可能被缓冲）。调用前确保文档已加载。"""
    await get_state(env["documentId"])
    return txm.route(env)


def reset_states():
    global txm
    _states.clear()
    txm = TxManager("server", _missing_engine)


def is_stale(vector: dict, horizon: dict) -> bool:
    """客户端向量是否过期（低于压缩地平线，缺失已压缩操作）。"""
    for actor, seq in horizon.items():
        if int(vector.get(actor, 0)) < seq:
            return True
    return False


async def compact_doc(doc_id: str) -> dict:
    """执行一次压缩：返回报告 {horizon, removedOps, removedTombstones, snapshot}。"""
    state = await get_state(doc_id)
    engine = state.engine

    watermarks = await get_all_watermarks(doc_id)
    vectors = await get_actor_vectors(doc_id)
    old_horizon = await get_horizon(doc_id)

    known_actors = set(watermarks) | set(vectors)
    # 作者本人对其自身操作的确认水位 = 服务端存储水位
    reports: dict[str, dict] = {}
    for actor in known_actors:
        rep = dict(vectors.get(actor, {}))
        if actor in watermarks:
            rep[actor] = max(int(rep.get(actor, 0)), watermarks[actor])
        reports[actor] = rep

    authors = set(watermarks) | set(old_horizon)
    horizon: dict[str, int] = {}
    for author in authors:
        if reports:
            h = min(int(rep.get(author, 0)) for rep in reports.values())
        else:
            h = 0
        h = min(h, watermarks.get(author, 0))
        horizon[author] = max(h, int(old_horizon.get(author, 0)))

    # 找出所有删除操作的目标与 (author, seq)
    ops = await get_all_operations(doc_id)
    deletes_by_target: dict[str, list[tuple[str, int]]] = {}
    for env in ops:
        if env["payload"]["type"] == "delete":
            deletes_by_target.setdefault(env["payload"]["targetId"], []).append(
                (env["actorId"], env["seq"])
            )

    from crdt_engine import parse_op_id

    removable: list[str] = []
    for node in engine.get_all_nodes():
        if node["visible"]:
            continue
        author, sa = parse_op_id(node["id"])
        if horizon.get(author, 0) < sa:
            continue
        if all(horizon.get(b, 0) >= sb for b, sb in deletes_by_target.get(node["id"], [])):
            removable.append(node["id"])

    removed_ops = await delete_operations_below(doc_id, horizon)
    if removable:
        engine.remove_tombstones(removable)
    if any(horizon.get(a, 0) > int(old_horizon.get(a, 0)) for a in horizon) or removable:
        await set_horizon(doc_id, horizon)
        snapshot = engine.export_snapshot()
        await save_snapshot(doc_id, snapshot)
    else:
        snapshot = await get_latest_snapshot(doc_id)

    return {
        "docId": doc_id,
        "horizon": horizon,
        "removedOps": removed_ops,
        "removedTombstones": removable,
        "snapshot": snapshot,
        "text": engine.get_text(),
        "hash": engine.get_state_hash(),
    }
