import os, random, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import crdt_engine
from crdt_engine import RgaEngine
from tx_manager import TxManager

CHARS = "abcXYZ01"

def make_mgr(actor):
    return TxManager(actor, lambda d: RgaEngine(actor, d))

seed = 11
rand = random.Random(seed)
actors = ["A", "B", "C"]
docs = ["doc1", "doc2"]
mgrs = {a: make_mgr(a) for a in actors}
delivered = {a: set() for a in actors}
all_envs = []

for step in range(90):
    actor = actors[rand.randrange(3)]
    mgr = mgrs[actor]
    undelivered = [e for e in all_envs if e["actorId"] != actor and f"{e['documentId']}/{e['opId']}" not in delivered[actor]]
    rand.shuffle(undelivered)
    for e in undelivered[: rand.randrange(3)]:
        mgr.route(e)
        delivered[actor].add(f"{e['documentId']}/{e['opId']}")
    doc = docs[rand.randrange(2)]
    engine = mgr.get_engine(doc)
    length = len(engine.get_visible_nodes())
    roll = rand.random()
    new_envs = []
    if roll < 0.35:
        tx = mgr.begin_tx()
        tx.insert(doc, CHARS[rand.randrange(len(CHARS))], length)
        tx.set_title(doc, f"T{step}")
        tx.set_ref(doc, f"r{step % 3}", docs[1 - docs.index(doc)])
        new_envs = mgr.commit_local(tx)
    elif roll < 0.5 and length > 0:
        tx = mgr.begin_tx()
        pos = rand.randrange(length)
        tx.delete_range(doc, pos, pos + 1)
        tx.insert(docs[1 - docs.index(doc)], CHARS[rand.randrange(len(CHARS))], 0)
        new_envs = mgr.commit_local(tx)
    elif roll < 0.8:
        new_envs = [engine.local_insert(CHARS[rand.randrange(len(CHARS))], rand.randrange(length + 1))]
    elif length > 0:
        op = engine.local_delete(rand.randrange(length))
        new_envs = [op] if op else []
    for e in new_envs:
        delivered[actor].add(f"{e['documentId']}/{e['opId']}")
        all_envs.append(e)

perms = [sorted(all_envs, key=lambda e: (e["documentId"], e["actorId"], e["seq"]))]
for _ in range(3):
    shuffled = list(all_envs)
    rand.shuffle(shuffled)
    perms.append(shuffled)

order = perms[1]
replica = make_mgr("R")

orig_ready = TxManager._all_members_deps_ready
def traced_ready(self, rec):
    result = orig_ready(self, rec)
    if rec.id == "B#tx1" and result:
        print(f"depsReady TRUE for B#tx1")
        sibling_ids = {e["opId"] for e in rec.members.values()}
        for env in rec.members.values():
            engine = self.get_engine(env["documentId"])
            for d in env["deps"]:
                print(f"  {env['opId']} dep {d}: engine(doc={env['documentId']}).has={engine.has(d)} "
                      f"(seen={d in engine.seen}, version={engine.version}), sibling={d in sibling_ids}")
    return result
TxManager._all_members_deps_ready = traced_ready

for e in order:
    replica.route(e)
    if replica.txs.get("B#tx1") and replica.txs["B#tx1"].resolved:
        print("B#tx1 resolved as", replica.txs["B#tx1"].resolved)
        break
TxManager._all_members_deps_ready = orig_ready
