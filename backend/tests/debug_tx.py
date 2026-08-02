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
eng2 = replica.get_engine("doc2")

orig_apply_resolved = RgaEngine.apply_resolved
def traced_ar(self, env, effective):
    if self.document_id == "doc2" and env["actorId"] == "B":
        before = self.version.get("B")
        orig_apply_resolved(self, env, effective)
        print(f"apply_resolved doc2 {env['opId']} eff={effective} versionB {before}->{self.version.get('B')} tx={env.get('tx',{}).get('id') if env.get('tx') else None}")
        return
    orig_apply_resolved(self, env, effective)
RgaEngine.apply_resolved = traced_ar

orig_drain = RgaEngine._drain_pending
def traced_drain(self):
    rel = orig_drain(self)
    if self.document_id == "doc2":
        b_rel = [x for x in rel if x.startswith("B:")]
        if b_rel:
            print(f"engine drain doc2 released B: {b_rel} versionB={self.version.get('B')}")
    return rel
RgaEngine._drain_pending = traced_drain

for e in order:
    replica.route(e)
