/**
 * Multi-document atomic transactions — TypeScript mirror of backend/workspace.py.
 *
 * A Workspace holds several documents (RGA each) plus cross-document reference
 * relations.  A user command groups its sub-operations into one transaction
 * that shares a transactionId and lists all member opIds (txnMembers).
 *
 * Committed state is a pure fixpoint over the received op set + cancellation
 * set: a transaction commits only when all members are present, it is not
 * cancelled, and every external dep is committed.  Only committed ops feed the
 * RGAs, so a client holding a partial transaction shows NONE of it — never a
 * half-finished state.  Being a set-based fixpoint, order/duplicate/replay and
 * restart cannot change the result.
 *
 * MUST stay behaviourally identical to the Python reference (same document-set
 * and transaction hashes).
 */

import { Envelope } from './envelope';
import { RGA } from './rga';
import { sha256Hex } from './sha256';

const encoder = new TextEncoder();

function hashOf(parts: string): string {
  return sha256Hex(encoder.encode(parts));
}

function canonicalPayload(env: Envelope): string {
  const p = env.payload;
  if (p.type === 'insert') return `insert:${p.char}:${p.originLeft || ''}`;
  if (p.type === 'delete') return `delete:${p.target}`;
  if (p.type === 'reference')
    return `reference:${p.targetDocument}:${p.targetAnchor || ''}:${p.label}`;
  return '';
}

export interface ReferenceView {
  opId: string;
  sourceDocument: string;
  targetDocument: string;
  targetAnchor: string | null;
  label: string;
}

export class Workspace {
  private ops = new Map<string, Envelope>();
  private cancelled = new Set<string>();

  private docs = new Map<string, RGA>();
  private refs = new Map<string, Envelope>();
  private committedTxns = new Set<string>();
  private committedOps = new Set<string>();
  private dirty = true;

  add(env: Envelope): boolean {
    if (this.ops.has(env.opId)) return false;
    this.ops.set(env.opId, env);
    this.dirty = true;
    return true;
  }

  cancel(transactionId: string): boolean {
    if (this.cancelled.has(transactionId)) return false;
    this.cancelled.add(transactionId);
    this.dirty = true;
    return true;
  }

  hasOp(opId: string): boolean {
    return this.ops.has(opId);
  }

  isCancelled(transactionId: string): boolean {
    return this.cancelled.has(transactionId);
  }

  private transactions(): Map<string, Envelope[]> {
    const txns = new Map<string, Envelope[]>();
    this.ops.forEach((env) => {
      if (env.transactionId) {
        const arr = txns.get(env.transactionId) || [];
        arr.push(env);
        txns.set(env.transactionId, arr);
      }
    });
    return txns;
  }

  private membersDeclared(ops: Envelope[]): Set<string> {
    const members = new Set<string>();
    for (const e of ops) {
      (e.txnMembers || []).forEach((m) => members.add(m));
      members.add(e.opId);
    }
    return members;
  }

  private recompute(): void {
    if (!this.dirty) return;

    const txns = this.transactions();
    const received = new Set(this.ops.keys());

    const completeTxns = new Map<string, Set<string>>();
    const txnExternalDeps = new Map<string, Set<string>>();
    txns.forEach((ops, txid) => {
      if (this.cancelled.has(txid)) return;
      const members = this.membersDeclared(ops);
      let allPresent = true;
      members.forEach((m) => {
        if (!received.has(m)) allPresent = false;
      });
      if (!allPresent) return; // partial delivery
      completeTxns.set(txid, members);
      const ext = new Set<string>();
      members.forEach((m) => {
        const env = this.ops.get(m);
        if (!env) return;
        for (const d of env.deps) if (d && !members.has(d)) ext.add(d);
      });
      txnExternalDeps.set(txid, ext);
    });

    const committedOps = new Set<string>();
    const committedTxns = new Set<string>();
    const memberOf = new Map<string, string>();
    completeTxns.forEach((ms, txid) => ms.forEach((m) => memberOf.set(m, txid)));

    let changed = true;
    while (changed) {
      changed = false;
      completeTxns.forEach((members, txid) => {
        if (committedTxns.has(txid)) return;
        const ext = txnExternalDeps.get(txid) || new Set<string>();
        let ok = true;
        ext.forEach((d) => {
          if (!committedOps.has(d)) ok = false;
        });
        if (ok) {
          committedTxns.add(txid);
          members.forEach((m) => committedOps.add(m));
          changed = true;
        }
      });
      this.ops.forEach((env, opId) => {
        if (committedOps.has(opId) || memberOf.has(opId)) return;
        if (env.transactionId) return;
        let ok = true;
        for (const d of env.deps) if (d && !committedOps.has(d)) ok = false;
        if (ok) {
          committedOps.add(opId);
          changed = true;
        }
      });
    }

    const docs = new Map<string, RGA>();
    const refs = new Map<string, Envelope>();
    for (const opId of Array.from(committedOps).sort()) {
      const env = this.ops.get(opId)!;
      if (env.payload.type === 'reference') {
        refs.set(opId, env);
      } else {
        let rga = docs.get(env.documentId);
        if (!rga) {
          rga = new RGA();
          docs.set(env.documentId, rga);
        }
        rga.apply(env);
      }
    }

    this.docs = docs;
    this.refs = refs;
    this.committedTxns = committedTxns;
    this.committedOps = committedOps;
    this.dirty = false;
  }

  documentIds(): string[] {
    this.recompute();
    return Array.from(this.docs.keys()).sort();
  }

  documentText(documentId: string): string {
    this.recompute();
    const rga = this.docs.get(documentId);
    return rga ? rga.text() : '';
  }

  documentTexts(): Record<string, string> {
    this.recompute();
    const out: Record<string, string> = {};
    for (const id of Array.from(this.docs.keys()).sort()) {
      out[id] = this.docs.get(id)!.text();
    }
    return out;
  }

  references(): ReferenceView[] {
    this.recompute();
    return Array.from(this.refs.keys())
      .sort()
      .map((opId) => {
        const env = this.refs.get(opId)!;
        const p = env.payload as any;
        return {
          opId,
          sourceDocument: env.documentId,
          targetDocument: p.targetDocument,
          targetAnchor: p.targetAnchor || null,
          label: p.label || '',
        };
      });
  }

  committedTransactions(): Set<string> {
    this.recompute();
    return new Set(this.committedTxns);
  }

  isCommitted(opId: string): boolean {
    this.recompute();
    return this.committedOps.has(opId);
  }

  pendingTransactions(): string[] {
    this.recompute();
    const result: string[] = [];
    this.transactions().forEach((_ops, txid) => {
      if (!this.committedTxns.has(txid) && !this.cancelled.has(txid)) {
        result.push(txid);
      }
    });
    return result.sort();
  }

  versionVector(): Record<string, number> {
    const vv: Record<string, number> = {};
    this.ops.forEach((env) => {
      if (env.seq > (vv[env.actorId] || 0)) vv[env.actorId] = env.seq;
    });
    return vv;
  }

  documentSetHash(): string {
    this.recompute();
    let parts = '';
    for (const docId of Array.from(this.docs.keys()).sort()) {
      parts += `doc:${docId}=${this.docs.get(docId)!.stateHash()}\n`;
    }
    for (const opId of Array.from(this.refs.keys()).sort()) {
      const env = this.refs.get(opId)!;
      const p = env.payload as any;
      parts += `ref:${opId}->${p.targetDocument || ''}@${p.targetAnchor || ''}\n`;
    }
    return hashOf(parts);
  }

  transactionHash(transactionId: string): string | null {
    this.recompute();
    if (!this.committedTxns.has(transactionId)) return null;
    const members = Array.from(this.ops.keys())
      .filter((opId) => this.ops.get(opId)!.transactionId === transactionId)
      .sort();
    let parts = transactionId;
    for (const opId of members) {
      const env = this.ops.get(opId)!;
      parts += `|${opId}:${env.documentId}:${canonicalPayload(env)}`;
    }
    return hashOf(parts);
  }

  allTransactionHashes(): Record<string, string> {
    this.recompute();
    const out: Record<string, string> = {};
    for (const txid of Array.from(this.committedTxns).sort()) {
      out[txid] = this.transactionHash(txid) || '';
    }
    return out;
  }
}
