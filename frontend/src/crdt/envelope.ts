/**
 * 统一操作信封（前后端共用格式）：
 * { documentId, actorId, seq, opId, deps, payload }
 *
 * 不变量：
 * - 同一 actor 的 seq 严格单调递增（从 1 开始，步长 1）
 * - opId = `${actorId}:${seq}`，全局唯一，用于去重
 * - deps 为因果依赖的 opId 列表：必含本 actor 前一个操作（seq-1），
 *   insert 额外依赖 originLeft 元素，delete 额外依赖目标元素
 */

export type Payload =
  | { type: 'insert'; nodeId: string; char: string; originLeft: string | null }
  | { type: 'delete'; targetId: string }
  | { type: 'set_title'; title: string }
  | { type: 'set_ref'; refId: string; targetDoc: string | null }
  | { type: 'tx_cancel'; txId: string }
  | { type: 'add_comment'; commentId: string; anchorStart: string | null; anchorEnd: string | null; text: string }
  | { type: 'resolve_comment'; commentId: string }
  | { type: 'propose_suggestion'; suggestionId: string; anchorStart: string | null; anchorEnd: string | null; leftOf: string | null; replacement: string }
  | { type: 'accept_suggestion'; suggestionId: string }
  | { type: 'reject_suggestion'; suggestionId: string };

/**
 * 事务信息：同一事务的所有子操作共享 id。
 * - index/count：成员序号与成员总数（cancel 标记不占 index，cancel=true）
 * - 成员在全部到达且依赖齐备前不得生效（原子显示）
 */
export interface TxInfo {
  id: string;
  index: number;
  count: number;
  cancel?: boolean;
}

export interface OpEnvelope {
  documentId: string;
  actorId: string;
  seq: number;
  opId: string;
  deps: string[];
  payload: Payload;
  tx?: TxInfo | null;
}

/** 寄存器值：[value, actorId, seq]，LWW 按 (actorId, seq) 全序 */
export type RegisterEntry = [string | null, string, number];

/** 评论持久化条目：commentId → [anchorStart, anchorEnd, text, authorId, resolvedByActor|'', resolvedBySeq] */
export type CommentEntry = [string | null, string | null, string, string, string, number];

/** 建议持久化条目：suggestionId → [anchorStart, anchorEnd, leftOf, replacement, authorId, statusByActor, statusBySeq, status] */
export type SuggestionEntry = [string | null, string | null, string | null, string, string, string, number, string];

export interface Snapshot {
  documentId: string;
  /** 版本向量：actor -> 已连续应用的最大 seq */
  version: Record<string, number>;
  /** 链表顺序的节点 [id, char, visible, originLeft] */
  nodes: Array<[string, string, boolean, string | null]>;
  /** 已压缩 tombstone → 左侧最近幸存元素（可能为 null） */
  redirects: Record<string, string | null>;
  /** 文档级寄存器（标题、引用等），key → RegisterEntry */
  registers: Record<string, RegisterEntry>;
  /** 评论锚点与状态（orphaned 为派生态，不入快照） */
  comments: Record<string, CommentEntry>;
  /** 建议锚点、替换文本与裁定状态 */
  suggestions: Record<string, SuggestionEntry>;
  /** sha256(canonical(...))，可被任一端重算验证 */
  hash: string;
}

export function makeOpId(actorId: string, seq: number): string {
  return `${actorId}:${seq}`;
}

export function parseOpId(opId: string): [string, number] {
  const idx = opId.lastIndexOf(':');
  return [opId.slice(0, idx), parseInt(opId.slice(idx + 1), 10)];
}

/** 元素/操作 ID 的确定性全序：先 actorId 字典序，再 seq 数值序 */
export function compareIds(a: string, b: string): number {
  const [actorA, seqA] = parseOpId(a);
  const [actorB, seqB] = parseOpId(b);
  if (actorA < actorB) return -1;
  if (actorA > actorB) return 1;
  return seqA - seqB;
}

/**
 * 规范化串：版本向量 + 节点表 + redirect 表 + 寄存器表。
 * 字符以 UTF-16 code unit 数值表示，保证 TS 与 Python 逐字节一致。
 */
function encodeText(s: string | null): string {
  return s === null ? '' : [...s].map((c) => c.charCodeAt(0)).join('.');
}

export function canonicalString(
  version: Record<string, number>,
  nodes: Array<[string, string, boolean, string | null]>,
  redirects: Record<string, string | null> = {},
  registers: Record<string, RegisterEntry> = {},
  comments: Record<string, CommentEntry> = {},
  suggestions: Record<string, SuggestionEntry> = {}
): string {
  const vvPart = Object.keys(version)
    .sort()
    .map((a) => `${a}:${version[a]}`)
    .join(',');
  const nodesPart = nodes
    .map(([id, char, visible, originLeft]) =>
      `${id},${char.length > 0 ? char.charCodeAt(0) : ''},${visible ? 1 : 0},${originLeft ?? ''}`
    )
    .join(';');
  const redirectPart = Object.keys(redirects)
    .sort()
    .map((k) => `${k}>${redirects[k] ?? ''}`)
    .join(',');
  const registerPart = Object.keys(registers)
    .sort()
    .map((k) => {
      const [value, actor, seq] = registers[k];
      return `${k}>${encodeText(value)}@${actor}:${seq}`;
    })
    .join(',');
  const commentPart = Object.keys(comments)
    .sort()
    .map((k) => {
      const [anchorStart, anchorEnd, text, author, resActor, resSeq] = comments[k];
      return `${k}>${anchorStart ?? ''},${anchorEnd ?? ''},${encodeText(text)},${author},${resActor}:${resSeq}`;
    })
    .join(',');
  const suggestionPart = Object.keys(suggestions)
    .sort()
    .map((k) => {
      const [anchorStart, anchorEnd, leftOf, replacement, author, stActor, stSeq, status] = suggestions[k];
      return `${k}>${anchorStart ?? ''},${anchorEnd ?? ''},${leftOf ?? ''},${encodeText(replacement)},${author},${stActor}:${stSeq},${status}`;
    })
    .join(',');
  return `${vvPart}\n${nodesPart}\n${redirectPart}\n${registerPart}\n${commentPart}\n${suggestionPart}`;
}

export function stateHash(
  version: Record<string, number>,
  nodes: Array<[string, string, boolean, string | null]>,
  redirects: Record<string, string | null> = {},
  registers: Record<string, RegisterEntry> = {},
  comments: Record<string, CommentEntry> = {},
  suggestions: Record<string, SuggestionEntry> = {}
): string {
  return sha256Hex(canonicalString(version, nodes, redirects, registers, comments, suggestions));
}

// ---------------------------------------------------------------------------
// sha256（同步实现，与 Python hashlib.sha256 对 UTF-8 输入结果一致）
// ---------------------------------------------------------------------------

const K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
];

export function sha256Hex(message: string): string {
  const data = new TextEncoder().encode(message);
  const bitLen = data.length * 8;
  const paddedLen = (((data.length + 8) >> 6) + 1) << 6;
  const buf = new Uint8Array(paddedLen);
  buf.set(data);
  buf[data.length] = 0x80;
  const view = new DataView(buf.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000));
  view.setUint32(paddedLen - 4, bitLen >>> 0);

  let h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a;
  let h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19;

  const w = new Uint32Array(64);
  for (let block = 0; block < paddedLen; block += 64) {
    for (let t = 0; t < 16; t++) w[t] = view.getUint32(block + t * 4);
    for (let t = 16; t < 64; t++) {
      const s0 = (rotr(w[t - 15], 7) ^ rotr(w[t - 15], 18) ^ (w[t - 15] >>> 3)) >>> 0;
      const s1 = (rotr(w[t - 2], 17) ^ rotr(w[t - 2], 19) ^ (w[t - 2] >>> 10)) >>> 0;
      w[t] = (w[t - 16] + s0 + w[t - 7] + s1) >>> 0;
    }
    let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7;
    for (let t = 0; t < 64; t++) {
      const S1 = (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) >>> 0;
      const ch = ((e & f) ^ (~e & g)) >>> 0;
      const t1 = (h + S1 + ch + K[t] + w[t]) >>> 0;
      const S0 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) >>> 0;
      const maj = ((a & b) ^ (a & c) ^ (b & c)) >>> 0;
      const t2 = (S0 + maj) >>> 0;
      h = g; g = f; f = e; e = (d + t1) >>> 0;
      d = c; c = b; b = a; a = (t1 + t2) >>> 0;
    }
    h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0;
  }
  return [h0, h1, h2, h3, h4, h5, h6, h7]
    .map((x) => x.toString(16).padStart(8, '0'))
    .join('');
}

function rotr(x: number, n: number): number {
  return ((x >>> n) | (x << (32 - n))) >>> 0;
}
