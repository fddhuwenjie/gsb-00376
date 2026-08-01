export type NodeId = [string, number];

export interface CRDTNode {
  id: NodeId;
  char: string;
  visible: boolean;
  leftId: NodeId | null;
  rightId: NodeId | null;
}

export interface Operation {
  opType: 'insert' | 'delete';
  siteId: string;
  clock: number;
  nodeId: string;
  char?: string;
  visible?: boolean;
  leftId?: string | null;
  rightId?: string | null;
  position?: number;
  timestamp?: string;
}

export interface CursorInfo {
  siteId: string;
  userName: string;
  cursorPosition: number;
  selectionStart?: number;
  selectionEnd?: number;
  timestamp?: string;
}

export function nodeIdToString(id: NodeId): string {
  return `${id[0]}:${id[1]}`;
}

export function stringToNodeId(s: string): NodeId {
  const [siteId, clockStr] = s.split(':');
  return [siteId, parseInt(clockStr, 10)];
}

export function compareNodeIds(a: NodeId, b: NodeId): number {
  if (a[0] < b[0]) return -1;
  if (a[0] > b[0]) return 1;
  return a[1] - b[1];
}

export class RGA {
  private nodes: Map<string, CRDTNode> = new Map();
  private head: NodeId | null = null;
  private tail: NodeId | null = null;
  private siteId: string;
  private clock: number = 0;
  private idSet: Set<string> = new Set();

  constructor(siteId: string) {
    this.siteId = siteId;
  }

  getSiteId(): string {
    return this.siteId;
  }

  getClock(): number {
    return this.clock;
  }

  setClock(clock: number): void {
    if (clock > this.clock) {
      this.clock = clock;
    }
  }

  getHead(): NodeId | null {
    return this.head;
  }

  getTail(): NodeId | null {
    return this.tail;
  }

  getNode(id: NodeId): CRDTNode | undefined {
    return this.nodes.get(nodeIdToString(id));
  }

  hasNode(id: NodeId): boolean {
    return this.idSet.has(nodeIdToString(id));
  }

  generateNodeId(): NodeId {
    this.clock++;
    return [this.siteId, this.clock];
  }

  localInsert(char: string, position: number): Operation {
    const nodeId = this.generateNodeId();
    const nodeIdStr = nodeIdToString(nodeId);

    let leftId: NodeId | null = null;
    let rightId: NodeId | null = null;

    if (position === 0) {
      rightId = this.head;
    } else {
      const visibleNodes = this.getVisibleNodes();
      if (position > visibleNodes.length) {
        leftId = this.tail;
      } else {
        const refNode = visibleNodes[position - 1];
        leftId = refNode.id;
        rightId = refNode.rightId;
      }
    }

    const node: CRDTNode = {
      id: nodeId,
      char,
      visible: true,
      leftId,
      rightId
    };

    this.insertNode(node);

    return {
      opType: 'insert',
      siteId: this.siteId,
      clock: nodeId[1],
      nodeId: nodeIdStr,
      char,
      visible: true,
      leftId: leftId ? nodeIdToString(leftId) : null,
      rightId: rightId ? nodeIdToString(rightId) : null,
      position
    };
  }

  localInsertRange(text: string, position: number): Operation[] {
    const ops: Operation[] = [];
    let currentPos = position;
    for (let i = 0; i < text.length; i++) {
      const op = this.localInsert(text[i], currentPos);
      ops.push(op);
      currentPos++;
    }
    return ops;
  }

  localDelete(position: number): Operation | null {
    const visibleNodes = this.getVisibleNodes();
    if (position < 0 || position >= visibleNodes.length) {
      return null;
    }

    const node = visibleNodes[position];
    const nodeIdStr = nodeIdToString(node.id);

    node.visible = false;

    return {
      opType: 'delete',
      siteId: this.siteId,
      clock: this.generateNodeId()[1],
      nodeId: nodeIdStr,
      char: node.char,
      visible: false,
      position
    };
  }

  localDeleteRange(start: number, end: number): Operation[] {
    const ops: Operation[] = [];
    for (let i = end - 1; i >= start; i--) {
      const op = this.localDelete(i);
      if (op) {
        ops.push(op);
      }
    }
    return ops;
  }

  remoteInsert(op: Operation): void {
    const nodeId = stringToNodeId(op.nodeId);
    const nodeIdStr = op.nodeId;

    if (this.idSet.has(nodeIdStr)) {
      return;
    }

    const leftId = op.leftId ? stringToNodeId(op.leftId) : null;
    const rightId = op.rightId ? stringToNodeId(op.rightId) : null;

    const node: CRDTNode = {
      id: nodeId,
      char: op.char || '',
      visible: op.visible !== false,
      leftId,
      rightId
    };

    this.insertNode(node);

    if (nodeId[1] > this.clock && nodeId[0] === this.siteId) {
      this.clock = nodeId[1];
    }
  }

  remoteDelete(op: Operation): void {
    const nodeId = stringToNodeId(op.nodeId);
    const node = this.nodes.get(nodeIdToString(nodeId));
    if (node) {
      node.visible = false;
    }
  }

  applyRemoteOp(op: Operation): void {
    if (op.opType === 'insert') {
      this.remoteInsert(op);
    } else if (op.opType === 'delete') {
      this.remoteDelete(op);
    }
  }

  private insertNode(node: CRDTNode): void {
    const nodeIdStr = nodeIdToString(node.id);
    if (this.idSet.has(nodeIdStr)) {
      return;
    }

    this.nodes.set(nodeIdStr, node);
    this.idSet.add(nodeIdStr);

    const leftNode = node.leftId ? this.nodes.get(nodeIdToString(node.leftId)) ?? null : null;
    const rightNode = node.rightId ? this.nodes.get(nodeIdToString(node.rightId)) ?? null : null;

    let insertAfter: CRDTNode | null = leftNode;
    let insertBefore: CRDTNode | null = rightNode;

    if (leftNode && rightNode) {
      let current: CRDTNode | null = leftNode.rightId ? this.nodes.get(nodeIdToString(leftNode.rightId)) ?? null : null;
      while (current && current !== rightNode) {
        if (compareNodeIds(current.id, node.id) < 0) {
          insertAfter = current;
          current = current.rightId ? this.nodes.get(nodeIdToString(current.rightId)) ?? null : null;
        } else {
          insertBefore = current;
          break;
        }
      }
    }

    if (insertAfter) {
      insertAfter.rightId = node.id;
      node.leftId = insertAfter.id;
    } else {
      this.head = node.id;
      node.leftId = null;
    }

    if (insertBefore) {
      insertBefore.leftId = node.id;
      node.rightId = insertBefore.id;
    } else {
      this.tail = node.id;
      node.rightId = null;
    }
  }

  getVisibleNodes(): CRDTNode[] {
    const result: CRDTNode[] = [];
    let current = this.head;
    while (current) {
      const node = this.nodes.get(nodeIdToString(current));
      if (!node) break;
      if (node.visible) {
        result.push(node);
      }
      current = node.rightId;
    }
    return result;
  }

  getAllNodes(): CRDTNode[] {
    const result: CRDTNode[] = [];
    let current = this.head;
    while (current) {
      const node = this.nodes.get(nodeIdToString(current));
      if (!node) break;
      result.push(node);
      current = node.rightId;
    }
    return result;
  }

  getText(): string {
    return this.getVisibleNodes().map(n => n.char).join('');
  }

  getLength(): number {
    return this.getVisibleNodes().length;
  }

  getPositionFromNodeId(nodeId: NodeId): number {
    const visibleNodes = this.getVisibleNodes();
    const targetIdStr = nodeIdToString(nodeId);
    for (let i = 0; i < visibleNodes.length; i++) {
      if (nodeIdToString(visibleNodes[i].id) === targetIdStr) {
        return i;
      }
    }
    return -1;
  }

  getNodeAtPosition(position: number): CRDTNode | null {
    const visibleNodes = this.getVisibleNodes();
    if (position < 0 || position >= visibleNodes.length) {
      return null;
    }
    return visibleNodes[position];
  }

  clone(): RGA {
    const newRga = new RGA(this.siteId);
    newRga.clock = this.clock;
    newRga.head = this.head;
    newRga.tail = this.tail;
    this.nodes.forEach((node, key) => {
      newRga.nodes.set(key, { ...node });
    });
    newRga.idSet = new Set(this.idSet);
    return newRga;
  }
}
