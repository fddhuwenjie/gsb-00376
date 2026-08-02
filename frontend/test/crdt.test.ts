import { describe, it, expect } from 'vitest';
import { RGA } from '../src/crdt/rga';

describe('CRDT RGA 基础算法', () => {
  it('两个客户端同时在文档头插入字符后收敛', () => {
    const rga1 = new RGA('site-A', 'doc');
    const rga2 = new RGA('site-B', 'doc');

    const opA = rga1.localInsert('A', 0);
    const opB = rga2.localInsert('B', 0);

    rga1.applyRemote(opB);
    rga2.applyRemote(opA);

    expect(rga1.getText()).toBe(rga2.getText());
    expect(rga1.getText()).toContain('A');
    expect(rga1.getText()).toContain('B');
    expect(rga1.getStateHash()).toBe(rga2.getStateHash());
  });

  it('删除某段文字后立即在删除位置插入新字', () => {
    const rga = new RGA('site-A', 'doc');
    rga.localInsertRange('Hello', 0);
    expect(rga.getText()).toBe('Hello');

    rga.localDelete(1);
    expect(rga.getText()).toBe('Hllo');

    rga.localInsert('X', 1);
    expect(rga.getText()).toBe('HXllo');
  });

  it('离线编辑后同步合并', () => {
    const server = new RGA('server', 'doc');
    const client = new RGA('client', 'doc');

    const initOps = server.localInsertRange('Init', 0);
    initOps.forEach((op) => client.applyRemote(op));
    expect(client.getText()).toBe('Init');

    // 客户端离线追加
    const offlineOps = client.localInsertRange('ial', 4);
    // 服务端同时编辑
    const serverOp = server.localInsert('X', 3);

    // 重连合并
    offlineOps.forEach((op) => server.applyRemote(op));
    client.applyRemote(serverOp);

    expect(server.getText()).toBe(client.getText());
    expect(server.getText()).toContain('X');
    expect(server.getText()).toContain('ial');
    expect(server.getStateHash()).toBe(client.getStateHash());
  });

  it('同 originLeft 并发插入按确定性规则排序', () => {
    const rga1 = new RGA('site-A', 'doc');
    const rga2 = new RGA('site-B', 'doc');

    const root = rga1.localInsert('R', 0);
    rga2.applyRemote(root);

    const opA = rga1.localInsert('1', 1);
    const opB = rga2.localInsert('2', 1);

    rga1.applyRemote(opB);
    rga2.applyRemote(opA);

    expect(rga1.getText()).toBe(rga2.getText());
    expect(['R12', 'R21']).toContain(rga1.getText());
  });

  it('批量粘贴', () => {
    const rga = new RGA('site-A', 'doc');
    const pasted = 'Hello World!';
    const ops = rga.localInsertRange(pasted, 0);

    expect(ops.length).toBe(pasted.length);
    expect(rga.getText()).toBe(pasted);
    // seq 单调连续
    ops.forEach((op, i) => {
      expect(op.seq).toBe(i + 1);
      expect(op.opId).toBe(`site-A:${i + 1}`);
    });
  });
});
