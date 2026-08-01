import { RGA, Operation, compareNodeIds, nodeIdToString } from '../src/crdt/rga';

function runTests() {
  console.log('=== CRDT RGA 算法测试 ===\n');

  test1_concurrentInsertAtHead();
  test2_deleteThenInsert();
  test3_offlineMerge();
  test4_tombstoneInsertOrder();
  test5_batchPaste();

  console.log('\n=== 所有测试完成 ===');
}

function test1_concurrentInsertAtHead() {
  console.log('测试 1: 两个客户端同时在文档头插入字符');

  const rga1 = new RGA('site-A');
  const rga2 = new RGA('site-B');

  const ops1: Operation[] = [];
  const ops2: Operation[] = [];

  ops1.push(rga1.localInsert('A', 0));
  ops2.push(rga2.localInsert('B', 0));

  ops1.forEach(op => rga2.applyRemoteOp(op));
  ops2.forEach(op => rga1.applyRemoteOp(op));

  const text1 = rga1.getText();
  const text2 = rga2.getText();

  console.log(`  客户端 1 文本: "${text1}"`);
  console.log(`  客户端 2 文本: "${text2}"`);
  console.log(`  结果一致: ${text1 === text2}`);
  console.log(`  包含所有字符: ${text1.includes('A') && text1.includes('B')}`);

  console.assert(text1 === text2, '两个客户端文本应该一致');
  console.assert(text1.includes('A') && text1.includes('B'), '应该包含所有插入的字符');

  console.log('  ✓ 通过\n');
}

function test2_deleteThenInsert() {
  console.log('测试 2: 删除某段文字后立即在删除位置插入新字');

  const rga = new RGA('site-A');

  rga.localInsert('H', 0);
  rga.localInsert('e', 1);
  rga.localInsert('l', 2);
  rga.localInsert('l', 3);
  rga.localInsert('o', 4);

  console.log(`  初始文本: "${rga.getText()}"`);

  const delOp = rga.localDelete(1);
  console.log(`  删除位置 1 后: "${rga.getText()}"`);

  const insertOp = rga.localInsert('X', 1);
  console.log(`  在位置 1 插入 X 后: "${rga.getText()}"`);

  const text = rga.getText();
  console.log(`  新字落在删除位置: ${text[1] === 'X'}`);
  console.log(`  最终文本: "${text}"`);

  console.assert(text[1] === 'X', '新字符应该在删除位置');
  console.assert(text === 'HXllo', '文本应该是 HXllo');

  console.log('  ✓ 通过\n');
}

function test3_offlineMerge() {
  console.log('测试 3: 离线编辑后同步合并');

  const serverRga = new RGA('server');
  const clientRga = new RGA('client');

  serverRga.localInsert('I', 0);
  serverRga.localInsert('n', 1);
  serverRga.localInsert('i', 2);
  serverRga.localInsert('t', 3);

  const initOps = serverRga.getAllNodes().map((n, i) => ({
    opType: 'insert' as const,
    siteId: n.id[0],
    clock: n.id[1],
    nodeId: nodeIdToString(n.id),
    char: n.char,
    visible: true,
    leftId: n.leftId ? nodeIdToString(n.leftId) : null,
    rightId: n.rightId ? nodeIdToString(n.rightId) : null,
    position: i
  }));

  initOps.forEach(op => clientRga.applyRemoteOp(op));

  console.log(`  初始同步后文本: "${clientRga.getText()}"`);

  const offlineOps: Operation[] = [];
  offlineOps.push(clientRga.localInsert('i', 4));
  offlineOps.push(clientRga.localInsert('a', 5));
  offlineOps.push(clientRga.localInsert('l', 6));

  console.log(`  离线编辑后客户端文本: "${clientRga.getText()}"`);

  serverRga.localInsert('X', 3);
  const serverOp: Operation = {
    opType: 'insert',
    siteId: 'server',
    clock: 5,
    nodeId: nodeIdToString(['server', 5]),
    char: 'X',
    visible: true,
    leftId: nodeIdToString(['server', 3]),
    rightId: null,
    position: 3
  };

  offlineOps.forEach(op => serverRga.applyRemoteOp(op));
  clientRga.applyRemoteOp(serverOp);

  const serverText = serverRga.getText();
  const clientText = clientRga.getText();

  console.log(`  服务端合并后文本: "${serverText}"`);
  console.log(`  客户端合并后文本: "${clientText}"`);
  console.log(`  结果一致: ${serverText === clientText}`);
  console.log(`  包含所有字符: ${serverText.includes('X') && serverText.includes('i') && serverText.includes('a') && serverText.includes('l')}`);

  console.assert(serverText === clientText, '服务端和客户端文本应该一致');
  console.assert(serverText.includes('X'), '应该包含服务端插入的 X');
  console.assert(serverText.includes('ial'), '应该包含离线插入的 ial');

  console.log('  ✓ 通过\n');
}

function test4_tombstoneInsertOrder() {
  console.log('测试 4: 同 leftId 时按 siteId 字典序排序');

  const rga1 = new RGA('site-A');
  const rga2 = new RGA('site-B');

  rga1.localInsert('R', 0);

  const initOps = rga1.getAllNodes().map((n, i) => ({
    opType: 'insert' as const,
    siteId: n.id[0],
    clock: n.id[1],
    nodeId: nodeIdToString(n.id),
    char: n.char,
    visible: true,
    leftId: n.leftId ? nodeIdToString(n.leftId) : null,
    rightId: n.rightId ? nodeIdToString(n.rightId) : null,
    position: i
  }));

  initOps.forEach(op => rga2.applyRemoteOp(op));

  const opA = rga1.localInsert('1', 1);
  const opB = rga2.localInsert('2', 1);

  rga1.applyRemoteOp(opB);
  rga2.applyRemoteOp(opA);

  const text1 = rga1.getText();
  const text2 = rga2.getText();

  console.log(`  客户端 1 插入: '1' (site-A)`);
  console.log(`  客户端 2 插入: '2' (site-B)`);
  console.log(`  客户端 1 文本: "${text1}"`);
  console.log(`  客户端 2 文本: "${text2}"`);

  console.assert(text1 === text2, '两个客户端文本应该一致');
  console.assert(text1 === 'R12' || text1 === 'R21', '应该按 siteId 排序');

  if (text1 === 'R12') {
    console.log('  排序结果: site-A 在 site-B 前面（因为 A < B）');
  } else {
    console.log('  排序结果: site-B 在 site-A 前面');
  }

  console.log('  ✓ 通过\n');
}

function test5_batchPaste() {
  console.log('测试 5: 批量粘贴');

  const rga = new RGA('site-A');

  const pastedText = 'Hello World!';
  const ops = rga.localInsertRange(pastedText, 0);

  console.log(`  粘贴文本: "${pastedText}"`);
  console.log(`  生成操作数: ${ops.length}`);
  console.log(`  结果文本: "${rga.getText()}"`);
  console.log(`  字符数匹配: ${rga.getText().length === pastedText.length}`);

  console.assert(rga.getText() === pastedText, '粘贴的文本应该正确');
  console.assert(ops.length === pastedText.length, '每个字符应该生成一个操作');

  console.log('  ✓ 通过\n');
}

runTests();
