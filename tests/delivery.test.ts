import assert from 'node:assert/strict';
import test from 'node:test';
import { BatchReader } from '../src/delivery/source.js';
import { DeliveryCoordinator } from '../src/delivery/coordinator.js';
import { RelayInbox } from '../src/delivery/sink.js';
import { readRelayConfig, RelayRunner, parseAck } from '../src/delivery/relay.js';
import { atEvery, batch, begin, day, end, intake, wire } from './fixtures.js';

function reader(events: ReturnType<typeof intake>, width = 7) {
  return new BatchReader(atEvery(wire(events), width));
}

function manyBatches(count: number) {
  const events: ReturnType<typeof intake> = [];
  for (let i = 1; i <= count; i++) events.push(...batch('b' + i, day(7 + i)));
  return events;
}

test('三个阶段位置彼此独立：已读、已形成、已确认分别推进', async () => {
  const runner = new RelayRunner(reader(intake()), { name: 'night', window: 2 });
  const progress = await runner.pump();
  // intake 只有 1 个终态批次
  assert.equal(progress.formed, 1);
  assert.equal(progress.acknowledged, 0);
  assert.ok(progress.readPosition > 0);
  const entry = runner.deliveries()[0];
  assert.equal(entry.stage, 'in-flight');
  assert.equal(entry.attempts, 1);
  // 确认后只推进第三阶段，已读/已形成不变
  const before = { read: progress.readPosition, formed: progress.formed };
  runner.acceptAck({ sequence: 1, batch: entry.batch, digest: entry.digest, attempt: 1, repeated: false });
  assert.equal(runner.coordinator.acknowledged, 1);
  assert.equal(runner.coordinator.readPosition, before.read);
  assert.equal(runner.coordinator.formed, before.formed);
});

test('待确认上限为两批时，阻塞期间不读取第三批正文，确认后自动继续', async () => {
  const events = manyBatches(4);
  const full = wire(events);
  // 用单字节分块，确保“读了多少字节”可被精确观测
  const reader = new BatchReader(atEvery(full, 1));
  const runner = new RelayRunner(reader, { name: 'night', window: 2 });
  let progress = await runner.pump();
  assert.equal(progress.stopped, 'window-full');
  assert.equal(progress.formed, 2);
  assert.equal(runner.coordinator.inFlight, 2);
  // 已读位置恰好停在第二批结束的批次边界，第三批正文一个字节都没读
  const readAfterTwo = runner.coordinator.readPosition;
  assert.equal(readAfterTwo, runner.deliveries()[1].byteRange.to);
  assert.equal(reader.position, readAfterTwo);
  assert.ok(reader.atBoundary());

  // 确认第一批，释放一个在途额度，再次推进自动读入第三批（仍不读第四批）
  const first = runner.deliveries()[0];
  runner.acceptAcks([{ sequence: 1, batch: first.batch, digest: first.digest, attempt: 1, repeated: false }]);
  progress = await runner.pump();
  assert.equal(runner.coordinator.formed, 3);
  assert.equal(runner.coordinator.acknowledged, 1);
  assert.equal(runner.coordinator.inFlight, 2);
  assert.equal(progress.stopped, 'window-full');
  assert.equal(reader.position, runner.deliveries()[2].byteRange.to);

  // 再确认两批，窗口清空，最后一批已在源中读入；确认后自动收尾
  runner.acceptAcks([
    { sequence: 2, batch: runner.deliveries()[1].batch, digest: runner.deliveries()[1].digest, attempt: 1, repeated: false },
    { sequence: 3, batch: runner.deliveries()[2].batch, digest: runner.deliveries()[2].digest, attempt: 1, repeated: false },
  ]);
  progress = await runner.pump();
  assert.equal(runner.coordinator.formed, 4);
  assert.equal(runner.coordinator.acknowledged, 3);
  // 源材料已全部读入（最后一批仍在途），读取位置到达源末尾
  assert.equal(reader.position, full.length);
  // 确认最后一批后，没有任何在途，源才算真正耗尽
  runner.acceptAcks([
    { sequence: 4, batch: runner.deliveries()[3].batch, digest: runner.deliveries()[3].digest, attempt: 1, repeated: false },
  ]);
  progress = await runner.pump();
  assert.equal(progress.stopped, 'source-exhausted');
  assert.equal(runner.coordinator.inFlight, 0);
  assert.equal(runner.coordinator.acknowledged, 4);
});

test('保持批次顺序，在途表与投递顺序都按源收尾顺序', async () => {
  const events = [...intake(), ...batch('second', day(9)), ...batch('third', day(10))];
  const runner = new RelayRunner(new BatchReader(atEvery(wire(events), 3)), { name: 'night', window: 3 });
  await runner.pump();
  const sequences = runner.deliveries().map(e => e.sequence);
  assert.deepEqual(sequences, [1, 2, 3]);
  assert.deepEqual(runner.deliveries().map(e => e.batch), ['intake', 'second', 'third']);
});

test('第二份结果在第一份未确认时到达：撤回接收端后重接，只重投未确认批次', async () => {
  const events = manyBatches(3);
  const runner = new RelayRunner(new BatchReader(atEvery(wire(events), 5)), { name: 'night', window: 3 });
  await runner.pump();
  const [first, second, third] = runner.deliveries();
  // 先确认第二批之外的第一批
  runner.acceptAck({ sequence: 1, batch: first.batch, digest: first.digest, attempt: 1, repeated: false });
  const ackedPosition = runner.coordinator.acknowledged;

  // 下游中断：撤回接收端，未确认批次退回在途；返回的是中断后的进度快照
  const snapshot = await runner.disconnect();
  assert.equal(snapshot.acknowledged, 1);
  assert.equal(snapshot.inFlight, 2);
  assert.equal(runner.coordinator.acknowledged, ackedPosition); // 已确认前缀保住
  assert.deepEqual(runner.coordinator.pending().map(e => e.sequence), [2, 3]);

  // 重新接上：pump 先重投未确认批次，且投递次数累加
  const progress = await runner.pump();
  const redelivered = progress.deliveries.filter(d => d.attempt === 2);
  assert.deepEqual(redelivered.map(d => d.sequence), [2, 3]);
  assert.equal(runner.deliveries()[0].attempts, 1); // 已确认的不重投
  assert.equal(runner.deliveries()[1].attempts, 2);
  assert.equal(runner.deliveries()[2].attempts, 2);
  assert.equal(second.batch, 'b2');
  assert.equal(third.batch, 'b3');
});

test('重复确认幂等，且不能确认尚未接收的版本', () => {
  const coordinator = new DeliveryCoordinator(2);
  const record = {
    sequence: 1, batch: 'a', district: 'north', observed: day(8), outcome: 'published' as const,
    byteRange: { from: 0, to: 10 }, digest: 'a'.repeat(64), edition: 1, received: 1,
    receipt: {} as never,
  };
  coordinator.admit(record);
  coordinator.markDelivered(1);
  const first = coordinator.acknowledge(1, record.digest);
  assert.equal(first.advanced, true);
  assert.equal(coordinator.acknowledged, 1);
  // 同一结果的重复确认不推动位置
  const repeat = coordinator.acknowledge(1, record.digest);
  assert.equal(repeat.advanced, false);
  assert.equal(coordinator.acknowledged, 1);
  // 尚未接收的序号被拒绝
  assert.throws(() => coordinator.acknowledge(2, null), /尚未接收/);
  // 摘要不符也被拒绝，不能凭确认绑定别的版本
  assert.throws(() => coordinator.acknowledge(1, 'b'.repeat(64)), /摘要/);
});

test('下游拒绝保留已确认位置，被拒批次重投；已确认批次不可拒绝', () => {
  const coordinator = new DeliveryCoordinator(3);
  for (let i = 1; i <= 3; i++) {
    coordinator.admit({
      sequence: i, batch: 'b' + i, district: 'north', observed: day(8), outcome: 'published' as const,
      byteRange: { from: i, to: i + 1 }, digest: String(i).repeat(64), edition: i, received: 1,
      receipt: {} as never,
    });
    coordinator.markDelivered(i);
  }
  coordinator.acknowledge(1, '1'.repeat(64));
  coordinator.reject(2);
  assert.equal(coordinator.acknowledged, 1);
  assert.deepEqual(coordinator.pending().map(e => e.sequence), [2, 3]);
  assert.equal(coordinator.table()[1].stage, 'rejected');
  assert.throws(() => coordinator.reject(1), /已确认/);
  // 中断重接后被拒批次回到在途并重投
  coordinator.disconnect();
  assert.equal(coordinator.table()[1].stage, 'in-flight');
});

test('检查点保存并恢复可恢复进度、投递次数与发布覆盖版本', () => {
  const coordinator = new DeliveryCoordinator(2);
  for (let i = 1; i <= 2; i++) {
    coordinator.admit({
      sequence: i, batch: 'b' + i, district: 'north', observed: day(8), outcome: 'published' as const,
      byteRange: { from: i, to: i + 1 }, digest: String(i).repeat(64), edition: i, received: 1,
      receipt: {} as never,
    });
    coordinator.markDelivered(i);
  }
  coordinator.markDelivered(2); // 第二批重投一次
  coordinator.acknowledge(1, '1'.repeat(64));
  const snapshot = coordinator.checkpoint();
  const restored = DeliveryCoordinator.restore(snapshot);
  assert.equal(restored.acknowledged, 1);
  assert.equal(restored.formed, 2);
  assert.equal(restored.inFlight, 1);
  assert.equal(restored.totalAttempts, 3);
  assert.equal(restored.table()[1].attempts, 2);
  assert.equal(restored.table()[1].deliveredEdition, 2);
  assert.equal(restored.chain, coordinator.chain);
  // 篡改链摘要会被发现
  const tampered = { ...snapshot, chain: 'f'.repeat(64) };
  assert.throws(() => DeliveryCoordinator.restore(tampered), /摘要不一致/);
});

test('接收端待确认上限触发 blocked，撤回后可重新接收', () => {
  const inbox = new RelayInbox(2);
  const entry = (sequence: number) => ({
    sequence, batch: 'b' + sequence, district: 'north', observed: day(8), outcome: 'published' as const,
    byteRange: { from: sequence, to: sequence + 1 }, digest: String(sequence).repeat(64),
    edition: sequence, received: 1, attempts: 1, stage: 'in-flight' as const, deliveredEdition: sequence, held: false,
  });
  assert.equal(inbox.receive(entry(1), 1).status, 'accepted');
  assert.equal(inbox.receive(entry(2), 1).status, 'accepted');
  // 上限两批，第三批阻塞
  assert.equal(inbox.receive(entry(3), 1).status, 'blocked');
  // 确认一批后释放
  inbox.acknowledge(1, '1'.repeat(64));
  assert.equal(inbox.pending, 1);
  // 同版本重投识别为 redelivered，冲突版本识别为 conflict
  assert.equal(inbox.receive(entry(2), 2).status, 'redelivered');
  assert.equal(inbox.receive({ ...entry(2), digest: '9'.repeat(64) }, 2).status, 'conflict');
  // 撤回丢弃未确认持有，保留已确认
  const dropped = inbox.withdraw();
  assert.equal(dropped, 1);
  assert.deepEqual(inbox.acknowledgedSequences(), [1]);
});

test('等价重传批次有独立收据但同一覆盖版本，发布版本号不重复增长', async () => {
  const events = [...intake(), ...intake()];
  const runner = new RelayRunner(new BatchReader(atEvery(wire(events), 4)), { name: 'night', window: 2 });
  await runner.pump();
  const [first, replay] = runner.deliveries();
  assert.equal(first.outcome, 'published');
  assert.equal(replay.outcome, 'replay');
  assert.equal(first.digest, replay.digest);
  // 重传指向同一个留存版本
  assert.equal(first.edition, replay.edition);
  assert.equal(first.deliveredEdition, replay.deliveredEdition);
});

test('取消批次仍按终态批次进入投递表，digest 与版本为空', async () => {
  const events = [begin('gone', 2), { ...intake()[1], batch: 'gone' }, end('gone', 1, 'cancel')];
  const runner = new RelayRunner(new BatchReader(atEvery(wire(events as never), 7)), { name: 'night', window: 2 });
  await runner.pump();
  const entry = runner.deliveries()[0];
  assert.equal(entry.outcome, 'cancelled');
  assert.equal(entry.digest, null);
  assert.equal(entry.edition, null);
  assert.equal(entry.deliveredEdition, null);
  // 取消批次也能被确认（空摘要）
  runner.acceptAck({ sequence: 1, batch: 'gone', digest: null, attempt: 1, repeated: false });
  assert.equal(runner.coordinator.acknowledged, 1);
});

test('暂停期间不继续读取不受控材料：窗口满时源读取位置停在批次边界', async () => {
  const events = manyBatches(5);
  const bytes = wire(events);
  const reader = new BatchReader(atEvery(bytes, 2));
  const runner = new RelayRunner(reader, { name: 'night', window: 2 });
  await runner.pump();
  const parked = runner.coordinator.readPosition;
  assert.ok(parked < bytes.length);
  assert.equal(reader.atBoundary(), true);
  // 再次 pump 仍因窗口满而不会读任何新字节（重投在途批次不触碰源）
  const again = await runner.pump();
  assert.equal(runner.coordinator.readPosition, parked);
  assert.equal(reader.position, parked);
  assert.equal(again.stopped, 'window-full');
});

test('配置与外部确认回执经过校验', () => {
  assert.deepEqual(readRelayConfig({ name: 'night', window: 2 }), { name: 'night', window: 2 });
  assert.throws(() => readRelayConfig({ name: 'night', window: 0 }), /整数/);
  const ack = parseAck({ sequence: 1, batch: 'a', digest: 'a'.repeat(64), attempt: 1, repeated: false });
  assert.equal(ack.sequence, 1);
  assert.throws(() => parseAck({ sequence: 1, batch: 'a', digest: 'bad', attempt: 1, repeated: false }), /摘要/);
});

test('不同读取宽度（含整文件单 chunk、多帧同块）得到完全一致的投递结果', async () => {
  const events = manyBatches(4);
  const bytes = wire(events);
  const widths = [1, 2, 7, 64, bytes.length + 100];
  const summaries = [];
  for (const width of widths) {
    const runner = new RelayRunner(new BatchReader(atEvery(bytes, width)), { name: 'night', window: 4 });
    const progress = await runner.pump();
    assert.equal(progress.formed, 4);
    // 四批全部在途、窗口占满，按背压语义报告 window-full（与读取宽度无关）
    assert.equal(progress.stopped, 'window-full');
    summaries.push(runner.deliveries().map(e => [e.sequence, e.batch, e.edition, e.attempts, e.digest, e.byteRange]));
  }
  for (const summary of summaries) assert.deepEqual(summary, summaries[0]);

  // 窗口大于批次数时，材料读完且无阻塞，报告 source-exhausted
  const open = new RelayRunner(new BatchReader(atEvery(bytes, 1)), { name: 'night', window: 8 });
  const done = await open.pump();
  assert.equal(done.stopped, 'source-exhausted');
  assert.equal(done.formed, 4);
});
