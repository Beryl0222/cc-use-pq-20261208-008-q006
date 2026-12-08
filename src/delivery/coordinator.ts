import { createHash } from 'node:crypto';
import { demand, exact, integer, object } from '../protocol/events.js';
import type { BatchRecord } from './source.js';

export type DeliveryStage = 'in-flight' | 'acknowledged' | 'rejected';

export interface DeliveryEntry {
  /** 源收尾顺序号，从 1 起 */
  sequence: number;
  batch: string;
  district: string;
  observed: string;
  outcome: BatchRecord['outcome'];
  byteRange: { from: number; to: number };
  digest: string | null;
  edition: number | null;
  received: number;
  /** 已投递次数，首次为 1，重投累加 */
  attempts: number;
  stage: DeliveryStage;
  /** 最近一次投递使用的发布覆盖版本号（edition），取消批次为 null */
  deliveredEdition: number | null;
  /** 下游接收端当前是否持有该批次；中断撤回或从未投递时为 false */
  held: boolean;
}

export interface RelayCheckpoint {
  version: 1;
  /** 已读阶段：从源消费到的字节偏移，只会停在批次边界 */
  readPosition: number;
  /** 已形成结果阶段：读到的终态批次数量 */
  formed: number;
  /** 已确认阶段：按顺序连续确认到的批次数量 */
  acknowledged: number;
  /** 在途待确认上限 */
  window: number;
  /** 投递次数累计（含重投） */
  totalAttempts: number;
  entries: DeliveryEntry[];
  /** 对已确认前缀的摘要，用于核对恢复记录未被改动 */
  chain: string;
}

const emptyChain = '0'.repeat(64);

function entryOf(record: BatchRecord): DeliveryEntry {
  return {
    sequence: record.sequence,
    batch: record.batch,
    district: record.district,
    observed: record.observed,
    outcome: record.outcome,
    byteRange: { from: record.byteRange.from, to: record.byteRange.to },
    digest: record.digest,
    edition: record.edition,
    received: record.received,
    attempts: 0,
    stage: 'in-flight',
    deliveredEdition: null,
    held: false,
  };
}

/**
 * 投递状态机。
 *
 * 三个阶段彼此独立：
 *  - 已读（{@link readPosition}）：源字节被消费到的批次边界；
 *  - 已形成结果（{@link formed}）：终态批次已进入本地投递表；
 *  - 已确认（{@link acknowledged}）：下游按批次顺序确认的连续前缀。
 *
 * 在途（已投递但未确认）批次数量受 `window` 限制。窗口满时
 * {@link canRead} 为假，调用方必须停止从源拉取下一批正文。
 */
export class DeliveryCoordinator {
  private readonly entries: DeliveryEntry[] = [];
  private readMark = 0;
  private formedCount = 0;
  private ackedCount = 0;
  private attemptTotal = 0;
  private chainValue = emptyChain;
  readonly window: number;

  constructor(window: number) {
    integer(window, 'window', 0, 1, 100_000);
    this.window = window;
  }

  /** 已读字节偏移（阶段一） */
  get readPosition(): number { return this.readMark; }
  /** 已形成结果的批次数（阶段二） */
  get formed(): number { return this.formedCount; }
  /** 已连续确认的批次数（阶段三） */
  get acknowledged(): number { return this.ackedCount; }
  /** 在途（未确认）批次数 */
  get inFlight(): number { return this.formedCount - this.ackedCount; }
  /** 累计投递次数 */
  get totalAttempts(): number { return this.attemptTotal; }

  /** 还有在途额度时才允许读取下一批；这是背压闸门 */
  canRead(): boolean {
    return this.inFlight < this.window;
  }

  /** 接收一个刚从源形成的终态批次，进入在途表 */
  admit(record: BatchRecord): DeliveryEntry {
    demand(this.canRead(), 'window', record.byteRange.from, '待确认批次已达上限，不能再读取下一批正文');
    demand(record.sequence === this.formedCount + 1, 'sequence', record.byteRange.from, '批次顺序与投递表不符');
    const entry = entryOf(record);
    this.entries.push(entry);
    this.formedCount++;
    this.readMark = record.byteRange.to;
    return entry;
  }

  /** 标记一次投递（首次或重投），累加投递次数并记录所用覆盖版本 */
  markDelivered(sequence: number): DeliveryEntry {
    const entry = this.expect(sequence);
    demand(entry.stage !== 'acknowledged', 'sequence', sequence, '批次已经确认，不能再次投递');
    entry.attempts++;
    this.attemptTotal++;
    entry.deliveredEdition = entry.edition;
    entry.held = true;
    return entry;
  }

  /**
   * 处理下游确认。确认必须指向一个在途批次：
   *  - 对同一批次的重复确认是幂等的，不会推动确认位置；
   *  - 尚未接收（未形成）的序号一律拒绝，不能凭确认跳过版本；
   *  - 只有按顺序的确认才推进连续确认前缀。
   */
  acknowledge(sequence: number, digest: string | null): { advanced: boolean; entry: DeliveryEntry } {
    demand(Number.isSafeInteger(sequence) && sequence >= 1, 'sequence', 0, '确认序号不合法');
    demand(sequence <= this.formedCount, 'sequence', 0, '不能确认尚未接收的批次版本');
    const entry = this.expect(sequence);
    demand(entry.digest === digest, 'digest', sequence, '确认摘要与投递版本不符');
    if (entry.stage === 'acknowledged') {
      return { advanced: false, entry };
    }
    demand(entry.stage !== 'rejected', 'sequence', sequence, '批次已被拒绝，需要重新投递');
    entry.stage = 'acknowledged';
    let advanced = false;
    while (this.ackedCount < this.formedCount && this.entries[this.ackedCount].stage === 'acknowledged') {
      const current = this.entries[this.ackedCount];
      this.chainValue = createHash('sha256')
        .update(this.chainValue)
        .update(JSON.stringify({ sequence: current.sequence, batch: current.batch, digest: current.digest,
          attempts: current.attempts, edition: current.deliveredEdition }))
        .digest('hex');
      this.ackedCount++;
      advanced = true;
    }
    return { advanced, entry };
  }

  /** 下游拒绝某批次：保留已确认前缀，该批次回到待重投状态 */
  reject(sequence: number): DeliveryEntry {
    const entry = this.expect(sequence);
    demand(entry.stage !== 'acknowledged', 'sequence', sequence, '已确认批次不能拒绝');
    entry.stage = 'rejected';
    entry.held = false;
    return entry;
  }

  /**
   * 下游中断：所有未确认批次（含被拒绝的）都回到在途，等待重新接上后重投。
   * 已确认前缀与已读位置保持不变。
   */
  disconnect(): DeliveryEntry[] {
    const pending: DeliveryEntry[] = [];
    for (const entry of this.entries) {
      if (entry.stage !== 'acknowledged') {
        entry.stage = 'in-flight';
        entry.held = false;
        pending.push(entry);
      }
    }
    return pending;
  }

  /** 需要重投的批次（未确认，按源顺序） */
  pending(): DeliveryEntry[] {
    return this.entries.filter(entry => entry.stage !== 'acknowledged');
  }

  /** 下一个应投递的批次（重投优先于继续读取），没有则返回 null */
  nextToDeliver(): DeliveryEntry | null {
    return this.entries.find(entry => entry.stage !== 'acknowledged') ?? null;
  }

  table(): readonly DeliveryEntry[] {
    return this.entries;
  }

  get chain(): string { return this.chainValue; }

  private expect(sequence: number): DeliveryEntry {
    const entry = this.entries[sequence - 1];
    demand(entry && entry.sequence === sequence, 'sequence', sequence, '投递表中找不到该批次');
    return entry;
  }

  checkpoint(): RelayCheckpoint {
    return {
      version: 1,
      readPosition: this.readMark,
      formed: this.formedCount,
      acknowledged: this.ackedCount,
      window: this.window,
      totalAttempts: this.attemptTotal,
      entries: this.entries.map(entry => ({ ...entry, byteRange: { ...entry.byteRange } })),
      chain: this.chainValue,
    };
  }

  /** 从检查点恢复，重建完整状态并校验内部一致性 */
  static restore(snapshot: RelayCheckpoint): DeliveryCoordinator {
    parseCheckpoint(snapshot);
    const coordinator = new DeliveryCoordinator(snapshot.window);
    coordinator.readMark = snapshot.readPosition;
    coordinator.formedCount = snapshot.formed;
    coordinator.ackedCount = snapshot.acknowledged;
    coordinator.attemptTotal = snapshot.totalAttempts;
    let chain = emptyChain;
    snapshot.entries.forEach((entry, index) => {
      demand(entry.sequence === index + 1, 'sequence', index, '检查点批次顺序断裂');
      coordinator.entries.push({ ...entry, byteRange: { ...entry.byteRange } });
      if (index < snapshot.acknowledged) {
        demand(entry.stage === 'acknowledged', 'checkpoint', index, '已确认前缀内存在未确认批次');
        chain = createHash('sha256').update(chain)
          .update(JSON.stringify({ sequence: entry.sequence, batch: entry.batch, digest: entry.digest,
            attempts: entry.attempts, edition: entry.deliveredEdition }))
          .digest('hex');
      }
    });
    demand(chain === snapshot.chain, 'checkpoint', 0, '检查点摘要不一致');
    coordinator.chainValue = chain;
    return coordinator;
  }
}

export function parseCheckpoint(value: unknown): RelayCheckpoint {
  const row = object(value, 0, 'checkpoint');
  exact(row, ['version', 'readPosition', 'formed', 'acknowledged', 'window', 'totalAttempts', 'entries', 'chain'], 0);
  demand(row.version === 1, 'version', 0, '不支持的检查点版本');
  const readPosition = integer(row.readPosition, 'readPosition', 0, 0, Number.MAX_SAFE_INTEGER);
  const formed = integer(row.formed, 'formed', 0, 0, 100_000);
  const acknowledged = integer(row.acknowledged, 'acknowledged', 0, 0, formed);
  const window = integer(row.window, 'window', 0, 1, 100_000);
  const totalAttempts = integer(row.totalAttempts, 'totalAttempts', 0, 0, Number.MAX_SAFE_INTEGER);
  demand(typeof row.chain === 'string' && /^[a-f0-9]{64}$/.test(row.chain), 'chain', 0, '检查点摘要无效');
  demand(Array.isArray(row.entries) && row.entries.length === formed, 'entries', 0, '检查点条目数量不符');
  const checkpoint: RelayCheckpoint = {
    version: 1, readPosition, formed, acknowledged, window, totalAttempts,
    entries: row.entries as DeliveryEntry[], chain: row.chain,
  };
  return checkpoint;
}
