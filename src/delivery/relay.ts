import { demand, exact, integer, object } from '../protocol/events.js';
import { BatchReader, type BatchRecord } from './source.js';
import {
  DeliveryCoordinator,
  parseCheckpoint,
  type DeliveryEntry,
  type RelayCheckpoint,
} from './coordinator.js';
import { RelayInbox, type AckRecord } from './sink.js';

export interface RelayConfig {
  name: string;
  /** 接收端待确认上限，即协调器在途窗口 */
  window: number;
}

export function readRelayConfig(value: unknown): RelayConfig {
  const row = object(value, 0, 'relay');
  exact(row, ['name', 'window'], 0);
  demand(typeof row.name === 'string' && /^[a-z][a-z0-9_-]{0,47}$/i.test(row.name), 'name', 0, '中继名称不合法');
  const window = integer(row.window, 'window', 0, 1, 100_000);
  return { name: row.name, window };
}

export interface RelayDelivery {
  sequence: number;
  batch: string;
  outcome: BatchRecord['outcome'];
  edition: number | null;
  attempt: number;
  status: 'accepted' | 'redelivered' | 'blocked' | 'conflict';
}

export interface RelayProgress {
  readPosition: number;
  formed: number;
  acknowledged: number;
  inFlight: number;
  window: number;
  totalAttempts: number;
  /** 最近一次拉取循环后为何停下 */
  stopped: 'window-full' | 'source-exhausted' | 'no-pending';
  deliveries: RelayDelivery[];
}

/**
 * 中继编排器。
 *
 * 单线程拉取循环，每次只在协调器仍有在途额度时从源读下一批：
 *   1. 先重投所有尚未确认的批次（中断恢复）；
 *   2. 重投清空后，若窗口未满才从源读取新批次并投递；
 *   3. 窗口满立即停止，绝不预读下一批正文；
 *   4. 回填确认后 {@link pump} 可再次推进，实现“收到确认自动继续”。
 */
export class RelayRunner {
  readonly coordinator: DeliveryCoordinator;
  readonly inbox: RelayInbox;
  private readonly reader: BatchReader;
  private sourceExhausted = false;

  constructor(reader: BatchReader, config: RelayConfig, checkpoint?: RelayCheckpoint) {
    this.reader = reader;
    this.coordinator = checkpoint ? DeliveryCoordinator.restore(checkpoint) : new DeliveryCoordinator(config.window);
    this.inbox = new RelayInbox(config.window);
  }

  /**
   * 从检查点恢复：让源读取器跳过并逐批核对已形成终态的前缀，
   * 确保源未被截断或改写，且恢复后不会重复形成已读批次；
   * 同时把持久化的下游持有状态重建到内存接收端。
   */
  async resume(checkpoint: RelayCheckpoint): Promise<void> {
    await this.reader.skipTo({
      position: checkpoint.readPosition,
      sequence: checkpoint.formed,
      batches: checkpoint.entries.map(entry => ({ batch: entry.batch, digest: entry.digest })),
    });
    for (const entry of checkpoint.entries) {
      if (entry.held) this.inbox.restoreHeld(entry, entry.attempts);
    }
  }

  private admit(record: BatchRecord): DeliveryEntry {
    return this.coordinator.admit(record);
  }

  private send(entry: DeliveryEntry): RelayDelivery {
    const marked = this.coordinator.markDelivered(entry.sequence);
    const result = this.inbox.receive(marked, marked.attempts);
    return {
      sequence: entry.sequence,
      batch: entry.batch,
      outcome: entry.outcome,
      edition: marked.deliveredEdition,
      attempt: marked.attempts,
      status: result.status,
    };
  }

  /**
   * 推进投递。先重投因中断而丢失的未确认批次，再在窗口允许时读新批次，
   * 直到源耗尽或窗口占满。返回本次推进产生的投递。
   *
   * 接收端仍持有的在途批次不会重复投递；只有 {@link RelayInbox.withdraw}
   * 撤回后（或从未投递过）的批次才会再次发送并累加投递次数。
   */
  async pump(): Promise<RelayProgress> {
    const deliveries: RelayDelivery[] = [];
    let blocked = false;

    // 阶段一：重新接上后，重投接收端已不再持有（中断撤回或从未投递）的未确认批次，保持源顺序。
    for (const entry of this.coordinator.pending()) {
      if (entry.held) continue;
      const result = this.send(entry);
      deliveries.push(result);
      if (result.status === 'blocked') { blocked = true; break; }
      demand(result.status !== 'conflict', 'digest', entry.sequence, '同序号收到冲突版本，拒绝覆盖');
    }
    if (blocked) return this.snapshot(deliveries, 'window-full');

    // 阶段二：窗口有空位才继续从源读取，背压在批次边界生效。
    // 每次循环最多读取一个批次；窗口占满时绝不预读下一批的任何字节。
    let exhausted = this.sourceExhausted;
    while (!exhausted) {
      if (!this.coordinator.canRead()) { blocked = true; break; }
      const record = await this.reader.readBatch();
      if (record === null) {
        this.sourceExhausted = true;
        exhausted = true;
        break;
      }
      // 先入表（占用一个在途额度），再投递；协调器窗口与接收端容量一致。
      const entry = this.admit(record);
      const result = this.send(entry);
      deliveries.push(result);
      if (result.status === 'blocked') { blocked = true; break; }
    }
    // 源材料已全部读入，且没有在途批次时才算真正耗尽；仍有待确认则按窗口满暂停。
    const stopped: RelayProgress['stopped'] = exhausted && this.coordinator.inFlight === 0 ? 'source-exhausted'
      : blocked || this.coordinator.inFlight >= this.coordinator.window ? 'window-full'
      : exhausted ? 'source-exhausted'
      : 'no-pending';
    return this.snapshot(deliveries, stopped);
  }

  /** 回填一条下游确认；重复确认幂等，确认后自动有空位继续 */
  acceptAck(ack: AckRecord): { advanced: boolean; entry: DeliveryEntry } {
    return this.coordinator.acknowledge(ack.sequence, ack.digest);
  }

  /** 回填多条确认，按序号排序后逐条处理 */
  acceptAcks(acks: readonly AckRecord[]): RelayProgress {
    const ordered = [...acks].sort((a, b) => a.sequence - b.sequence);
    for (const ack of ordered) this.acceptAck(ack);
    return this.snapshot([], this.coordinator.inFlight >= this.coordinator.window ? 'window-full' : 'no-pending');
  }

  /** 下游拒绝：保住已确认前缀，该批次标记重投 */
  reject(sequence: number): RelayProgress {
    this.coordinator.reject(sequence);
    return this.snapshot([], 'no-pending');
  }

  /**
   * 下游中断：撤回接收端未确认持有，协调器把未确认批次退回在途。
   * 已确认位置、已读位置和投递次数都保留。
   */
  async disconnect(): Promise<RelayProgress> {
    this.inbox.withdraw();
    this.coordinator.disconnect();
    return this.snapshot([], 'no-pending');
  }

  /** 已形成结果的批次明细，用于核对发布所用覆盖版本与投递次数 */
  deliveries(): readonly DeliveryEntry[] {
    return this.coordinator.table();
  }

  snapshot(deliveries: RelayDelivery[] = [], stopped: RelayProgress['stopped'] = 'no-pending'): RelayProgress {
    return {
      readPosition: this.coordinator.readPosition,
      formed: this.coordinator.formed,
      acknowledged: this.coordinator.acknowledged,
      inFlight: this.coordinator.inFlight,
      window: this.coordinator.window,
      totalAttempts: this.coordinator.totalAttempts,
      stopped,
      deliveries,
    };
  }

  checkpoint(): RelayCheckpoint {
    return this.coordinator.checkpoint();
  }

  /** 已确认前缀的链摘要，用于跨进程核对恢复记录 */
  get chain(): string { return this.coordinator.chain; }
}

/** 解析外部确认回执（如下游回传的 JSON） */
export function parseAck(value: unknown): AckRecord {
  const row = object(value, 0, 'ack');
  exact(row, ['sequence', 'batch', 'digest', 'attempt', 'repeated'], 0);
  const sequence = integer(row.sequence, 'sequence', 0, 1, 100_000);
  demand(typeof row.batch === 'string', 'batch', 0, '确认批次名称不合法');
  demand(row.digest === null || (typeof row.digest === 'string' && /^[a-f0-9]{64}$/.test(row.digest)),
    'digest', 0, '确认摘要格式不正确');
  const attempt = integer(row.attempt, 'attempt', 0, 1, Number.MAX_SAFE_INTEGER);
  demand(typeof row.repeated === 'boolean', 'repeated', 0, '重复标记必须是布尔值');
  return { sequence, batch: row.batch, digest: row.digest as string | null, attempt, repeated: row.repeated };
}
