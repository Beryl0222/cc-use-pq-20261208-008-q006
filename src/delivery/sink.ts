import { createHash } from 'node:crypto';
import { demand, integer } from '../protocol/events.js';
import type { DeliveryEntry } from './coordinator.js';

export interface AckRecord {
  /** 确认的批次源顺序号 */
  sequence: number;
  batch: string;
  /** 确认所针对的版本摘要 */
  digest: string | null;
  /** 接收端看到的投递次数 */
  attempt: number;
  /** 同一批次的重复确认也保留独立回执，但不改变确认结果 */
  repeated: boolean;
}

interface Held {
  entry: DeliveryEntry;
  attempt: number;
  acknowledged: boolean;
}

/**
 * 下游接收端。
 *
 * `capacity` 是待确认上限：在途持有数量达到上限时拒收新批次（返回 blocked），
 * 调用方据此停止再投递，配合协调器的读取闸门，阻塞期间不会开始读第三批正文。
 * 接收端可被整体 {@link withdraw 撤回}，模拟中断后重新接上。
 */
export class RelayInbox {
  private readonly held = new Map<number, Held>();
  private readonly acks: AckRecord[] = [];
  readonly capacity: number;

  constructor(capacity: number) {
    integer(capacity, 'capacity', 0, 1, 100_000);
    this.capacity = capacity;
  }

  /** 当前待确认（含已确认但仍留存对账）的持有数量 */
  get size(): number { return this.held.size; }
  /** 尚未确认的在途数量 */
  get pending(): number {
    let count = 0;
    for (const item of this.held.values()) if (!item.acknowledged) count++;
    return count;
  }

  /**
   * 接收一次投递。
   * @returns `accepted` 首次接收；`redelivered` 中断后重投的同一版本；
   *          `blocked` 待确认上限已满；`conflict` 同序号绑定了不同版本摘要。
   */
  receive(entry: DeliveryEntry, attempt: number): { status: 'accepted' | 'redelivered' | 'blocked' | 'conflict'; record?: AckRecord } {
    const existing = this.held.get(entry.sequence);
    if (existing) {
      if (existing.entry.digest !== entry.digest) {
        return { status: 'conflict' };
      }
      if (existing.acknowledged) {
        // 已确认版本的重复投递：不重复占位，直接回幂等确认
        const record: AckRecord = { sequence: entry.sequence, batch: entry.batch, digest: entry.digest,
          attempt, repeated: true };
        this.acks.push(record);
        return { status: 'redelivered', record };
      }
      return { status: 'redelivered' };
    }
    if (this.pending >= this.capacity) return { status: 'blocked' };
    this.held.set(entry.sequence, { entry, attempt, acknowledged: false });
    return { status: 'accepted' };
  }

  /** 确认一个持有的批次；重复确认给出独立回执但不改变状态 */
  acknowledge(sequence: number, digest: string | null): AckRecord {
    const held = this.held.get(sequence);
    demand(held, 'sequence', sequence, '接收端没有该待确认批次');
    demand(held.entry.digest === digest, 'digest', sequence, '确认摘要与接收版本不符');
    const repeated = held.acknowledged;
    held.acknowledged = true;
    const record: AckRecord = { sequence, batch: held.entry.batch, digest, attempt: held.attempt, repeated };
    this.acks.push(record);
    return record;
  }

  /**
   * 撤回接收端：丢弃所有尚未确认的持有，模拟下游中断。
   * 已确认的回执保留，作为不会被重投的对账依据。
   */
  withdraw(): number {
    let dropped = 0;
    for (const [sequence, held] of this.held) {
      if (!held.acknowledged) {
        this.held.delete(sequence);
        dropped++;
      }
    }
    return dropped;
  }

  /** 接收端是否仍持有某序号（无论是否已确认） */
  holds(sequence: number): boolean {
    return this.held.has(sequence);
  }

  /** 从检查点重建一个下游持有的批次，不产生新的接收或回执 */
  restoreHeld(entry: DeliveryEntry, attempt: number): void {
    this.held.set(entry.sequence, { entry, attempt, acknowledged: entry.stage === 'acknowledged' });
  }

  /** 接收端留存的已确认序号 */
  acknowledgedSequences(): number[] {
    return [...this.held.values()].filter(held => held.acknowledged).map(held => held.entry.sequence).sort((a, b) => a - b);
  }

  receipts(): readonly AckRecord[] {
    return this.acks;
  }

  /** 对接收端当前状态做摘要，便于核对重接前后的一致性 */
  fingerprint(): string {
    const rows = [...this.held.values()]
      .sort((a, b) => a.entry.sequence - b.entry.sequence)
      .map(held => [held.entry.sequence, held.entry.digest, held.acknowledged ? 1 : 0]);
    return createHash('sha256').update(JSON.stringify(rows)).digest('hex');
  }
}
