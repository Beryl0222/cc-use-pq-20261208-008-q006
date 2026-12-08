import { Ledger, type Receipt } from '../state/ledger.js';
import { FrameReader, type RawFrame } from '../wire/frames.js';
import { parseEvent, type Located } from '../protocol/events.js';
import { demand } from '../protocol/events.js';

export interface BatchRecord {
  /** 源收尾顺序号，从 1 起，每个终态批次（含取消与等价重传）各占一号 */
  sequence: number;
  batch: string;
  district: string;
  observed: string;
  outcome: Receipt['outcome'];
  /** 批次完整帧范围在源中的字节坐标 */
  byteRange: { from: number; to: number };
  /** 已发布版本的内容摘要；取消批次为 null */
  digest: string | null;
  /** 已发布或重传时对应的留存版本序号，取消批次为 null */
  edition: number | null;
  received: number;
  receipt: Receipt;
}

/**
 * 拉取式批次读取器。
 *
 * 只在 {@link DeliveryCoordinator} 仍有在途额度时才会被请求下一帧，因此
 * 窗口满时连下一批的 `begin` 帧都不会从源拉取，背压在批次边界生效，
 * 而不是把整段源先读进内存再丢弃。
 */
export class BatchReader {
  private readonly reader = new FrameReader();
  private readonly ledger = new Ledger();
  private readonly chunks: AsyncIterable<Uint8Array> | Iterable<Uint8Array>;
  private iterator: Iterator<Uint8Array> | AsyncIterator<Uint8Array> | null = null;
  private buffered: Uint8Array | null = null;
  private finished = false;
  /** 一个 chunk 可能含多个完整帧，push 回调同步产出，先入队再逐帧取 */
  private readonly frameQueue: RawFrame[] = [];
  /** 已拉取到的最后一帧的结束字节偏移 */
  private mark = 0;

  constructor(chunks: AsyncIterable<Uint8Array> | Iterable<Uint8Array>) {
    this.chunks = chunks;
  }

  /** 当前已从源消费的字节偏移；批次边界处即已读阶段位置 */
  get position(): number {
    return this.mark;
  }

  /** 是否停在帧边界（没有读到一半的批次） */
  atBoundary(): boolean {
    return this.reader.atBoundary();
  }

  private nextChunk(): IteratorResult<Uint8Array> | Promise<IteratorResult<Uint8Array>> {
    if (this.iterator === null) {
      const iterable = this.chunks as AsyncIterable<Uint8Array> & Iterable<Uint8Array>;
      this.iterator = typeof iterable[Symbol.asyncIterator] === 'function'
        ? iterable[Symbol.asyncIterator]()
        : iterable[Symbol.iterator]();
    }
    return this.iterator.next() as IteratorResult<Uint8Array> | Promise<IteratorResult<Uint8Array>>;
  }

  /** 取下一帧：先消费队列，再拉一个 chunk（可能一次入队多帧）；源耗尽返回 null */
  private async pullFrame(): Promise<RawFrame | null> {
    while (this.frameQueue.length === 0) {
      if (this.buffered) {
        const block = this.buffered;
        this.buffered = null;
        this.reader.push(block, frame => this.frameQueue.push(frame));
        continue;
      }
      const step = await this.nextChunk();
      if (step.done) {
        if (!this.reader.atBoundary()) this.reader.finish();
        return null;
      }
      this.buffered = step.value;
    }
    const frame = this.frameQueue.shift() as RawFrame;
    this.mark = frame.frame.to;
    return frame;
  }

  /** 读取下一个终态批次；源在批次边界正常结束时返回 null */
  async readBatch(): Promise<BatchRecord | null> {
    demand(!this.finished, 'source', this.mark, '读取器已经结束');
    const before = this.ledger.sequence;
    const frame = await this.pullFrame();
    if (frame === null) {
      this.finished = true;
      return null;
    }
    let next: RawFrame | null = frame;
    while (this.ledger.sequence === before) {
      const located: Located = parseEvent(next as RawFrame);
      this.ledger.apply(located);
      if (this.ledger.sequence > before) break;
      next = await this.pullFrame();
      demand(next !== null, 'open-batch', this.reader.position, '观测流结束时仍有未提交批次');
    }
    const receipt = this.ledger.receipts[before];
    const edition = receipt.digest === null ? null : this.editionIndex(receipt.digest) + 1;
    return {
      sequence: before + 1,
      batch: receipt.batch,
      district: receipt.district,
      observed: receipt.observed,
      outcome: receipt.outcome,
      byteRange: { from: receipt.byteRange.from, to: receipt.byteRange.to },
      digest: receipt.digest,
      edition,
      received: receipt.received,
      receipt,
    };
  }

  private editionIndex(digest: string): number {
    return this.ledger.editions.findIndex(row => row.digest === digest);
  }

  /**
   * 恢复时跳过已经形成终态的前缀，并逐批核对编号与摘要，防止源被截断或改写。
   * 跳过期间不产生任何投递，只复算到检查点记录的已读位置。
   */
  async skipTo(checkpoint: { position: number; sequence: number; batches: ReadonlyArray<{ batch: string; digest: string | null }> }): Promise<void> {
    for (let i = 0; i < checkpoint.sequence; i++) {
      const record = await this.readBatch();
      const expected = checkpoint.batches[i];
      demand(record !== null, 'prefix-mismatch', this.mark, '源短于恢复位置');
      const row = record as BatchRecord;
      demand(row.sequence === i + 1 && row.batch === expected.batch && row.digest === expected.digest,
        'prefix-mismatch', row.byteRange.to, '恢复记录与源前缀不符');
    }
    demand(this.mark === checkpoint.position, 'prefix-mismatch', this.mark, '已读位置与恢复记录不符');
  }
}
