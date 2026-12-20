import {
  DEFAULT_CHUNK_SIZE,
  clampWindowSize,
  encodeChunkFrame,
  decodeChunkFrame,
  hashTransferId,
  compressRanges,
  expandRanges,
} from './protocol.js';
import { hashSourceStreaming } from './sha256.js';

export class SlidingWindowSender {
  constructor(options) {
    this.transferId = options.transferId;
    this.source = options.source;
    this.chunkSize = options.chunkSize || DEFAULT_CHUNK_SIZE;
    this.windowSize = clampWindowSize(options.windowSize ?? 25);
    this.maxRetries = options.maxRetries ?? 6;
    this.minTimeoutMs = options.minTimeoutMs ?? 350;
    this.maxTimeoutMs = options.maxTimeoutMs ?? 15000;
    this.sendBinary = options.sendBinary;
    this.sendControl = options.sendControl;
    this.canSend = options.canSend || (() => true);
    this.onProgress = options.onProgress || (() => {});

    this.totalChunks = Math.max(1, Math.ceil(this.source.size / this.chunkSize));
    this.acknowledged = new Set();
    this.inFlight = new Map();
    this.retransmitQueue = [];
    this.retryCounts = new Map();
    this.nextChunkId = 0;

    this.srtt = null;
    this.rttvar = null;
    this.rtoMs = options.initialTimeoutMs ?? 2500;

    this.ackedBytes = 0;
    this.retransmissions = 0;
    this.startedAt = null;
    this.speedSamples = [];
    this.state = 'idle';
    this.expectedSha256 = null;
    this._timer = null;
    this._pumping = false;

    this.donePromise = new Promise((resolve, reject) => {
      this._resolveDone = resolve;
      this._rejectDone = reject;
    });
  }

  async start(receivedRanges = null) {
    if (this.state === 'cancelled' || this.state === 'completed') return this.donePromise;

    if (receivedRanges?.length) {
      for (const id of expandRanges(receivedRanges)) {
        if (id >= 0 && id < this.totalChunks && !this.acknowledged.has(id)) {
          this.acknowledged.add(id);
          this.ackedBytes += this._chunkLength(id);
        }
      }
    }

    if (!this.expectedSha256) {
      this.state = 'hashing';
      this._emitProgress();
      this.expectedSha256 = await hashSourceStreaming(
        this.source.size,
        (offset, len) => this.source.readRange(offset, len)
      );
    }

    if (this.state === 'cancelled') return this.donePromise;

    this.startedAt = this.startedAt || Date.now();
    this.state = 'transferring';
    this.sendControl({
      type: 'TRANSFER_META',
      transferId: this.transferId,
      fileName: this.source.name,
      fileSize: this.source.size,
      fileType: this.source.type || 'application/octet-stream',
      chunkSize: this.chunkSize,
      totalChunks: this.totalChunks,
      sha256: this.expectedSha256,
      windowSize: this.windowSize,
    });

    this._startWatchdog();
    await this._pump();
    return this.donePromise;
  }

  pause() {
    if (this.state !== 'transferring') return;
    this.state = 'paused';
    this._stopWatchdog();
    this.sendControl({ type: 'TRANSFER_PAUSE', transferId: this.transferId });
    this._emitProgress();
  }

  resume(receivedRanges = null) {
    if (this.state !== 'paused') return;
    if (receivedRanges) {
      for (const id of expandRanges(receivedRanges)) {
        if (!this.acknowledged.has(id) && id >= 0 && id < this.totalChunks) {
          this.acknowledged.add(id);
          this.ackedBytes += this._chunkLength(id);
        }
        this.inFlight.delete(id);
      }
    }
    for (const id of this.inFlight.keys()) {
      if (!this.acknowledged.has(id) && !this.retransmitQueue.includes(id)) {
        this.retransmitQueue.push(id);
      }
    }
    this.inFlight.clear();
    this.state = 'transferring';
    this.sendControl({ type: 'TRANSFER_RESUME', transferId: this.transferId });
    this._startWatchdog();
    this._pump();
  }

  cancel(reason = 'Cancelled by sender') {
    if (this.state === 'completed' || this.state === 'cancelled') return;
    this._stopWatchdog();
    this.state = 'cancelled';
    this.sendControl({ type: 'TRANSFER_CANCEL', transferId: this.transferId, reason });
    this._emitProgress();
    this._rejectDone(new Error(reason));
  }

  notifyBufferLow() {
    if (this.state === 'transferring') this._pump();
  }

  handleControlMessage(msg) {
    if (!msg || msg.transferId !== this.transferId) return;
    if (msg.type === 'CHUNK_ACK') this._ackChunks([msg.chunkId]);
    else if (msg.type === 'CHUNK_ACK_BATCH') this._ackChunks(msg.chunkIds || []);
    else if (msg.type === 'CHUNK_NACK') {
      for (const id of msg.chunkIds || []) {
        if (!this.acknowledged.has(id)) {
          this.inFlight.delete(id);
          if (!this.retransmitQueue.includes(id)) this.retransmitQueue.push(id);
        }
      }
      if (this.state === 'transferring') this._pump();
    } else if (msg.type === 'RESUME_STATE') {
      this.resume(msg.receivedRanges || []);
    } else if (msg.type === 'TRANSFER_VERIFIED') {
      this._stopWatchdog();
      if (msg.ok) {
        this.state = 'completed';
        this._emitProgress();
        this._resolveDone(this.getStats());
      } else {
        this.state = 'failed';
        this._emitProgress();
        this._rejectDone(new Error('SHA-256 verification failed'));
      }
    } else if (msg.type === 'TRANSFER_CANCEL') {
      this._stopWatchdog();
      this.state = 'cancelled';
      this._emitProgress();
      this._rejectDone(new Error(msg.reason || 'Cancelled by receiver'));
    }
  }

  _ackChunks(chunkIds) {
    const now = Date.now();
    let newlyAckedBytes = 0;

    for (const id of chunkIds) {
      if (typeof id !== 'number' || id < 0 || id >= this.totalChunks) continue;
      const meta = this.inFlight.get(id);
      if (meta) {
        if (meta.retries === 0) this._updateRtt(now - meta.sentAt);
        this.inFlight.delete(id);
      }
      if (!this.acknowledged.has(id)) {
        this.acknowledged.add(id);
        const len = this._chunkLength(id);
        this.ackedBytes += len;
        newlyAckedBytes += len;
      }
    }

    if (newlyAckedBytes > 0) {
      this.speedSamples.push({ time: now, bytes: newlyAckedBytes });
      const cutoff = now - 3000;
      while (this.speedSamples.length && this.speedSamples[0].time < cutoff) this.speedSamples.shift();
    }

    this._emitProgress();

    if (this.acknowledged.size === this.totalChunks && this.state === 'transferring') {
      this._stopWatchdog();
      this.state = 'verifying';
      this.sendControl({
        type: 'TRANSFER_COMPLETE',
        transferId: this.transferId,
        sha256: this.expectedSha256,
        totalChunks: this.totalChunks,
      });
      this._emitProgress();
      return;
    }

    if (this.state === 'transferring') this._pump();
  }

  _updateRtt(sampleMs) {
    const s = Math.max(10, sampleMs);
    if (this.srtt === null) {
      this.srtt = s;
      this.rttvar = s / 2;
    } else {
      this.rttvar = 0.75 * this.rttvar + 0.25 * Math.abs(this.srtt - s);
      this.srtt = 0.875 * this.srtt + 0.125 * s;
    }
    this.rtoMs = Math.min(this.maxTimeoutMs, Math.max(this.minTimeoutMs, Math.round(this.srtt + 4 * this.rttvar)));
  }

  async _pump() {
    if (this._pumping || this.state !== 'transferring') return;
    this._pumping = true;
    try {
      while (this.state === 'transferring' && this.inFlight.size < this.windowSize) {
        if (!this.canSend()) break;

        let chunkId = null;
        let isRetransmit = false;

        while (this.retransmitQueue.length) {
          const candidate = this.retransmitQueue.shift();
          if (!this.acknowledged.has(candidate) && !this.inFlight.has(candidate)) {
            chunkId = candidate;
            isRetransmit = true;
            break;
          }
        }

        if (chunkId === null) {
          while (
            this.nextChunkId < this.totalChunks &&
            (this.acknowledged.has(this.nextChunkId) || this.inFlight.has(this.nextChunkId))
          ) {
            this.nextChunkId++;
          }
          if (this.nextChunkId < this.totalChunks) chunkId = this.nextChunkId++;
        }

        if (chunkId === null) break;

        const offset = chunkId * this.chunkSize;
        const length = this._chunkLength(chunkId);
        this.inFlight.set(chunkId, {
          sentAt: Date.now(),
          retries: isRetransmit ? (this.retryCounts.get(chunkId) || 0) : 0,
        });

        const payload = await this.source.readRange(offset, length);
        if (this.state !== 'transferring') {
          this.inFlight.delete(chunkId);
          break;
        }

        const frame = encodeChunkFrame({
          transferId: this.transferId,
          chunkId,
          offset,
          payload,
          retransmit: isRetransmit,
        });
        const entry = this.inFlight.get(chunkId);
        if (entry) entry.sentAt = Date.now();
        this.sendBinary(frame);
        this._emitProgress();
      }
    } catch (err) {
      this._stopWatchdog();
      this.state = 'failed';
      this._rejectDone(err);
    } finally {
      this._pumping = false;
    }
  }

  _startWatchdog() {
    this._stopWatchdog();
    const tick = Math.max(50, Math.min(200, Math.floor(this.minTimeoutMs / 2)));
    this._timer = setInterval(() => this._checkTimeouts(), tick);
  }

  _stopWatchdog() {
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }
  }

  _checkTimeouts() {
    if (this.state !== 'transferring') return;
    const now = Date.now();
    let timedOut = false;

    for (const [id, meta] of Array.from(this.inFlight.entries())) {
      if (this.acknowledged.has(id)) {
        this.inFlight.delete(id);
        continue;
      }
      if (now - meta.sentAt >= this.rtoMs) {
        const nextRetry = (this.retryCounts.get(id) || 0) + 1;
        if (nextRetry > this.maxRetries) {
          this._stopWatchdog();
          this.state = 'failed';
          this._emitProgress();
          this._rejectDone(new Error(`Chunk ${id} exceeded max retries`));
          return;
        }
        this.retryCounts.set(id, nextRetry);
        this.retransmissions += 1;
        this.inFlight.delete(id);
        if (!this.retransmitQueue.includes(id)) this.retransmitQueue.push(id);
        timedOut = true;
      }
    }

    if (timedOut) {
      this.rtoMs = Math.min(this.maxTimeoutMs, Math.round(this.rtoMs * 1.35));
      this._emitProgress();
      this._pump();
    }
  }

  _chunkLength(chunkId) {
    if (this.source.size === 0) return 0;
    return Math.min(this.chunkSize, Math.max(0, this.source.size - chunkId * this.chunkSize));
  }

  getStats() {
    const now = Date.now();
    const elapsedSec = this.startedAt ? Math.max(0.001, (now - this.startedAt) / 1000) : 0;
    const windowBytes = this.speedSamples.reduce((s, x) => s + x.bytes, 0);
    const span = this.speedSamples.length > 1
      ? Math.max(0.1, (now - this.speedSamples[0].time) / 1000)
      : Math.max(0.25, elapsedSec);
    const speedBps = this.speedSamples.length ? windowBytes / span : (elapsedSec > 0 ? this.ackedBytes / elapsedSec : 0);
    const remaining = Math.max(0, this.source.size - this.ackedBytes);

    return {
      transferId: this.transferId,
      state: this.state,
      fileName: this.source.name,
      fileSize: this.source.size,
      ackedBytes: this.ackedBytes,
      totalChunks: this.totalChunks,
      activeWindow: this.inFlight.size,
      windowCapacity: this.windowSize,
      retransmissions: this.retransmissions,
      rtoMs: this.rtoMs,
      speedBps,
      etaSeconds: speedBps > 0 ? Math.ceil(remaining / speedBps) : null,
      progress: this.source.size > 0 ? Math.min(100, (this.ackedBytes / this.source.size) * 100) : 100,
      sha256: this.expectedSha256,
    };
  }

  _emitProgress() {
    this.onProgress(this.getStats());
  }
}

export class SlidingWindowReceiver {
  constructor(options) {
    this.transferId = options.transferId;
    this.expectedTag = hashTransferId(options.transferId);
    this.sink = options.sink;
    this.sendControl = options.sendControl;
    this.ackBatchSize = options.ackBatchSize ?? 4;
    this.ackFlushMs = options.ackFlushMs ?? 25;
    this.onProgress = options.onProgress || (() => {});

    this.meta = null;
    this.receivedChunks = new Set();
    this.receivedBytes = 0;
    this.duplicateChunks = 0;
    this.startedAt = null;
    this.state = 'waiting';
    this._pendingAcks = [];
    this._ackTimer = null;
    this._writeQueue = Promise.resolve();

    this.donePromise = new Promise((resolve, reject) => {
      this._resolveDone = resolve;
      this._rejectDone = reject;
    });
  }

  getReceivedRanges() {
    return compressRanges(this.receivedChunks);
  }

  handleControlMessage(msg) {
    if (!msg || msg.transferId !== this.transferId) return;
    if (msg.type === 'TRANSFER_META') {
      this.meta = msg;
      this.startedAt = this.startedAt || Date.now();
      this.state = 'receiving';
      this._emitProgress();
    } else if (msg.type === 'TRANSFER_PAUSE') {
      this._flushAcks();
      this.state = 'paused';
      this._emitProgress();
    } else if (msg.type === 'TRANSFER_RESUME') {
      this.state = 'receiving';
      this.sendControl({
        type: 'RESUME_STATE',
        transferId: this.transferId,
        receivedRanges: this.getReceivedRanges(),
      });
      this._emitProgress();
    } else if (msg.type === 'TRANSFER_COMPLETE') {
      this._flushAcks();
      this._writeQueue = this._writeQueue.then(() => this._verifyAndFinalize(msg.sha256));
    } else if (msg.type === 'TRANSFER_CANCEL') {
      this._clearAckTimer();
      this.state = 'cancelled';
      this._emitProgress();
      this._rejectDone(new Error(msg.reason || 'Cancelled by sender'));
    }
  }

  handleBinaryFrame(buffer) {
    if (['cancelled', 'completed', 'failed'].includes(this.state)) return;
    let frame;
    try {
      frame = decodeChunkFrame(buffer);
    } catch {
      return;
    }
    if (frame.transferTag !== this.expectedTag) return;

    if (this.receivedChunks.has(frame.chunkId)) {
      this.duplicateChunks += 1;
      this._queueAck(frame.chunkId);
      return;
    }

    this._writeQueue = this._writeQueue
      .then(async () => {
        if (this.state === 'cancelled' || this.state === 'failed') return;
        if (this.receivedChunks.has(frame.chunkId)) {
          this.duplicateChunks += 1;
          this._queueAck(frame.chunkId);
          return;
        }
        await this.sink.writeAt(frame.offset, frame.payload);
        this.receivedChunks.add(frame.chunkId);
        this.receivedBytes += frame.size;
        this._queueAck(frame.chunkId);
        this._emitProgress();
      })
      .catch((err) => {
        this._clearAckTimer();
        this.state = 'failed';
        this._rejectDone(err);
      });
  }

  cancel(reason = 'Cancelled by receiver') {
    if (this.state === 'completed' || this.state === 'cancelled') return;
    this._clearAckTimer();
    this.state = 'cancelled';
    this.sendControl({ type: 'TRANSFER_CANCEL', transferId: this.transferId, reason });
    this._emitProgress();
    this._rejectDone(new Error(reason));
  }

  _queueAck(chunkId) {
    this._pendingAcks.push(chunkId);
    if (this._pendingAcks.length >= this.ackBatchSize) this._flushAcks();
    else if (!this._ackTimer) this._ackTimer = setTimeout(() => this._flushAcks(), this.ackFlushMs);
  }

  _flushAcks() {
    this._clearAckTimer();
    if (!this._pendingAcks.length) return;
    const batch = this._pendingAcks.splice(0);
    this.sendControl(
      batch.length === 1
        ? { type: 'CHUNK_ACK', transferId: this.transferId, chunkId: batch[0], status: 'received' }
        : { type: 'CHUNK_ACK_BATCH', transferId: this.transferId, chunkIds: batch, status: 'received' }
    );
  }

  _clearAckTimer() {
    if (this._ackTimer) {
      clearTimeout(this._ackTimer);
      this._ackTimer = null;
    }
  }

  async _verifyAndFinalize(expectedSha256) {
    if (!this.meta) return;
    this.state = 'verifying';
    this._emitProgress();

    const missing = [];
    for (let i = 0; i < this.meta.totalChunks; i++) {
      if (!this.receivedChunks.has(i)) missing.push(i);
    }
    if (missing.length) {
      this.state = 'receiving';
      this.sendControl({ type: 'CHUNK_NACK', transferId: this.transferId, chunkIds: missing });
      return;
    }

    const actualSha256 = await hashSourceStreaming(
      this.meta.fileSize,
      (offset, len) => this.sink.readRange(offset, len)
    );
    const ok = actualSha256 === (expectedSha256 || this.meta.sha256);
    if (ok && this.sink.finalize) await this.sink.finalize();

    this.sendControl({ type: 'TRANSFER_VERIFIED', transferId: this.transferId, ok, sha256: actualSha256 });
    if (ok) {
      this.state = 'completed';
      this._emitProgress();
      this._resolveDone(this.getStats(actualSha256));
    } else {
      this.state = 'failed';
      this._emitProgress();
      this._rejectDone(new Error('SHA-256 verification failed'));
    }
  }

  getStats(sha256 = null) {
    const fileSize = this.meta?.fileSize || 0;
    const elapsed = this.startedAt ? Math.max(0.001, (Date.now() - this.startedAt) / 1000) : 0;
    return {
      transferId: this.transferId,
      state: this.state,
      fileName: this.meta?.fileName || '',
      fileSize,
      receivedBytes: this.receivedBytes,
      duplicateChunks: this.duplicateChunks,
      speedBps: elapsed > 0 ? this.receivedBytes / elapsed : 0,
      progress: fileSize > 0 ? Math.min(100, (this.receivedBytes / fileSize) * 100) : 100,
      sha256: sha256 || this.meta?.sha256 || null,
    };
  }

  _emitProgress() {
    this.onProgress(this.getStats());
  }
}