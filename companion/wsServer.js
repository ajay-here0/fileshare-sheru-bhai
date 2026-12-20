import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

class WebSocketClient extends EventEmitter {
  constructor(socket) {
    super();
    this.socket = socket;
    this.closed = false;
    this._buf = Buffer.alloc(0);
    socket.on('data', (c) => this._onData(c));
    socket.on('close', () => this._close());
    socket.on('error', () => this._close());
  }

  sendText(text) {
    if (this.closed || this.socket.destroyed) return;
    this._sendFrame(0x1, Buffer.from(String(text), 'utf8'));
  }

  sendJson(obj) { this.sendText(JSON.stringify(obj)); }

  _sendFrame(opcode, payload) {
    const len = payload.length;
    let h;
    if (len < 126) { h = Buffer.from([0x80 | opcode, len]); }
    else if (len < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | opcode; h[1] = 126; h.writeUInt16BE(len, 2); }
    else { h = Buffer.alloc(10); h[0] = 0x80 | opcode; h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
    this.socket.write(Buffer.concat([h, payload]));
  }

  _onData(chunk) {
    this._buf = Buffer.concat([this._buf, chunk]);
    while (this._buf.length >= 2) {
      const opcode = this._buf[0] & 0x0f;
      const masked = Boolean(this._buf[1] & 0x80);
      let len = this._buf[1] & 0x7f;
      let offset = 2;
      if (len === 126) { if (this._buf.length < 4) return; len = this._buf.readUInt16BE(2); offset = 4; }
      else if (len === 127) { if (this._buf.length < 10) return; len = Number(this._buf.readBigUInt64BE(2)); offset = 10; }
      const maskLen = masked ? 4 : 0;
      if (this._buf.length < offset + maskLen + len) return;
      const mask = masked ? this._buf.subarray(offset, offset + 4) : null;
      offset += maskLen;
      const payload = Buffer.from(this._buf.subarray(offset, offset + len));
      this._buf = this._buf.subarray(offset + len);
      if (masked) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      if (opcode === 0x8) return this._close();
      if (opcode === 0x9) this._sendFrame(0xa, payload);
      if (opcode === 0x1) this.emit('message', payload.toString('utf8'));
    }
  }

  _close() {
    if (this.closed) return;
    this.closed = true;
    this.emit('close');
  }
}

export function attachWebSocketServer(httpServer, { onConnection }) {
  httpServer.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key'];
    if (!key) return socket.destroy();
    const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`
    );
    onConnection(new WebSocketClient(socket), req);
  });
}