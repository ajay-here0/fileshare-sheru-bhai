export class CompanionClient extends EventTarget {
  constructor({ url = 'ws://127.0.0.1:41235', token = '' } = {}) {
    super();
    this.baseUrl = url;
    this.token = token;
    this.ws = null;
    this.connected = false;
    this._reconnectTimer = null;
  }

  connect() {
    const url = this.token ? `${this.baseUrl}?token=${encodeURIComponent(this.token)}` : this.baseUrl;
    try { this.ws = new WebSocket(url); } catch { return this._scheduleReconnect(); }

    this.ws.addEventListener('open', () => {
      this.connected = true;
      this.dispatchEvent(new CustomEvent('status', { detail: { connected: true } }));
    });

    this.ws.addEventListener('message', (e) => {
      let msg;
      try { msg = JSON.parse(e.data); } catch { return; }
      if (msg.type === 'WELCOME') {
        this.dispatchEvent(new CustomEvent('self', { detail: msg.self }));
        this.dispatchEvent(new CustomEvent('peers', { detail: msg.peers || [] }));
      } else if (msg.type === 'PEERS_UPDATE') {
        this.dispatchEvent(new CustomEvent('peers', { detail: msg.peers || [] }));
      } else if (msg.type === 'SIGNAL_RECEIVED') {
        this.dispatchEvent(new CustomEvent('signal', { detail: msg }));
      }
    });

    this.ws.addEventListener('close', () => {
      if (this.connected) {
        this.connected = false;
        this.dispatchEvent(new CustomEvent('status', { detail: { connected: false } }));
      }
      this._scheduleReconnect();
    });
  }

  _scheduleReconnect() {
    if (this._reconnectTimer) return;
    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = null;
      this.connect();
    }, 3000);
  }

  refreshPeers() { this._send({ type: 'REFRESH_PEERS' }); }
  setStatus(status) { this._send({ type: 'SET_STATUS', status }); }
  sendSignal(targetDeviceId, payload) { this._send({ type: 'SIGNAL_SEND', targetDeviceId, payload }); }

  _send(obj) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) this.ws.send(JSON.stringify(obj));
  }
}