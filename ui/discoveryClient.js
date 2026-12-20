/**
 * Zero-npm browser discovery & signaling client.
 * Works automatically on any device via:
 *   1. BroadcastChannel (instant same-browser multi-tab discovery)
 *   2. Optional local Companion WebSocket (ws://127.0.0.1:41235) if running
 *   3. Optional cloud/LAN WebSocket signaling URL (?signal=wss://...) for auto Wi-Fi discovery
 */

function detectDeviceType() {
  const ua = navigator.userAgent || '';
  if (/Android/i.test(ua)) return 'Android';
  if (/iPhone|iPad|iPod/i.test(ua)) return 'iOS';
  if (/Windows/i.test(ua)) return 'Windows';
  if (/Mac/i.test(ua)) return 'macOS';
  if (/Linux/i.test(ua)) return 'Linux';
  return 'Browser';
}

export class DiscoveryClient extends EventTarget {
  constructor() {
    super();
    this.deviceId = crypto.randomUUID ? crypto.randomUUID() : `dev-${Math.random().toString(36).slice(2)}`;
    this.deviceName = `${detectDeviceType()}-${this.deviceId.slice(0, 4).toUpperCase()}`;
    this.deviceType = detectDeviceType();
    this.status = 'available';

    this.bcPeers = new Map();
    this.wsPeers = new Map();
    this.bc = null;
    this.ws = null;
    this.wsConnected = false;
  }

  getSelfInfo() {
    return {
      deviceId: this.deviceId,
      deviceName: this.deviceName,
      deviceType: this.deviceType,
      service: 'sheru_bhai',
      status: this.status,
    };
  }

  getPeers() {
    const merged = new Map();
    for (const [id, p] of this.bcPeers) merged.set(id, p);
    for (const [id, p] of this.wsPeers) merged.set(id, p);
    return Array.from(merged.values());
  }

  start() {
    this.dispatchEvent(new CustomEvent('self', { detail: this.getSelfInfo() }));
    this._startBroadcastChannel();
    this._connectOptionalWebSocket();
  }

  _startBroadcastChannel() {
    if (typeof BroadcastChannel === 'undefined') return;
    this.bc = new BroadcastChannel('sheru_bhai_lan');
    this.bc.onmessage = (e) => {
      const msg = e.data;
      if (!msg || msg.fromDeviceId === this.deviceId) return;

      if (msg.type === 'ANNOUNCE') {
        this.bcPeers.set(msg.self.deviceId, {
          ...msg.self,
          connection: 'Same Browser / LAN',
          via: 'bc',
          lastSeen: Date.now(),
        });
        this._emitPeers();
      } else if (msg.type === 'BYE') {
        this.bcPeers.delete(msg.fromDeviceId);
        this._emitPeers();
      } else if (msg.type === 'SIGNAL' && msg.targetDeviceId === this.deviceId) {
        this.dispatchEvent(new CustomEvent('signal', {
          detail: {
            fromDeviceId: msg.fromDeviceId,
            fromDeviceName: msg.fromDeviceName,
            payload: msg.payload,
          },
        }));
      }
    };

    const announce = () => {
      this.bc?.postMessage({ type: 'ANNOUNCE', fromDeviceId: this.deviceId, self: this.getSelfInfo() });
    };
    announce();
    setInterval(announce, 2500);
    setInterval(() => {
      const now = Date.now();
      let changed = false;
      for (const [id, p] of this.bcPeers) {
        if (now - p.lastSeen > 8000) { this.bcPeers.delete(id); changed = true; }
      }
      if (changed) this._emitPeers();
    }, 2000);

    window.addEventListener('beforeunload', () => {
      this.bc?.postMessage({ type: 'BYE', fromDeviceId: this.deviceId });
    });
  }

  _connectOptionalWebSocket() {
    const customUrl = new URLSearchParams(location.search).get('signal');
    const url = customUrl || 'ws://127.0.0.1:41235';
    try {
      this.ws = new WebSocket(url);
    } catch {
      return;
    }

    this.ws.addEventListener('open', () => {
      this.wsConnected = true;
      this.dispatchEvent(new CustomEvent('status', { detail: { mode: customUrl ? 'Signaling Server' : 'LAN Helper' } }));
    });

    this.ws.addEventListener('message', (e) => {
      let msg;
      try { msg = JSON.parse(e.data); } catch { return; }
      if (msg.type === 'WELCOME') {
        this.wsPeers.clear();
        for (const p of msg.peers || []) this.wsPeers.set(p.deviceId, { ...p, via: 'ws' });
        this._emitPeers();
      } else if (msg.type === 'PEERS_UPDATE') {
        this.wsPeers.clear();
        for (const p of msg.peers || []) this.wsPeers.set(p.deviceId, { ...p, via: 'ws' });
        this._emitPeers();
      } else if (msg.type === 'SIGNAL_RECEIVED') {
        this.dispatchEvent(new CustomEvent('signal', { detail: msg }));
      }
    });

    this.ws.addEventListener('close', () => {
      this.wsConnected = false;
      this.wsPeers.clear();
      this._emitPeers();
    });
  }

  refreshPeers() {
    this.bc?.postMessage({ type: 'ANNOUNCE', fromDeviceId: this.deviceId, self: this.getSelfInfo() });
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: 'REFRESH_PEERS' }));
    }
    this._emitPeers();
  }

  setStatus(status) {
    this.status = status;
    this.refreshPeers();
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: 'SET_STATUS', status }));
    }
  }

  sendSignal(targetDeviceId, payload) {
    if (this.bcPeers.has(targetDeviceId)) {
      this.bc?.postMessage({
        type: 'SIGNAL',
        fromDeviceId: this.deviceId,
        fromDeviceName: this.deviceName,
        targetDeviceId,
        payload,
      });
    } else if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: 'SIGNAL_SEND', targetDeviceId, payload }));
    }
  }

  _emitPeers() {
    this.dispatchEvent(new CustomEvent('peers', { detail: this.getPeers() }));
  }
}