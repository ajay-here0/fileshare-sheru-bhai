import dgram from 'node:dgram';
import os from 'node:os';
import { EventEmitter } from 'node:events';

export const MULTICAST_ADDR = '239.255.77.77';

function getTargets() {
  const set = new Set([MULTICAST_ADDR, '255.255.255.255']);
  for (const entries of Object.values(os.networkInterfaces())) {
    for (const iface of entries || []) {
      if (iface.family === 'IPv4' && !iface.internal && iface.netmask) {
        const ip = iface.address.split('.').map(Number);
        const mask = iface.netmask.split('.').map(Number);
        set.add(ip.map((p, i) => p | (~mask[i] & 255)).join('.'));
      }
    }
  }
  return Array.from(set);
}

export class LanDiscoveryService extends EventEmitter {
  constructor({ deviceId, deviceName, signalPort, port = 41234 }) {
    super();
    this.deviceId = deviceId;
    this.deviceName = deviceName;
    this.deviceType = os.platform() === 'win32' ? 'Windows' : os.platform() === 'linux' ? 'Linux' : os.platform();
    this.status = 'available';
    this.signalPort = signalPort;
    this.port = port;
    this.peers = new Map();
    this.socket = null;
  }

  getSelfInfo() {
    return {
      deviceId: this.deviceId,
      deviceName: this.deviceName,
      deviceType: this.deviceType,
      service: 'sheru_bhai',
      protocolVersion: 1,
      status: this.status,
      signalPort: this.signalPort,
    };
  }

  getPeers() {
    return Array.from(this.peers.values());
  }

  setStatus(status) {
    this.status = status;
    this.announce();
  }

  start() {
    return new Promise((resolve) => {
      this.socket = dgram.createSocket({ type: 'udp4', reuseAddr: true });
      this.socket.on('message', (msg, rinfo) => this._onPacket(msg, rinfo));
      this.socket.bind(this.port, () => {
        try { this.socket.setBroadcast(true); } catch {}
        try { this.socket.addMembership(MULTICAST_ADDR); this.socket.setMulticastLoopback(true); } catch {}
        this.announce();
        setInterval(() => this.announce(), 2500);
        setInterval(() => this._prune(), 2000);
        resolve();
      });
    });
  }

  announce() {
    if (!this.socket) return;
    const buf = Buffer.from(JSON.stringify(this.getSelfInfo()));
    for (const addr of getTargets()) {
      try { this.socket.send(buf, 0, buf.length, this.port, addr); } catch {}
    }
  }

  _onPacket(msg, rinfo) {
    let d;
    try { d = JSON.parse(msg.toString('utf8')); } catch { return; }
    if (!d || d.service !== 'sheru_bhai' || d.deviceId === this.deviceId) return;
    this.peers.set(d.deviceId, {
      deviceId: d.deviceId,
      deviceName: d.deviceName,
      deviceType: d.deviceType,
      status: d.status,
      connection: 'Local Wi-Fi',
      address: rinfo.address,
      signalPort: d.signalPort,
      lastSeen: Date.now(),
    });
    this.emit('peers-changed', this.getPeers());
  }

  _prune() {
    const now = Date.now();
    let changed = false;
    for (const [id, p] of this.peers) {
      if (now - p.lastSeen > 9000) { this.peers.delete(id); changed = true; }
    }
    if (changed) this.emit('peers-changed', this.getPeers());
  }
}