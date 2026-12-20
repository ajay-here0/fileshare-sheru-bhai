import http from 'node:http';
import crypto from 'node:crypto';
import os from 'node:os';
import { attachWebSocketServer } from './wsServer.js';
import { LanDiscoveryService } from './discovery.js';

const WS_PORT = Number(process.env.SHERU_WS_PORT || 41235);
const SIGNAL_PORT = Number(process.env.SHERU_SIGNAL_PORT || 41236);
const deviceId = crypto.randomUUID();
const deviceName = process.env.SHERU_DEVICE_NAME || os.hostname();
const wsClients = new Set();

function broadcast(obj) {
  const txt = JSON.stringify(obj);
  for (const c of wsClients) c.sendText(txt);
}

// 1. LAN HTTP signaling receiver
const signalServer = http.createServer((req, res) => {
  if (req.method !== 'POST' || req.url !== '/signal') { res.writeHead(404); return res.end(); }
  let body = '';
  req.on('data', (c) => (body += c));
  req.on('end', () => {
    try {
      const env = JSON.parse(body);
      broadcast({ type: 'SIGNAL_RECEIVED', ...env });
      res.writeHead(200); res.end('{"ok":true}');
    } catch {
      res.writeHead(400); res.end();
    }
  });
});

signalServer.listen(SIGNAL_PORT, '0.0.0.0', async () => {
  // 2. UDP LAN discovery
  const discovery = new LanDiscoveryService({ deviceId, deviceName, signalPort: SIGNAL_PORT });
  discovery.on('peers-changed', (peers) => broadcast({ type: 'PEERS_UPDATE', peers }));
  await discovery.start();

  // 3. Loopback-only WebSocket bridge for browser UI
  const wsHttp = http.createServer((req, res) => { res.writeHead(404); res.end(); });
  attachWebSocketServer(wsHttp, {
    onConnection(client) {
      wsClients.add(client);
      client.sendJson({ type: 'WELCOME', self: discovery.getSelfInfo(), peers: discovery.getPeers() });

      client.on('message', (raw) => {
        let msg;
        try { msg = JSON.parse(raw); } catch { return; }
        if (msg.type === 'REFRESH_PEERS') {
          discovery.announce();
          client.sendJson({ type: 'PEERS_UPDATE', peers: discovery.getPeers() });
        } else if (msg.type === 'SET_STATUS') {
          discovery.setStatus(msg.status === 'busy' ? 'busy' : 'available');
        } else if (msg.type === 'SIGNAL_SEND') {
          const peer = discovery.peers.get(msg.targetDeviceId);
          if (!peer) return;
          const body = JSON.stringify({
            fromDeviceId: deviceId,
            fromDeviceName: deviceName,
            payload: msg.payload,
          });
          const req = http.request({
            hostname: peer.address,
            port: peer.signalPort,
            path: '/signal',
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) },
          });
          req.on('error', () => {});
          req.write(body);
          req.end();
        }
      });

      client.on('close', () => wsClients.delete(client));
    },
  });

  wsHttp.listen(WS_PORT, '127.0.0.1', () => {
    console.log(`sheru_bhai Companion running for "${deviceName}"`);
    console.log(`  Browser WS : ws://127.0.0.1:${WS_PORT}`);
    console.log(`  LAN Signal : http://0.0.0.0:${SIGNAL_PORT}/signal`);
  });
});