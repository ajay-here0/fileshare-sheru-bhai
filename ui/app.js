import { DEFAULT_CHUNK_SIZE, clampWindowSize } from '../engine/protocol.js';
import { SlidingWindowSender, SlidingWindowReceiver } from '../engine/slidingWindow.js';
import { sha256Bytes } from '../engine/sha256.js';
import {
  createBrowserFileSource,
  createReceiverSink,
  saveHistoryEntry,
  listHistoryEntries,
  clearHistoryEntries,
} from '../engine/storage.js';

const HIGH_WATER = 8 * 1024 * 1024;
const MQTT_BROKER = 'wss://broker.emqx.io:8084/mqtt';

function detectDeviceType() {
  const ua = navigator.userAgent || '';
  if (/Android/i.test(ua)) return 'Android Phone';
  if (/iPhone|iPad|iPod/i.test(ua)) return 'iPhone / iPad';
  if (/Windows/i.test(ua)) return 'Windows Laptop';
  if (/Mac/i.test(ua)) return 'Mac';
  if (/Linux/i.test(ua)) return 'Linux Laptop';
  return 'Device';
}

// Persistent deviceId in localStorage -> multiple tabs on the SAME laptop share this ID and ignore each other!
function getPersistentDeviceId() {
  let id = localStorage.getItem('sheru_device_id');
  if (!id) {
    id = (crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2) + Date.now().toString(36));
    localStorage.setItem('sheru_device_id', id);
  }
  return id;
}

const myDeviceId = getPersistentDeviceId();
const myDeviceType = detectDeviceType();
const myDeviceName = `${myDeviceType} (${myDeviceId.slice(0, 4).toUpperCase()})`;
const myPeerId = `sherubhai-${myDeviceId.slice(0, 8)}-${Math.random().toString(36).slice(2, 6)}`;

const state = {
  peers: new Map(), // deviceId -> peer info (never includes myDeviceId)
  peer: null,
  mqttClient: null,
  roomTopic: null,
  conn: null,
  connectedPeer: null,
  selectedFiles: [],
  windowSize: 25,
  activeSender: null,
  activeReceiver: null,
  pendingOffer: null,
  autoSendOnConnect: false,
};

const $ = (id) => document.getElementById(id);
const views = {
  nearby: $('view-nearby'),
  select: $('view-select'),
  transfer: $('view-transfer'),
  history: $('view-history'),
};

function fmtBytes(b) {
  if (!b) return '0 B';
  const u = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(u.length - 1, Math.floor(Math.log(b) / Math.log(1024)));
  return `${(b / 1024 ** i).toFixed(i ? 2 : 0)} ${u[i]}`;
}

function fmtTime(sec) {
  if (sec == null || !Number.isFinite(sec)) return '--:--';
  const s = Math.max(0, Math.round(sec));
  return `${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}`;
}

function isConnected() {
  return Boolean(state.conn && state.conn.open && state.connectedPeer);
}

function updateConnUI() {
  if (isConnected()) {
    $('conn-pill').textContent = `Connected: ${state.connectedPeer.deviceName}`;
    $('conn-pill').className = 'pill pill-ok';
    $('target-device-meta').textContent = `Connected to ${state.connectedPeer.deviceName} — ready to send directly.`;
    $('transfer-conn-badge').textContent = 'Direct WebRTC';
    $('transfer-conn-badge').className = 'pill pill-ok';
  } else {
    $('conn-pill').textContent = 'Not Connected';
    $('conn-pill').className = 'pill pill-warn';
    $('target-device-meta').textContent = 'Not connected to any device yet — clicking Send will check nearby devices.';
    $('transfer-conn-badge').textContent = 'Idle';
    $('transfer-conn-badge').className = 'pill pill-neutral';
  }
  renderPeers();
}

function switchView(name) {
  Object.entries(views).forEach(([k, el]) => el.classList.toggle('active', k === name));
  document.querySelectorAll('.nav-tab').forEach((t) => t.classList.toggle('active', t.dataset.view === name));
  if (name === 'history') renderHistory();
}

if ('serviceWorker' in navigator) {
  navigator.serviceWorker.register('../sw.js').catch(() => {});
}

// 1. Detect shared Wi-Fi network (devices on the same router share the same public IP)
async function getWifiRoomHash() {
  try {
    const res = await fetch('https://api.ipify.org?format=json', { cache: 'no-store' });
    const { ip } = await res.json();
    const hash = sha256Bytes(new TextEncoder().encode(`sheru_bhai_wifi:${ip}`));
    return hash.slice(0, 24);
  } catch {
    return 'default-lan-room';
  }
}

// 2. Start PeerJS (direct WebRTC P2P) + Automatic Same-Wi-Fi Presence
async function startAutoDiscovery() {
  $('self-device-label').textContent = `This device: ${myDeviceName} · Detecting Wi-Fi…`;

  const peer = new window.Peer(myPeerId);
  state.peer = peer;

  peer.on('open', async () => {
    const roomHash = await getWifiRoomHash();
    state.roomTopic = `sherubhai/wifi/${roomHash}`;

    const client = window.mqtt.connect(MQTT_BROKER, {
      clientId: `sb-${Math.random().toString(36).slice(2, 10)}`,
      clean: true,
    });
    state.mqttClient = client;

    client.on('connect', () => {
      $('net-pill').textContent = 'Same Wi-Fi Active';
      $('net-pill').className = 'pill pill-ok';
      $('self-device-label').textContent = `This device: ${myDeviceName} · Visible on same Wi-Fi`;
      client.subscribe(state.roomTopic);
      announcePresence();
      setInterval(announcePresence, 3000);
    });

    client.on('message', (_topic, payloadBuf) => {
      let msg;
      try { msg = JSON.parse(payloadBuf.toString()); } catch { return; }
      // Ignore our own device (including any other tabs open on the same laptop!)
      if (!msg || !msg.deviceId || msg.deviceId === myDeviceId) return;

      if (msg.type === 'BYE') {
        state.peers.delete(msg.deviceId);
        renderPeers();
        return;
      }

      if (msg.type === 'HELLO') {
        state.peers.set(msg.deviceId, {
          deviceId: msg.deviceId,
          peerId: msg.peerId,
          deviceName: msg.deviceName,
          deviceType: msg.deviceType,
          lastSeen: Date.now(),
        });
        renderPeers();
      }
    });

    // Remove peers that went offline (> 9 seconds without heartbeat)
    setInterval(() => {
      const now = Date.now();
      let changed = false;
      for (const [id, p] of state.peers) {
        if (now - p.lastSeen > 9000) { state.peers.delete(id); changed = true; }
      }
      if (changed) renderPeers();
    }, 2000);

    window.addEventListener('beforeunload', () => {
      if (state.mqttClient?.connected && state.roomTopic) {
        state.mqttClient.publish(state.roomTopic, JSON.stringify({ type: 'BYE', deviceId: myDeviceId }));
      }
    });
  });

  peer.on('connection', (conn) => {
    attachConnection(conn, {
      deviceId: conn.metadata?.deviceId || conn.peer,
      deviceName: conn.metadata?.deviceName || 'Nearby Device',
      deviceType: conn.metadata?.deviceType || 'Device',
      peerId: conn.peer,
    });
  });
}

function announcePresence() {
  if (!state.mqttClient?.connected || !state.roomTopic) return;
  state.mqttClient.publish(
    state.roomTopic,
    JSON.stringify({
      type: 'HELLO',
      deviceId: myDeviceId,
      peerId: myPeerId,
      deviceName: myDeviceName,
      deviceType: myDeviceType,
    })
  );
}

function connectToPeer(peerInfo, autoSend = false) {
  state.autoSendOnConnect = autoSend;
  $('conn-pill').textContent = `Connecting to ${peerInfo.deviceName}…`;
  $('conn-pill').className = 'pill pill-info';

  const conn = state.peer.connect(peerInfo.peerId, {
    serialization: 'raw',
    metadata: { deviceId: myDeviceId, deviceName: myDeviceName, deviceType: myDeviceType },
  });
  attachConnection(conn, peerInfo);
}

function attachConnection(conn, peerInfo) {
  if (state.conn && state.conn !== conn) {
    try { state.conn.close(); } catch {}
  }
  state.conn = conn;
  state.connectedPeer = peerInfo;

  conn.on('open', () => {
    const dc = conn.dataChannel;
    if (dc) {
      dc.binaryType = 'arraybuffer';
      dc.bufferedAmountLowThreshold = 2 * 1024 * 1024;
      dc.onbufferedamountlow = () => state.activeSender?.notifyBufferLow();
    }
    $('device-picker-modal').classList.add('hidden');
    updateConnUI();

    if (state.autoSendOnConnect && state.selectedFiles.length > 0) {
      state.autoSendOnConnect = false;
      sendFileOffer(state.selectedFiles[0]);
    }
  });

  conn.on('data', async (data) => {
    if (typeof data === 'string') {
      let msg;
      try { msg = JSON.parse(data); } catch { return; }
      if (msg.type === 'FILE_OFFER') {
        state.pendingOffer = msg;
        $('rx-sender-name').textContent = state.connectedPeer?.deviceName || 'Nearby Device';
        $('rx-file-name').textContent = msg.fileName;
        $('rx-file-size').textContent = fmtBytes(msg.fileSize);
        $('rx-file-type').textContent = msg.fileType || 'Unknown';
        $('receive-modal').classList.remove('hidden');
        return;
      }
      if (msg.type === 'FILE_ACCEPTED' && state.activeSender?.transferId === msg.transferId) {
        state.activeSender.start().catch(() => {});
        return;
      }
      if (msg.type === 'FILE_REJECTED' && state.activeSender?.transferId === msg.transferId) {
        state.activeSender.cancel('Rejected by receiver');
        return;
      }
      state.activeSender?.handleControlMessage(msg);
      state.activeReceiver?.handleControlMessage(msg);
    } else if (data instanceof ArrayBuffer) {
      state.activeReceiver?.handleBinaryFrame(data);
    } else if (data instanceof Blob) {
      state.activeReceiver?.handleBinaryFrame(await data.arrayBuffer());
    }
  });

  conn.on('close', () => {
    state.conn = null;
    state.connectedPeer = null;
    updateConnUI();
  });
}

startAutoDiscovery();

// Screen A: Nearby Devices Grid
function renderPeers() {
  const q = ($('peer-search').value || '').toLowerCase();
  const list = Array.from(state.peers.values()).filter(
    (p) => !q || p.deviceName.toLowerCase().includes(q) || p.deviceType.toLowerCase().includes(q)
  );
  $('device-grid').innerHTML = '';

  if (list.length === 0) {
    const empty = document.createElement('div');
    empty.className = 'panel empty-state';
    empty.style.gridColumn = '1 / -1';
    empty.innerHTML = `
      <div class="strong">No other devices found on this Wi-Fi</div>
      <p class="muted">Open this site on your phone or another laptop connected to the same Wi-Fi and it will appear here automatically.</p>
    `;
    $('device-grid').appendChild(empty);
    return;
  }

  for (const peer of list) {
    const connected = isConnected() && state.connectedPeer.deviceId === peer.deviceId;
    const card = document.createElement('div');
    card.className = 'device-card';
    card.innerHTML = `
      <div class="device-card-top">
        <div><div class="strong"></div><div class="muted">${peer.deviceType}</div></div>
        <span class="pill ${connected ? 'pill-ok' : 'pill-info'}">${connected ? 'Connected' : 'Same Wi-Fi'}</span>
      </div>
      <button class="btn btn-primary">${connected ? 'Send Files' : 'Connect & Send'}</button>
    `;
    card.querySelector('.strong').textContent = peer.deviceName;
    card.querySelector('button').onclick = () => {
      if (!connected) connectToPeer(peer, false);
      switchView('select');
    };
    $('device-grid').appendChild(card);
  }
}
renderPeers();
updateConnUI();

// File Selection + Strict Connection Check Before Sending
function renderSelectedFiles() {
  $('file-list-wrap').classList.toggle('hidden', !state.selectedFiles.length);
  $('btn-start-send').disabled = !state.selectedFiles.length;
  const total = state.selectedFiles.reduce((s, f) => s + f.size, 0);
  $('file-summary').textContent = `${state.selectedFiles.length} file(s) · ${fmtBytes(total)}`;
  $('file-list').innerHTML = '';
  state.selectedFiles.forEach((f, idx) => {
    const li = document.createElement('li');
    li.innerHTML = `<div><div class="strong"></div><div class="muted">${fmtBytes(f.size)}</div></div><button class="btn-link danger">Remove</button>`;
    li.querySelector('.strong').textContent = f.name;
    li.querySelector('button').onclick = () => { state.selectedFiles.splice(idx, 1); renderSelectedFiles(); };
    $('file-list').appendChild(li);
  });
}

$('dropzone').onclick = () => $('file-input').click();
$('dropzone').ondragover = (e) => { e.preventDefault(); $('dropzone').classList.add('dragover'); };
$('dropzone').ondragleave = () => $('dropzone').classList.remove('dragover');
$('dropzone').ondrop = (e) => {
  e.preventDefault();
  $('dropzone').classList.remove('dragover');
  state.selectedFiles.push(...Array.from(e.dataTransfer.files));
  renderSelectedFiles();
};
$('file-input').onchange = (e) => {
  state.selectedFiles.push(...Array.from(e.target.files));
  e.target.value = '';
  renderSelectedFiles();
};
$('btn-clear-files').onclick = () => { state.selectedFiles = []; renderSelectedFiles(); };

$('window-slider').oninput = () => {
  state.windowSize = clampWindowSize($('window-slider').value);
  $('window-readout').textContent = `${state.windowSize} chunks (${((state.windowSize * DEFAULT_CHUNK_SIZE) / 1048576).toFixed(1)} MiB)`;
};

$('btn-start-send').onclick = () => {
  if (!state.selectedFiles.length) return;
  if (isConnected()) {
    sendFileOffer(state.selectedFiles[0]);
    return;
  }
  openDevicePickerModal();
};

function openDevicePickerModal() {
  const listEl = $('picker-device-list');
  listEl.innerHTML = '';
  const peers = Array.from(state.peers.values());

  if (peers.length === 0) {
    $('picker-title').textContent = 'No device found to send';
    $('picker-desc').textContent = 'No other device was found on the same Wi-Fi network. Open this site on your phone or laptop and click Refresh Scan.';
  } else {
    $('picker-title').textContent = 'Select a Device to Connect & Send';
    $('picker-desc').textContent = 'You are not connected yet. Pick a device on your Wi-Fi to connect first:';
    for (const peer of peers) {
      const row = document.createElement('div');
      row.className = 'picker-item';
      row.innerHTML = `
        <div><div class="strong"></div><div class="muted">${peer.deviceType} · Same Wi-Fi</div></div>
        <button class="btn btn-primary">Connect & Send</button>
      `;
      row.querySelector('.strong').textContent = peer.deviceName;
      row.querySelector('button').onclick = () => connectToPeer(peer, true);
      listEl.appendChild(row);
    }
  }
  $('device-picker-modal').classList.remove('hidden');
}

$('btn-picker-close').onclick = () => $('device-picker-modal').classList.add('hidden');
$('btn-picker-refresh').onclick = () => { announcePresence(); openDevicePickerModal(); };

async function sendFileOffer(file) {
  if (!isConnected()) return openDevicePickerModal();
  const transferId = `tx-${Date.now()}`;
  const startedAt = Date.now();
  const peerName = state.connectedPeer.deviceName;

  switchView('transfer');

  const sender = new SlidingWindowSender({
    transferId,
    source: createBrowserFileSource(file),
    windowSize: state.windowSize,
    sendBinary: (frame) => state.conn.send(frame),
    sendControl: (msg) => state.conn.send(JSON.stringify(msg)),
    canSend: () => isConnected() && (state.conn.dataChannel?.bufferedAmount ?? 0) < HIGH_WATER,
    onProgress: (s) => updateTransferUI(peerName, 'send', s),
  });
  state.activeSender = sender;

  state.conn.send(JSON.stringify({
    type: 'FILE_OFFER',
    transferId,
    fileName: file.name,
    fileSize: file.size,
    fileType: file.type || 'application/octet-stream',
  }));
  updateTransferUI(peerName, 'send', { ...sender.getStats(), state: 'awaiting acceptance' });

  try {
    await sender.donePromise;
    await saveHistoryEntry({ id: transferId, direction: 'Sent', fileName: file.name, fileSize: file.size, deviceName: peerName, status: 'Verified', durationSec: (Date.now() - startedAt) / 1000, timestamp: Date.now() });
  } catch (err) {
    await saveHistoryEntry({ id: transferId, direction: 'Sent', fileName: file.name, fileSize: file.size, deviceName: peerName, status: err.message, durationSec: (Date.now() - startedAt) / 1000, timestamp: Date.now() });
  } finally {
    state.activeSender = null;
  }
}

$('btn-reject-rx').onclick = () => {
  if (state.pendingOffer && isConnected()) {
    state.conn.send(JSON.stringify({ type: 'FILE_REJECTED', transferId: state.pendingOffer.transferId }));
  }
  state.pendingOffer = null;
  $('receive-modal').classList.add('hidden');
};

$('btn-accept-rx').onclick = async () => {
  const offer = state.pendingOffer;
  if (!offer || !isConnected()) return;
  $('receive-modal').classList.add('hidden');
  state.pendingOffer = null;

  let fileHandle = null;
  if (window.showSaveFilePicker) {
    try { fileHandle = await window.showSaveFilePicker({ suggestedName: offer.fileName }); } catch {}
  }

  switchView('transfer');
  const startedAt = Date.now();
  const peerName = state.connectedPeer.deviceName;
  const sink = await createReceiverSink({ fileName: offer.fileName, fileSize: offer.fileSize, fileHandle });

  const receiver = new SlidingWindowReceiver({
    transferId: offer.transferId,
    sink,
    sendControl: (msg) => state.conn.send(JSON.stringify(msg)),
    onProgress: (s) => updateTransferUI(peerName, 'receive', s),
  });
  state.activeReceiver = receiver;

  state.conn.send(JSON.stringify({ type: 'FILE_ACCEPTED', transferId: offer.transferId }));

  try {
    await receiver.donePromise;
    const res = await sink.finalize();
    if (!res.savedDirectly && res.blob) {
      const a = document.createElement('a');
      a.href = URL.createObjectURL(res.blob);
      a.download = offer.fileName;
      a.click();
    }
    await saveHistoryEntry({ id: offer.transferId, direction: 'Received', fileName: offer.fileName, fileSize: offer.fileSize, deviceName: peerName, status: 'Verified', durationSec: (Date.now() - startedAt) / 1000, timestamp: Date.now() });
  } catch (err) {
    await saveHistoryEntry({ id: offer.transferId, direction: 'Received', fileName: offer.fileName, fileSize: offer.fileSize, deviceName: peerName, status: err.message, durationSec: (Date.now() - startedAt) / 1000, timestamp: Date.now() });
  } finally {
    state.activeReceiver = null;
  }
};

function updateTransferUI(peerName, direction, stats) {
  $('transfer-empty').classList.add('hidden');
  $('transfer-card').classList.remove('hidden');
  $('transfer-subtitle').textContent = `${direction === 'send' ? 'Sending to' : 'Receiving from'} ${peerName}`;
  $('tx-file-name').textContent = stats.fileName;
  $('tx-meta-line').textContent = `${fmtBytes(stats.fileSize)} · 512 KiB chunks`;
  const pct = Math.min(100, stats.progress || 0);
  $('tx-progress-fill').style.width = `${pct.toFixed(1)}%`;
  $('tx-progress-pct').textContent = `${pct.toFixed(1)}%`;
  $('tx-bytes-ratio').textContent = `${fmtBytes(direction === 'send' ? stats.ackedBytes : stats.receivedBytes)} / ${fmtBytes(stats.fileSize)}`;
  $('tx-speed').textContent = `${((stats.speedBps || 0) / 1048576).toFixed(2)} MB/s`;
  $('tx-eta').textContent = fmtTime(stats.etaSeconds);

  const cap = stats.windowCapacity || state.windowSize;
  const active = stats.activeWindow ?? 0;
  $('tx-window').textContent = `${active} / ${cap}`;
  $('tx-retries').textContent = String(stats.retransmissions ?? stats.duplicateChunks ?? 0);
  $('tx-rto-label').textContent = stats.rtoMs ? `Adaptive RTO: ${stats.rtoMs} ms` : 'Receiving';
  $('tx-status-pill').textContent = stats.state;

  $('window-slots').innerHTML = '';
  for (let i = 0; i < cap; i++) {
    const slot = document.createElement('div');
    slot.className = i < active ? 'slot active' : 'slot';
    slot.textContent = String(i + 1);
    $('window-slots').appendChild(slot);
  }

  const done = ['completed', 'failed', 'cancelled'].includes(stats.state);
  $('btn-pause').classList.toggle('hidden', stats.state === 'paused' || done || direction !== 'send');
  $('btn-resume').classList.toggle('hidden', stats.state !== 'paused' || direction !== 'send');
  $('btn-cancel').disabled = done;

  $('tx-hash-box').classList.toggle('hidden', !(stats.state === 'completed' && stats.sha256));
  if (stats.sha256) $('tx-hash-value').textContent = stats.sha256;
}

$('btn-pause').onclick = () => state.activeSender?.pause();
$('btn-resume').onclick = () => state.activeSender?.resume();
$('btn-cancel').onclick = () => { state.activeSender?.cancel(); state.activeReceiver?.cancel(); };

async function renderHistory() {
  const rows = await listHistoryEntries();
  if (!rows.length) {
    $('history-tbody').innerHTML = '<tr><td colspan="7" class="muted center">No local transfer history yet.</td></tr>';
    return;
  }
  $('history-tbody').innerHTML = '';
  for (const r of rows) {
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${r.direction}</td><td class="strong"></td><td>${fmtBytes(r.fileSize)}</td><td></td><td>${r.status}</td><td>${fmtTime(r.durationSec)}</td><td>${new Date(r.timestamp).toLocaleString()}</td>`;
    tr.children[1].textContent = r.fileName;
    tr.children[3].textContent = r.deviceName;
    $('history-tbody').appendChild(tr);
  }
}

$('btn-clear-history').onclick = async () => { await clearHistoryEntries(); renderHistory(); };
document.querySelectorAll('.nav-tab').forEach((t) => (t.onclick = () => switchView(t.dataset.view)));
$('btn-back-nearby').onclick = () => switchView('nearby');
$('btn-go-nearby').onclick = () => switchView('nearby');
$('peer-search').oninput = renderPeers;
$('btn-refresh').onclick = () => { announcePresence(); renderPeers(); };