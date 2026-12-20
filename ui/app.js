import { DEFAULT_CHUNK_SIZE, clampWindowSize } from '../engine/protocol.js';
import { SlidingWindowSender, SlidingWindowReceiver } from '../engine/slidingWindow.js';
import {
  createBrowserFileSource,
  createReceiverSink,
  saveHistoryEntry,
  listHistoryEntries,
  clearHistoryEntries,
} from '../engine/storage.js';

const PEER_PREFIX = 'sherubhai-';
const HIGH_WATER = 8 * 1024 * 1024;

function detectDeviceLabel() {
  const ua = navigator.userAgent || '';
  if (/Android/i.test(ua)) return 'Android Phone';
  if (/iPhone|iPad/i.test(ua)) return 'iPhone / iPad';
  if (/Windows/i.test(ua)) return 'Windows Laptop';
  if (/Mac/i.test(ua)) return 'Mac';
  if (/Linux/i.test(ua)) return 'Linux Laptop';
  return 'Device';
}

function generateSixDigitCode() {
  return String(Math.floor(100000 + Math.random() * 900000));
}

const state = {
  myCode: generateSixDigitCode(),
  myLabel: detectDeviceLabel(),
  peer: null,
  conn: null,
  connectedPeerName: null,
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
  return Boolean(state.conn && state.conn.open);
}

function updateConnUI() {
  if (isConnected()) {
    $('conn-pill').textContent = `Connected: ${state.connectedPeerName}`;
    $('conn-pill').className = 'pill pill-ok';
    $('target-device-meta').textContent = `Connected to ${state.connectedPeerName} — ready to send directly.`;
    $('transfer-conn-badge').textContent = 'Direct WebRTC';
    $('transfer-conn-badge').className = 'pill pill-ok';
  } else {
    $('conn-pill').textContent = 'Not Connected';
    $('conn-pill').className = 'pill pill-warn';
    $('target-device-meta').textContent = 'No device connected yet — you will be asked to connect before sending.';
    $('transfer-conn-badge').textContent = 'Disconnected';
    $('transfer-conn-badge').className = 'pill pill-neutral';
  }
}

function switchView(name) {
  Object.entries(views).forEach(([k, el]) => el.classList.toggle('active', k === name));
  document.querySelectorAll('.nav-tab').forEach((t) => t.classList.toggle('active', t.dataset.view === name));
  if (name === 'history') renderHistory();
}

// Register offline Service Worker
if ('serviceWorker' in navigator) {
  navigator.serviceWorker.register('../sw.js')
    .then(() => { $('pwa-pill').textContent = 'PWA: Offline Ready'; $('pwa-pill').className = 'pill pill-ok'; })
    .catch(() => {});
}

// Initialize PeerJS with short 6-digit code
function initPeer() {
  if (typeof window.Peer === 'undefined') {
    $('self-device-label').textContent = 'Could not load PeerJS signaling library. Check internet connection for initial handshake.';
    return;
  }

  const peer = new window.Peer(`${PEER_PREFIX}${state.myCode}`);
  state.peer = peer;

  peer.on('open', () => {
    $('my-code').textContent = state.myCode;
    $('self-device-label').textContent = `This device: ${state.myLabel} · Ready to connect`;
  });

  peer.on('connection', (conn) => {
    attachConnection(conn);
  });

  peer.on('error', (err) => {
    if (err.type === 'unavailable-id') {
      state.myCode = generateSixDigitCode();
      initPeer();
      return;
    }
    const text = err.type === 'peer-unavailable'
      ? 'No device found with that 6-digit code.'
      : `Connection error: ${err.message}`;
    $('connect-msg').textContent = text;
    $('modal-connect-msg').textContent = text;
  });
}

function connectBySixDigitCode(rawCode, autoSend = false) {
  const code = String(rawCode || '').replace(/\D/g, '');
  if (code.length !== 6) {
    const msg = 'Please enter a valid 6-digit code.';
    $('connect-msg').textContent = msg;
    $('modal-connect-msg').textContent = msg;
    return;
  }
  if (code === state.myCode) {
    const msg = 'That is your own device code. Enter the other device’s code.';
    $('connect-msg').textContent = msg;
    $('modal-connect-msg').textContent = msg;
    return;
  }

  state.autoSendOnConnect = autoSend;
  $('connect-msg').textContent = `Connecting to ${code}…`;
  $('modal-connect-msg').textContent = `Connecting to ${code}…`;

  const conn = state.peer.connect(`${PEER_PREFIX}${code}`, {
    serialization: 'raw',
    metadata: { name: `${state.myLabel} (${state.myCode})` },
  });
  attachConnection(conn, `Device ${code}`);
}

function attachConnection(conn, fallbackName = 'Remote Device') {
  if (state.conn && state.conn !== conn) {
    try { state.conn.close(); } catch {}
  }
  state.conn = conn;
  state.connectedPeerName = conn.metadata?.name || fallbackName;

  conn.on('open', () => {
    const dc = conn.dataChannel;
    if (dc) {
      dc.binaryType = 'arraybuffer';
      dc.bufferedAmountLowThreshold = 2 * 1024 * 1024;
      dc.onbufferedamountlow = () => state.activeSender?.notifyBufferLow();
    }
    // Exchange device name
    conn.send(JSON.stringify({ type: 'HELLO', name: `${state.myLabel} (${state.myCode})` }));

    $('connect-msg').textContent = `Connected to ${state.connectedPeerName}!`;
    $('modal-connect-msg').textContent = '';
    $('not-connected-modal').classList.add('hidden');
    updateConnUI();

    if (state.autoSendOnConnect && state.selectedFiles.length > 0) {
      state.autoSendOnConnect = false;
      sendFileOffer(state.selectedFiles[0]);
    } else {
      switchView('select');
    }
  });

  conn.on('data', async (data) => {
    if (typeof data === 'string') {
      let msg;
      try { msg = JSON.parse(data); } catch { return; }
      if (msg.type === 'HELLO') {
        state.connectedPeerName = msg.name;
        updateConnUI();
        return;
      }
      if (msg.type === 'FILE_OFFER') {
        state.pendingOffer = msg;
        $('rx-sender-name').textContent = state.connectedPeerName;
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
    state.connectedPeerName = null;
    updateConnUI();
  });
}

initPeer();
updateConnUI();

// Copy & Connect Buttons
$('btn-copy-code').onclick = () => {
  navigator.clipboard?.writeText(state.myCode);
  $('btn-copy-code').textContent = 'Copied!';
  setTimeout(() => ($('btn-copy-code').textContent = 'Copy Code'), 1500);
};
$('btn-connect-code').onclick = () => connectBySixDigitCode($('remote-code-input').value, false);
$('btn-modal-connect').onclick = () => connectBySixDigitCode($('modal-code-input').value, true);
$('btn-modal-close').onclick = () => $('not-connected-modal').classList.add('hidden');

// File Selection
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

// STRICT CHECK: only send if a device is connected; otherwise show popup
$('btn-start-send').onclick = () => {
  if (!state.selectedFiles.length) return;
  if (!isConnected()) {
    $('modal-code-input').value = '';
    $('modal-connect-msg').textContent = '';
    $('not-connected-modal').classList.remove('hidden');
    return;
  }
  sendFileOffer(state.selectedFiles[0]);
};

async function sendFileOffer(file) {
  if (!isConnected()) return;
  const transferId = `tx-${Date.now()}`;
  const startedAt = Date.now();
  const peerName = state.connectedPeerName;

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

// Receive Request Modal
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
  const peerName = state.connectedPeerName;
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

// Transfer UI & History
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