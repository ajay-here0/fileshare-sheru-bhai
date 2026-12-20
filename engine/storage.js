const DB_NAME = 'sheru-db';
const STORE_HISTORY = 'history';

function openDb() {
  return new Promise((resolve, reject) => {
    if (typeof indexedDB === 'undefined') return resolve(null);
    const req = indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      if (!req.result.objectStoreNames.contains(STORE_HISTORY)) {
        req.result.createObjectStore(STORE_HISTORY, { keyPath: 'id' });
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

export async function saveHistoryEntry(entry) {
  const db = await openDb();
  if (!db) return;
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_HISTORY, 'readwrite');
    tx.objectStore(STORE_HISTORY).put(entry);
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error);
  });
}

export async function listHistoryEntries() {
  const db = await openDb();
  if (!db) return [];
  return new Promise((resolve, reject) => {
    const req = db.transaction(STORE_HISTORY, 'readonly').objectStore(STORE_HISTORY).getAll();
    req.onsuccess = () => resolve((req.result || []).sort((a, b) => b.timestamp - a.timestamp));
    req.onerror = () => reject(req.error);
  });
}

export async function clearHistoryEntries() {
  const db = await openDb();
  if (!db) return;
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE_HISTORY, 'readwrite');
    tx.objectStore(STORE_HISTORY).clear();
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error);
  });
}

export async function createReceiverSink({ fileName, fileSize, fileHandle = null }) {
  if (fileHandle?.createWritable) {
    const writable = await fileHandle.createWritable({ keepExistingData: true });
    let closed = false;
    return {
      async writeAt(offset, data) {
        await writable.write({ type: 'write', position: offset, data });
      },
      async readRange(offset, length) {
        if (!closed) { await writable.close(); closed = true; }
        const file = await fileHandle.getFile();
        return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
      },
      async finalize() {
        if (!closed) { await writable.close(); closed = true; }
        return { savedDirectly: true, fileName };
      },
    };
  }

  if (navigator?.storage?.getDirectory) {
    try {
      const root = await navigator.storage.getDirectory();
      const safe = `sheru-${Date.now()}-${fileName.replace(/[^a-zA-Z0-9._-]/g, '_')}`;
      const handle = await root.getFileHandle(safe, { create: true });
      const writable = await handle.createWritable({ keepExistingData: true });
      let closed = false;
      return {
        async writeAt(offset, data) {
          await writable.write({ type: 'write', position: offset, data });
        },
        async readRange(offset, length) {
          if (!closed) { await writable.close(); closed = true; }
          const file = await handle.getFile();
          return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
        },
        async finalize() {
          if (!closed) { await writable.close(); closed = true; }
          return { savedDirectly: false, blob: await handle.getFile(), fileName };
        },
      };
    } catch { /* fall back to memory */ }
  }

  const buffer = new Uint8Array(fileSize);
  return {
    async writeAt(offset, data) { buffer.set(data, offset); },
    async readRange(offset, length) { return buffer.subarray(offset, offset + length); },
    async finalize() { return { savedDirectly: false, blob: new Blob([buffer]), fileName }; },
  };
}

export function createBrowserFileSource(file) {
  return {
    name: file.name,
    size: file.size,
    type: file.type || 'application/octet-stream',
    async readRange(offset, length) {
      return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
    },
  };
}