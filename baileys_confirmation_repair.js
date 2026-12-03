'use strict';

const fs = require('node:fs/promises');

// Read only a bounded tail from the agent's own event log. A log entry is
// a lookup hint. Only WhatsApp may supply the reply, sender and original time.
async function readCandidates(path, since, peer, own, resolvePeer, now = Date.now()) {
  const file = await fs.open(path, 'r');
  let tail;
  try {
    const { size } = await file.stat();
    const start = Math.max(0, size - 8 * 1024 * 1024);
    const buffer = Buffer.alloc(size - start);
    const { bytesRead } = await file.read(buffer, 0, buffer.length, start);
    tail = buffer.toString('utf8', 0, bytesRead);
    if (start > 0) tail = tail.slice(tail.indexOf('\n') + 1);
  } finally {
    await file.close();
  }
  const found = new Map();
  const resolved = new Map();
  const lines = tail.split(/\r?\n/);
  for (let i = lines.length - 1; i >= 0 && found.size < 3; i--) {
    const entry = /^\[(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\] (.*)$/.exec(lines[i]);
    if (!entry) continue;
    const at = Date.parse(entry[1] + '-03:00');
    if (!Number.isFinite(at) || at < Math.floor(since / 1000) * 1000 || at > now) continue;
    const stub = /^\[BAILEYS\] mensaje entrante pendiente de descifrar chat=(\d+@(?:lid|s\.whatsapp\.net)) id=([A-Za-z0-9_-]{6,100}) timestamp=(\d{10})$/.exec(entry[2]);
    const raw = /^\[INCOMING_RAW\] source=\S+ from=(\d+@(?:lid|c\.us)) to=(\d+)@c\.us type=chat id=false_([^\s]+?)_([A-Za-z0-9_-]{6,100})$/.exec(entry[2]);
    if (!stub && !(raw && raw[2] === own && raw[3] === raw[1])) continue;
    if (stub && (+stub[3] * 1000 <= since || +stub[3] * 1000 > now)) continue;
    const jid = (stub ? stub[1] : raw[1]).replace(/@c\.us$/, '@s.whatsapp.net');
    let pn = jid;
    if (jid.endsWith('@lid')) {
      if (!resolved.has(jid)) resolved.set(jid, await resolvePeer(jid));
      pn = resolved.get(jid);
    }
    if (pn !== peer + '@s.whatsapp.net') continue;
    const id = stub ? stub[2] : raw[4];
    if (!found.has(id)) found.set(id, { remoteJid: jid, id, fromMe: false, timestampMs: stub ? Number(stub[3]) * 1000 : null });
  }
  return [...found.values()];
}

// An on-demand history response contains messages *before* its anchor. A
// confirmation prompt alone therefore cannot recover a later reply.
function historyAnchor(phone, since, incoming, outgoing, now = Date.now()) {
  const peer = phone + '@s.whatsapp.net';
  const candidates = incoming.filter(k => !k.fromMe && k.timestampMs > since && k.timestampMs <= now);
  const prefix = 'true_' + phone + '@c.us_';
  const time = new Date(outgoing?.at || 0).getTime();
  if (outgoing?.contact === phone && outgoing.direction === 'out' &&
      String(outgoing.messageId).startsWith(prefix) && time > since && time <= now) {
    const id = outgoing.messageId.slice(prefix.length);
    if (/^[a-zA-Z0-9_-]{6,100}$/.test(id)) candidates.push({ id, remoteJid: peer, fromMe: true, timestampMs: time });
  }
  return candidates.sort((a, b) => b.timestampMs - a.timestampMs)[0] || null;
}

function createHistoryRequester() {
  const recent = new Map();
  let next = 0;
  return async function request(phone, since, fetchHistory, now = Date.now()) {
    if (now < next) return;
    for (const [key, until] of recent) if (until <= now) recent.delete(key);
    const key = phone + ':' + since;
    if (recent.has(key)) return;
    next = now + 5 * 60000;
    recent.set(key, now + 24 * 3600000);
    await fetchHistory();
  };
}

module.exports = { readCandidates, historyAnchor, createHistoryRequester };
