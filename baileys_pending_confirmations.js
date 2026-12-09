'use strict';

// Baileys stores offline messages by chat. Only use an identified inbound text
// from the current request. Never run the bot on a replay of ordinary history.
function findReply(doc, messages, isOk, isOptOut, now = Date.now()) {
  const jid = doc.nroTel + '@c.us';
  const requestAt = new Date(doc.pedidoAt).getTime();
  if (!Number.isFinite(requestAt) || requestAt <= 0) return null;
  let sentAt = doc.pedidoEnviadoAt ? new Date(doc.pedidoEnviadoAt).getTime() : 0;
  let reply = null;
  let lastOptOut = 0;
  for (const message of messages) {
    const raw = message.__baileysRaw;
    if (!raw?.key?.id || typeof raw.key.fromMe !== 'boolean' || message.id?.remote !== jid) continue;
    const at = Number(raw.messageTimestamp) * 1000;
    if (!Number.isFinite(at) || at <= 0 || at > now || at < Math.floor(requestAt / 1000) * 1000) continue;
    if (message.type !== 'chat' || message.hasMedia || !message.body) continue;
    if (raw.key.fromMe) {
      // Older agents saved pedidoAt before the dispatch delay. Find the actual
      // outgoing prompt for that request before using a historical response.
      if (!doc.pedidoEnviadoAt && message.to === jid && doc.pedidoTexto === message.body) sentAt = Math.max(sentAt, at);
      continue;
    }
    if (message.from !== jid) continue;
    if (isOptOut(message.body)) lastOptOut = Math.max(lastOptOut, at);
    else if (isOk(message.body) && (!reply || at > reply.at)) reply = { at, id: raw.key.id, body: message.body };
  }
  if (!reply || !Number.isFinite(sentAt) || sentAt <= 0 || reply.at <= sentAt || lastOptOut >= Math.floor(sentAt / 1000) * 1000) return null;
  return reply;
}

function createRecovery() {
  let afterId = '';
  let nextCheck = 0;
  let running = false;
  return async function recover({ collection, identity, client, valid, isOk, isOptOut, allowed, acceptedFields, onAccepted }) {
    if (running || Date.now() < nextCheck) return;
    running = true;
    nextCheck = Date.now() + 30000;
    try {
      const pending = { ...identity, estado: 'pendiente', exclusionPermanente: { $ne: true },
        pedidoAt: { $exists: true }, pendientes: { $exists: true, $ne: {} } };
      const query = afterId ? { ...pending, _id: { $gt: afterId } } : pending;
      const projection = { nroTel: 1, estado: 1, pedidoAt: 1, pedidoEnviadoAt: 1, pedidoTexto: 1 };
      const docs = await collection.find(query, { projection }).sort({ _id: 1 }).limit(10).toArray();
      for (const doc of docs) {
        afterId = doc._id;
        if (!/^\d+$/.test(doc.nroTel) || !valid(doc)) continue;
        const jid = doc.nroTel + '@c.us';
        const chat = await client.getChatById(jid);
        const messages = await chat.fetchMessages({ limit: 30 });
        const reply = findReply(doc, messages, isOk, isOptOut);
        if (!reply && doc.pedidoEnviadoAt && typeof client.requestPendingHistory === 'function') {
          const since = +new Date(doc.pedidoEnviadoAt);
          const later = messages.find(m => m.fromMe === true && m.to === jid && m.id?.remote === jid &&
            Number(m.__baileysRaw?.messageTimestamp) * 1000 > since + 2000);
          if (later && (await allowed(jid)).allowed) {
            try { await client.requestPendingHistory(doc.nroTel, since, later.__baileysRaw); }
            catch { /* The ordinary recovery pass continues with other chats. */ }
          }
        }
        if (!reply || !(await allowed(jid)).allowed || !valid(doc)) continue;
        // A live OK, a concurrent opt-out, or a newer request wins the race.
        const result = await collection.updateOne({ ...pending, _id: doc._id, pedidoAt: doc.pedidoAt }, {
          $set: { ...acceptedFields(new Date(), doc.nroTel, reply.body),
            aceptadoPor: 'cliente', aceptadoSource: 'baileys_historial', aceptadoMensajeId: reply.id,
            respuestaWhatsappAt: new Date(reply.at) }
        });
        if (result?.matchedCount === 1) onAccepted(doc, reply);
      }
      if (docs.length < 10) afterId = '';
    } finally {
      running = false;
    }
  };
}

module.exports = { findReply, createRecovery };
