'use strict';

// A recipient may request specific files via support. The action itself is
// insufficient: a separately recorded authorization must name the exact files.
function selectBatch(doc, actionId, phone, now = Date.now(), source = 'solicitud_directa_destinatario') {
  const grant = doc?.autorizacionDocumentos;
  if (!grant || !actionId || grant.actionId !== actionId || grant.source !== source ||
      !['solicitud_directa_destinatario', 'orden_explicita_operador'].includes(source) ||
      doc.nroTel !== phone || doc.estado !== 'pendiente' || doc.exclusionPermanente ||
      !(new Date(grant.expiresAt).getTime() > now) ||
      new Date(grant.pedidoAt).getTime() !== new Date(doc.pedidoAt).getTime()) return {};
  const selected = {};
  for (const [key, expected] of Object.entries(grant.items || {})) {
    if (!/^\d+_\d+$/.test(key) || !/^[a-f0-9]{64}$/.test(expected?.digest || '')) continue;
    const item = doc.pendientes?.[key];
    if (!item || item.nroTel !== phone || key !== String(item.id_msj_dest) + '_' + String(item.id_msj_renglon) ||
        item.envioClaimedAt || item.envioCompletadoAt || !item.contentDeferred ||
        +new Date(item.guardadoAt) !== +new Date(expected.guardadoAt) ||
        item.content_nombre !== expected.filename || String(item.msj || '') !== expected.caption) continue;
    selected[key] = item;
  }
  return selected;
}

function hasWithdrawal(messages, phone, since, isOptOut) {
  const jid = phone + '@c.us';
  return messages.some(m => !m.fromMe && m.from === jid && isOptOut(m.body) &&
    Number(m.__baileysRaw?.messageTimestamp ?? m.timestamp) * 1000 >= Math.floor(+new Date(since) / 1000) * 1000);
}

function claimFilter(doc, key, item, digest) {
  const grant = doc.autorizacionDocumentos;
  if (!digest || grant.items[key]?.digest !== digest) return null;
  const path = 'pendientes.' + key + '.';
  return { estado: 'pendiente', nroTel: doc.nroTel, pedidoAt: doc.pedidoAt,
    'autorizacionDocumentos.actionId': grant.actionId, 'autorizacionDocumentos.expiresAt': { $gt: new Date() },
    'autorizacionDocumentos.source': grant.source,
    ['autorizacionDocumentos.items.' + key + '.digest']: digest,
    [path + 'guardadoAt']: item.guardadoAt, [path + 'id_msj_dest']: item.id_msj_dest,
    [path + 'id_msj_renglon']: item.id_msj_renglon, [path + 'nroTel']: doc.nroTel,
    [path + 'content_nombre']: item.content_nombre, [path + 'msj']: item.msj };
}

module.exports = { selectBatch, claimFilter, hasWithdrawal };
