'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { EventEmitter } = require('node:events');
const os = require('node:os');
const { readCandidates } = require('../baileys_confirmation_repair');
const { findReply, createRecovery } = require('../baileys_pending_confirmations');

const source = fs.readFileSync(path.join(__dirname, '..', 'app_asisto_ws.js'), 'utf8').replace(/\r\n/g, '\n');
const start = source.indexOf('function baileysOnlyDigits(');
const end = source.indexOf('\n}', source.indexOf('class BaileysCompatClient')) + 2;
assert.ok(start > 0 && end > start);
const Client = vm.runInNewContext(source.slice(start, end) + '\nBaileysCompatClient', {
  EventEmitter, console, require: require('node:module').createRequire(path.join(__dirname, '..', 'app_asisto_ws.js')),
  logIncomingConversationForAnalysis: async () => {}
});
const phone = '5491100000001';
const jid = phone + '@s.whatsapp.net';
const at = Math.floor(Date.now() / 1000) - 200;
const doc = { _id: 'TFG:source:' + phone, nroTel: phone, estado: 'pendiente', pedidoAt: new Date(at * 1000), pedidoTexto: '¿Enviamos el PDF?' };
const isOk = text => text.toUpperCase() === 'OK';
const isOptOut = text => ['CANCELAR', 'BAJA'].includes(text.toUpperCase());

function raw(id, body, seconds, remoteJid = jid, fromMe = false) {
  return { key: { id, remoteJid, fromMe }, messageTimestamp: seconds, message: { conversation: body } };
}
function adapter() {
  const client = new Client();
  const ev = new EventEmitter();
  client._wireSocket({ ev });
  return { ev, client };
}

test('el socket solo recupera mensajes del chat y sentido pedidos, incluido un LID conocido', () => {
  const { client, ev } = adapter();
  const otherChat = '5491100000009@s.whatsapp.net';
  const lid = '77777@lid';
  client._rememberLidMapping({ lid, pn: jid });
  const inbound = raw('same-id', 'entrada', at, lid);
  const outbound = raw('same-id', 'salida', at, jid, true);
  const other = raw('same-id', 'otro chat', at, otherChat);
  ev.emit('messages.upsert', { type: 'append', messages: [inbound, outbound, other] });
  assert.equal(client._getMessageForSocket({ ...inbound.key, remoteJid: jid }), inbound.message);
  assert.equal(client._getMessageForSocket(outbound.key), outbound.message);
  assert.equal(client._getMessageForSocket(other.key), other.message);
  assert.equal(client._getMessageForSocket({ ...other.key, fromMe: true }), undefined);
  assert.equal(client._getMessageForSocket({ ...inbound.key, remoteJid: '999@lid' }), undefined);
});

test('el registro sólo aporta claves del chat y del período de la solicitud', async t => {
  const file = path.join(os.tmpdir(), 'asisto-' + require('node:crypto').randomUUID() + '.log');
  t.after(() => fs.unlinkSync(file));
  const stamp = '[2026-12-03T10:21:00] ';
  const since = Date.parse('2026-12-03T10:00:00-03:00');
  const when = since / 1000 + 1200;
  const own = '5491100000002';
  const stub = (peer, id, time) => stamp + '[BAILEYS] mensaje entrante pendiente de descifrar chat=' + peer + ' id=' + id + ' timestamp=' + time;
  const live = (sender, receiver, id) => stamp + '[INCOMING_RAW] source=message from=' + sender + ' to=' + receiver + '@c.us type=chat id=false_' + sender + '_' + id;
  fs.writeFileSync(file, [stub(jid, 'oldkey', since / 1000 - 1), stub('8888@lid', 'foreign', when),
    live(phone + '@c.us', '3333', 'otheraccount'), live(phone + '@c.us', own, 'found123'),
    stub('7777@lid', 'stub123', when), stub('7777@lid', 'stub123', when)].join('\n'));
  const keys = await readCandidates(file, since, phone, own, async lid => lid === '7777@lid' ? jid : lid, since + 3600000);
  assert.deepEqual(keys.map(k => [k.id, k.remoteJid, k.fromMe]), [['stub123', '7777@lid', false], ['found123', jid, false]]);
});

test('recupera el alias verificado en el almacén persistente después del reinicio', async () => {
  const { client, ev } = adapter();
  const lid = '77777@lid';
  ev.emit('messages.upsert', { type: 'append', messages: [raw('persisted', 'OK', at + 90, lid)] });
  client._authKeys = { get: async () => ({ [phone]: '77777' }) };
  client._socket = { signalRepository: { lidMapping: { getPNForLID: async () => jid } } };
  const msgs = await history(client);
  assert.equal(msgs.length, 1);
  assert.equal(findReply({ ...doc, pedidoEnviadoAt: doc.pedidoAt }, msgs, isOk, isOptOut).id, 'persisted');
  client._pnToLid.clear();
  client._lidToPn.clear();
  client._socket.signalRepository.lidMapping.getPNForLID = async () => '49999999999@s.whatsapp.net';
  assert.equal((await history(client)).length, 0);
});

test('la copia procede del teléfono, se pide una vez y no reproduce el historial en el bot', async () => {
  const { client, ev } = adapter();
  let calls = 0;
  client._socket = { requestPlaceholderResend: async (...args) => {
    calls++;
    assert.equal(args.length, 1);
    assert.deepEqual({ ...args[0] }, { remoteJid: jid, fromMe: false, id: 'original' });
    return 'req';
  } };
  let live = 0;
  client.on('message', () => live++);
  const key = raw('original', '', at + 10).key;
  assert.equal(await client.requestConfirmationCopy(key, jid, at * 1000), true);
  assert.equal(await client.requestConfirmationCopy(key, jid, at * 1000), false);
  for (const m of [raw('original', 'OK', at - 10), raw('original', 'OK', at + 10, '777777@s.whatsapp.net'), raw('original', 'OK', at + 10, jid, true)]) {
    ev.emit('messages.upsert', { type: 'notify', requestId: 'req', messages: [m] });
  }
  assert.equal((await history(client)).length, 0);
  ev.emit('messages.upsert', { type: 'notify', requestId: 'req', messages: [raw('original', 'OK', at + 10)] });
  const msgs = await history(client);
  assert.equal(live, 0);
  assert.equal(calls, 1);
  assert.equal(findReply({ ...doc, pedidoEnviadoAt: doc.pedidoAt }, msgs, isOk, isOptOut).id, 'original');
});
async function history(client) {
  return (await client.getChatById(phone + '@c.us')).fetchMessages({ limit: 30 });
}

test('OK offline disponible por append o sync, incluso con mapeo LID conocido después del mensaje', async () => {
  for (const kind of ['append', 'sync']) {
    const { client, ev } = adapter();
    let botCalls = 0;
    client.on('message', () => botCalls++);
    const lid = '7777777@lid';
    const reply = raw('reply', 'Ok', at + 80, lid);
    ev.emit('messages.upsert', { type: 'append', messages: [raw('prompt', doc.pedidoTexto, at + 70, jid, true)] });
    if (kind === 'append') {
      ev.emit('messages.upsert', { type: 'append', messages: [reply] });
      ev.emit('lid-mapping.update', { lid, pn: jid });
    } else {
      ev.emit('messaging-history.set', { messages: [reply], lidPnMappings: [{ lid, pn: jid }] });
    }
    const messages = await history(client);
    assert.equal(findReply(doc, messages, isOk, isOptOut).id, 'reply');
    assert.equal(botCalls, 0);
  }
});

test('rechaza mensajes antiguos, propios, de otro chat, sin hora o sin descifrar; conserva bajas', async () => {
  const current = { ...doc, pedidoEnviadoAt: new Date((at + 70) * 1000) };
  const { client } = adapter();
  for (const m of [raw('old', 'OK', at + 69), raw('mine', 'OK', at + 80, jid, true),
    raw('other', 'Ok', at + 80, '999@s.whatsapp.net'), raw('group', 'OK', at + 80, '888@g.us'),
    raw('no-time', 'OK', undefined), raw('invalid', '', at + 80)]) {
    assert.equal(findReply(current, [client._wrapMessage(m)], isOk, isOptOut), null);
  }
  const reply = client._wrapMessage(raw('ok', 'Ok', at + 75));
  assert.equal(findReply(doc, [reply], isOk, isOptOut), null);
  for (const body of ['CANCELAR', 'BAJA']) {
    const stop = client._wrapMessage(raw('stop', body, at + 78));
    assert.equal(findReply(current, [stop, reply], isOk, isOptOut), null);
  }
});

test('recupera sólo la solicitud pendiente exacta sin volver a enviar al repetir el historial', async () => {
  const { client, ev } = adapter();
  const current = { ...doc, pedidoEnviadoAt: new Date(at * 1000) };
  ev.emit('messages.upsert', { type: 'append', messages: [raw('evidence', 'Ok', at + 1)] });
  const identity = { tenantId: 'TFG', numeroFrom: 'source' };
  let accepted = 0;
  let access = false;
  let active = true;
  const collection = {
    find(query, { projection }) {
      assert.equal(query.tenantId, identity.tenantId);
      assert.equal(query.numeroFrom, identity.numeroFrom);
      assert.equal(projection.pendientes, undefined);
      return { sort() { return this; }, limit() { return this; }, async toArray() { return [current]; } };
    },
    async updateOne(query, change) {
      assert.equal(query._id, current._id);
      assert.equal(query.estado, 'pendiente');
      assert.deepEqual(query.exclusionPermanente, { $ne: true });
      assert.equal(query.pedidoAt, current.pedidoAt);
      assert.equal(change.$set.aceptadoMensajeId, 'evidence');
      assert.equal(change.$set.estado, 'aceptado');
      if (!active) return { matchedCount: 0 };
      active = false;
      return { matchedCount: 1 };
    }
  };
  const args = { collection, client, identity, valid: () => true, isOk, isOptOut, allowed: async () => ({ allowed: access }),
    acceptedFields: () => ({ estado: 'aceptado' }), onAccepted: () => { accepted++; } };
  await createRecovery()(args);
  assert.equal(accepted, 0);
  access = true;
  await createRecovery()({ ...args, valid: () => false });
  assert.equal(accepted, 0);
  await Promise.all([createRecovery()(args), createRecovery()(args)]);
  assert.equal(accepted, 1);
});

test('una notificación duplicada no acepta la única solicitud pendiente de otro teléfono', async () => {
  const { client } = adapter();
  const msg = client._wrapMessage(raw('duplicate', 'Ok', at + 2));
  const operations = [];
  const context = {
    api_mensajes_confirmacion_habilitada: true, logConfirmacionDebug() {}, EscribirLog() {}, console: { log() {} },
    respuestaCancelaApiMensajes: isOptOut, ensureMongo: async () => true,
    phoneCandidatesConfirmacionApiMensajes: async () => [phone],
    queryConfirmacionApiMensajesByPhones: () => ({ nroTel: phone }),
    buildSetAceptadoConfirmacionApiMensajes: () => ({ estado: 'aceptado' }),
    apiMensajesConfirmacionCollection: () => ({
      async updateMany(query) { operations.push(query); return { matchedCount: 0 }; },
      find() { operations.push('busqueda_sin_destinatario'); throw Error('consulta fuera del chat'); }
    })
  };
  const begin = source.indexOf('async function registrarRespuestaConfirmacionApiMensajes(');
  const finish = source.indexOf('async function registrarRespuestaNoValidaConfirmacionApiMensajes(', begin);
  const register = vm.runInNewContext(source.slice(begin, finish) + '\nregistrarRespuestaConfirmacionApiMensajes', context);
  await register(msg);
  assert.equal(operations.length, 1);
  assert.equal(operations[0].$and[0].nroTel, phone);
  assert.equal(operations[0].$and[1].estado, 'pendiente');
  assert.equal(operations[0].$and[1].pedidoAt.$lt.getTime(), (at + 3) * 1000);
});
