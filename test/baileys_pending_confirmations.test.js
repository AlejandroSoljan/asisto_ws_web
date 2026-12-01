'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { EventEmitter } = require('node:events');
const { findReply, createRecovery } = require('../baileys_pending_confirmations');

const source = fs.readFileSync(path.join(__dirname, '..', 'app_asisto_ws.js'), 'utf8').replace(/\r\n/g, '\n');
const start = source.indexOf('function baileysOnlyDigits(');
const end = source.indexOf('\n}', source.indexOf('class BaileysCompatClient')) + 2;
assert.ok(start > 0 && end > start);
const Client = vm.runInNewContext(source.slice(start, end) + '\nBaileysCompatClient', { EventEmitter, console });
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
