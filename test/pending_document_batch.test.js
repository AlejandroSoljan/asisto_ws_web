'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { selectBatch, claimFilter } = require('../pending_document_batch');
const { historyAnchor } = require('../baileys_confirmation_repair');

const phone = '5491100000001';
const key = '111_12';
const digest = 'a'.repeat(64);
const pedidoAt = new Date(1000);
const item = { nroTel: phone, id_msj_dest: 111, id_msj_renglon: 12, msj: 'Factura', content_nombre: 'factura.pdf',
  guardadoAt: pedidoAt, contentDeferred: true };
const grant = { actionId: 'order', source: 'solicitud_directa_destinatario', pedidoAt, expiresAt: new Date(9000),
  items: { [key]: { guardadoAt: pedidoAt, digest, filename: item.content_nombre, caption: item.msj } } };
const doc = { nroTel: phone, estado: 'pendiente', pedidoAt, autorizacionDocumentos: grant,
  pendientes: { [key]: item, '112_13': { ...item, id_msj_dest: 112, id_msj_renglon: 13 } } };

test('selecciona sólo el adjunto solicitado y exige la huella para reservarlo', () => {
  assert.deepEqual(selectBatch(doc, 'order', phone, 2000), { [key]: item });
  assert.equal(claimFilter(doc, key, item, 'b'.repeat(64)), null);
  assert.equal(claimFilter(doc, key, item, digest)['pendientes.111_12.nroTel'], phone);
});
test('la orden del operador queda separada de una solicitud del destinatario', () => {
  const operator = { ...doc, autorizacionDocumentos: { ...grant, source: 'orden_explicita_operador' } };
  assert.deepEqual(selectBatch(operator, 'order', phone, 2000), {});
  assert.deepEqual(selectBatch(operator, 'order', phone, 2000, 'orden_explicita_operador'), { [key]: item });
  assert.deepEqual(selectBatch(doc, 'order', phone, 2000, 'orden_explicita_operador'), {});
  const withdrawal = { fromMe: false, from: phone + '@c.us', timestamp: 5, body: 'BAJA' };
  const check = m => require('../pending_document_batch').hasWithdrawal([m], phone, pedidoAt, body => body === 'BAJA');
  assert.equal(check(withdrawal), true);
  assert.equal(check({ ...withdrawal, fromMe: true }), false);
  assert.equal(check({ ...withdrawal, timestamp: 0 }), false);
});
test('la consulta al teléfono tiene límites por agente y por solicitud incluso en paralelo', async () => {
  const request = require('../baileys_confirmation_repair').createHistoryRequester();
  let called = 0;
  const fetch = async () => { called++; };
  await Promise.all([request('a', 1, fetch, 1000), request('b', 1, fetch, 1000)]);
  await request('a', 1, fetch, 301000);
  assert.equal(called, 1);
  await request('b', 1, fetch, 301001);
  assert.equal(called, 2);
});
test('rechaza bajas, vencimiento, cambios, nuevas solicitudes y reservas', () => {
  for (const change of [{ exclusionPermanente: true }, { estado: 'cancelado' }, { pedidoAt: new Date(2000) },
    { nroTel: '5491100000002' }, { autorizacionDocumentos: null }]) {
    assert.deepEqual(selectBatch({ ...doc, ...change }, 'order', phone, 2000), {});
  }
  for (const change of [{ envioClaimedAt: pedidoAt }, { envioCompletadoAt: pedidoAt }, { msj: 'otro' }, { contentDeferred: false }]) {
    assert.deepEqual(selectBatch({ ...doc, pendientes: { [key]: { ...item, ...change } } }, 'order', phone, 2000), {});
  }
  assert.deepEqual(selectBatch(doc, 'other', phone, 2000), {});
  assert.deepEqual(selectBatch(doc, 'order', phone, 9000), {});
});
test('sólo se consulta el historial desde un mensaje posterior identificado del mismo chat', () => {
  const row = { contact: phone, at: new Date(5000), direction: 'out', messageId: 'true_' + phone + '@c.us_abcdef12' };
  assert.equal(historyAnchor(phone, 2000, [], row, 6000).id, 'abcdef12');
  assert.equal(historyAnchor(phone, 5000, [], row, 6000), null);
  assert.equal(historyAnchor(phone, 2000, [], { ...row, contact: '5491100000002' }, 6000), null);
  assert.equal(historyAnchor(phone, 2000, [], { ...row, messageId: 'false_abc' }, 6000), null);
  assert.equal(historyAnchor(phone, 2000, [{ id: 'abc', fromMe: false, timestampMs: null }], null, 6000), null);
});
