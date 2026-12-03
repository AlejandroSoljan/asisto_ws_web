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
