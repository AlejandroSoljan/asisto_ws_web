const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '..', 'app_asisto_ws.js'), 'utf8');
const start = source.indexOf('async function procesarPendientesDocConfirmacionApiMensajes(');
const end = source.indexOf('async function procesarPendientesConfirmacionApiMensajes(', start);
assert.ok(start >= 0 && end > start);

let claimed = false;
let sent = 0;
let completed = false;
const logs = [];
const col = {
  async findOne() { return null; },
  async updateOne(query, update) {
    if (query['pendientes.551_707.envioClaimedAt']) {
      if (claimed || completed) return { matchedCount: 0 };
      claimed = true;
      return { matchedCount: 1 };
    }
    if (update.$unset) completed = true;
    return { matchedCount: 1 };
  }
};
const context = {
  getConsultaMensajesScheduleStatus: async () => ({ allowed: true }),
  estadoLimiteDiarioApiMensajes: async () => ({ permitido: true }),
  huellaDocumentoPendienteApiMensajes: () => 'test-fingerprint',
  envioDocumentoPorHuellaApiMensajes: async () => null,
  marcarDocumentoPorHuellaApiMensajes: async () => true,
  phoneValidationIdentity: phone => ({ nroTel: phone }),
  client: { isRegisteredUser: async () => true },
  tenantConfig: {},
  browserTransportRecovery: require('../browser_transport_recovery'),
  require: require('node:module').createRequire(path.join(__dirname, '..', 'app_asisto_ws.js')),
  apiMensajesConfirmacionCollection: () => col,
  pendientesConfirmacionApiMensajesArray: (doc) => [doc.pendientes['551_707']],
  buildUrlConfirmaApiMensajes: () => 'unused',
  onlyDigits: (value) => String(value).replace(/\D/g, ''),
  keyPendienteConfirmacionApiMensajes: () => '551_707',
  pendienteYaRegistradoComoEnviadoApiMensajes: async () => completed,
  detectMimeType: () => 'image/png',
  mime: { lookup: () => 'image/png' },
  MessageMedia: class {},
  io: { emit: () => {} },
  enviarApiMensajesConPausa: async (_to, callback) => callback(),
  safeSend: async () => {
    sent++;
    await new Promise((resolve) => setTimeout(resolve, 15));
    return { id: { _serialized: 'test' } };
  },
  recordApiMensajesBillingWindow: async () => {},
  marcarPendienteEnviadoApiMensajes: async () => { completed = true; return true; },
  getInfoContactoApiMensajes: async () => ({}),
  actualizarEstadoUnidadApiMensajes: async () => true,
  EscribirLog: (message) => { logs.push(message); },
  console: { log: () => {} },
  apiMensajesFallosConsecutivos: 0
};
vm.runInNewContext(source.slice(start, end) + '\nthis.procesar = procesarPendientesDocConfirmacionApiMensajes;', context);

const doc = {
  _id: 'SDG:5493462514448:5493462621586',
  estado: 'aceptado',
  nroTel: '5493462621586',
  pendientes: {
    '551_707': {
      key: '551_707', nroTel: '5493462621586',
      id_msj_dest: 551, id_msj_renglon: 707,
      msj: 'Prueba', content: 'AAAA', content_nombre: '1.PNG'
    }
  }
};

Promise.all([context.procesar(doc, 'E', 'ok'), context.procesar(doc, 'E', 'ok')])
  .then(async () => {
    assert.equal(sent, 1, 'dos procesadores concurrentes no deben enviar dos imágenes');
    completed = false;
    doc.pendientes['551_707'].envioClaimedAt = new Date();
    const result = await context.procesar(doc, 'E', 'recovery');
    assert.equal(sent, 1, 'un envío incierto no se debe repetir automáticamente');
    assert.equal(result.errores[0].error, 'envio_incierto_revisar');
    await context.procesar(doc, 'E', 'recovery');
    assert.equal(logs.filter((message) => message.includes('resultado incierto')).length, 1,
      'las revisiones repetidas no deben saturar el log');

    // A projected snapshot has no file bytes. Check the dispatch path, including
    // failure between listing a document and fetching the selected attachment.
    const item = doc.pendientes['551_707'];
    delete item.content;
    item.contentDeferred = true;
    item.contentHuella = 'test-fingerprint';
    let payloadReads = 0;
    let attachment = null;
    col.findOne = async (query, options) => {
      if (options?.projection?.phoneValidation) return null;
      assert.equal(query._id, doc._id);
      assert.equal(query.estado, 'aceptado');
      assert.equal(query.exclusionPermanente.$ne, true);
      assert.deepEqual(Object.keys(options.projection), ['pendientes.551_707']);
      payloadReads++;
      return attachment;
    };
    claimed = false;
    await context.procesar(doc, 'E', 'recovery');
    assert.equal(payloadReads, 0, 'una reserva incierta con huella no descarga el archivo');
    delete item.envioClaimedAt;
    context.getConsultaMensajesScheduleStatus = async () => ({ allowed: false });
    await context.procesar(doc, 'E', 'recovery');
    assert.equal(payloadReads, 0, 'el sondeo fuera de horario no descarga archivos');
    context.getConsultaMensajesScheduleStatus = async () => ({ allowed: true });
    await context.procesar(doc, 'E', 'ok');
    assert.equal(payloadReads, 1);
    assert.equal(claimed, false, 'un adjunto ausente no crea una reserva');
    assert.equal(sent, 1, 'un adjunto ausente no dispara un envío de texto');
    const stored = { ...item, content: 'AAAA' };
    attachment = { pendientes: { '551_707': stored } };
    let loaded = 0;
    context.MessageMedia = class {
      constructor(_mime, content, filename) {
        assert.equal(content, stored.content);
        assert.equal(filename, stored.content_nombre);
        loaded++;
      }
    };
    await Promise.all([context.procesar(doc, 'E', 'ok'), context.procesar(doc, 'E', 'ok')]);
    assert.equal(loaded, 1);
    assert.equal(sent, 2, 'la reserva sigue permitiendo un único envío del adjunto');
  })
  .catch((error) => { console.error(error); process.exitCode = 1; });
