const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const source = fs.readFileSync(require.resolve('../app_asisto_ws'), 'utf8');
const loop = source.slice(source.indexOf('async function ConsultaApiMensajes()'),
  source.indexOf('function startConsultaApiMensajesIfEnabled'));

async function simulate(base, batches, options = {}) {
  let time = 0;
  const waits = [], recovery = [], timeouts = [], stored = [];
  let fetches = 0, checks = 0;
  const ctx = {
    Set,
    requestBrowserRecovery: err => { throw err; },
    consultaApiMensajesRunning: false, consulta_api_mensajes_habilitado: true,
    sleep: async ms => { time += ms; waits.push(ms); if (fetches === batches.length) ctx.consulta_api_mensajes_habilitado = false; },
    Date: { now: () => time }, refreshRuntimeDomainConfig: async () => {},
    localWsPanelState: 'online', lastPolicyBlocked: false, getClientInfoUser: () => 'test',
    pollActionsOnce: async () => {}, isWwebMessagesBlockedSafe: async () => false,
    procesarTimeoutsPendientesConfirmacionApiMensajes: async () => timeouts.push(time),
    getConsultaMensajesScheduleStatus: async () => ({allowed:true}), logConsultaMensajesScheduleStatus() {},
    estadoCircuitBreakerApiMensajes: async () => { checks++; return {abierto: false}; },
    recuperarDiferidosApiMensajes: async () => {},
    recuperarLotePersistidoApiMensajes: async () => { recovery.push(time); return {procesadosOk: options.draining ? 1 : 0}; },
    getApiMensajesNroTelFrom: () => '123', api2: 'test', api3: 'test', key: 'test', tenantId: 'TEST',
    buildUrlWithParams: () => 'test', require: () => ({ logRequestDiagnostic() {} }),
    fetch: async () => ({ok:true, text: async () => JSON.stringify(batches[fetches++])}),
    prepararUnidadesApiMensajes: (_, rows) => rows || [],
    guardarLoteRecibidoApiMensajes: async rows => { stored.push(rows); return {ok:true, asumibles:new Set(['fake'])}; },
    keyPendienteConfirmacionApiMensajes: () => 'fake',
    devolver_seg_tele: () => base, startCaducidadMensajesWatcher() {}, seg_tele: base
  };
  await vm.runInNewContext(loop + '; ConsultaApiMensajes()', ctx);
  return { waits, recovery, timeouts, stored, checks };
}

test('idle polls back off while the circuit stays fresh; a real batch resets the delay', async () => {
  const batch = [{destinatarios:[{dest:{}, msg:{}}]}];
  const result = await simulate(3000, [[], [{}], [], [], [], batch, []]);
  assert.deepEqual(result.waits, [1000, 3000, 6000, 12000, 24000, 30000, 3000, 3000]);
  assert.equal(result.checks, 7);
  assert.equal(result.stored.length, 1);
  assert.deepEqual(result.recovery, [1000, 46000, 76000]);
  assert.deepEqual(result.timeouts, [1000, 76000]);
});

test('honors a longer configured interval and keeps draining a busy recovery queue', async () => {
  assert.deepEqual((await simulate(90000, [[], []])).waits, [1000, 90000, 90000]);
  const result = await simulate(3000, [[], [], []], {draining:true});
  assert.deepEqual(result.recovery, [1000, 4000, 7000]);
});
