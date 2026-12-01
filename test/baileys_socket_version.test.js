const test = require('node:test');
const assert = require('node:assert/strict');

function loadResolver() {
  delete require.cache[require.resolve('../baileys_socket_version')];
  return require('../baileys_socket_version').getSocketVersion;
}

test('usa la revisión de WhatsApp Web y la reutiliza al reconectar', async () => {
  const resolve = loadResolver();
  const version = [2, 3000, 1056685291];
  let lookups = 0;
  const api = {fetchLatestWaWebVersion: async ({signal}) => {
    assert.ok(signal instanceof AbortSignal);
    lookups++;
    return {version, isLatest: true};
  }};
  assert.deepEqual(await resolve(api), {version});
  assert.deepEqual(await resolve(api), {version});
  assert.equal(lookups, 1);
});

test('usa la revisión comprobada ante error de red, fallback de la librería o respuesta inválida', async () => {
  for (const lookup of [
    async () => { throw new Error('offline'); },
    async () => ({version: [2, 3000, 1043857760], isLatest: false}),
    async () => ({version: [2, 3000, -1], isLatest: true})
  ]) {
    assert.deepEqual(await loadResolver()({fetchLatestWaWebVersion: lookup}), {version: [2, 3000, 1056685290]});
  }
});
