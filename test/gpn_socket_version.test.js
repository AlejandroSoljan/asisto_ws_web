const test = require('node:test');
const assert = require('node:assert/strict');
const { gpnSocketVersion } = require('../gpn_socket_version');

test('GPN usa la revisión comprobada ante error de red y conserva la sesión', async () => {
  const offline = {fetchLatestWaWebVersion: async () => { throw new Error('offline'); }};
  const opts = await gpnSocketVersion(offline, 'GPN');
  assert.deepEqual(opts, {version: [2, 3000, 1056685290]});
});

test('otros dominios conservan las opciones de Baileys', async () => {
  assert.deepEqual(await gpnSocketVersion({}, 'PEV1'), {});
});
