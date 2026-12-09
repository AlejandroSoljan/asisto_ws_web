const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

test('el agente reporta la versión de la última entrada del historial', () => {
  const read = file => fs.readFileSync(path.join(__dirname, '..', file), 'utf8');
  const expected = read('HISTORIAL_CAMBIOS_4.04.txt').match(/^v(\d+\.\d+\.\d+)\s+-/m);
  const runtime = read('app_asisto_ws.js').match(/^const ASISTO_SCRIPT_VERSION = '([^']+)'/m);
  assert.ok(expected && runtime);
  assert.equal(runtime[1], expected[1]);
});
