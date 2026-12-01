'use strict';

// Revision que alcanzo el QR el 01/12/2026 con Baileys rc14.
const verifiedVersion = [2, 3000, 1056685290];
let cachedVersion;
let refreshAfter = 0;

async function gpnSocketVersion(baileys, tenantId) {
  if (tenantId !== 'GPN') return {};
  if (Date.now() >= refreshAfter) {
    try {
      const result = await baileys.fetchLatestWaWebVersion({ signal: AbortSignal.timeout(8000) });
      const v = result.version;
      if (!result.isLatest || !Array.isArray(v) || v.length !== 3 || v[0] !== 2 ||
          v[1] !== 3000 || !Number.isSafeInteger(v[2]) || v[2] <= 0) {
        throw new Error('revision_no_disponible');
      }
      cachedVersion = v;
      refreshAfter = Date.now() + 60 * 60 * 1000;
    } catch {
      cachedVersion ??= verifiedVersion;
      refreshAfter = Date.now() + 5 * 60 * 1000;
      console.log('[BAILEYS] GPN: se usa la ultima revision conocida.');
    }
  }
  console.log('[BAILEYS] GPN WA Web version=' + cachedVersion.join('.'));
  return { version: cachedVersion };
}

module.exports = { gpnSocketVersion };
