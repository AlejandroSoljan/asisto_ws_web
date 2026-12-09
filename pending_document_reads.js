'use strict';

// Pending records are keyed by Manager's document and row IDs. Keep the keys
// and dispatch metadata in the queue snapshot; fetch the payload individually.
function itemMetadata(variable) {
  const fields = ['key', 'nroTel', 'id_msj_dest', 'id_msj_renglon', 'msj',
    'content_nombre', 'contentHuella', 'prioridad', 'agente_id_desc_msj', 'renglones',
    'guardadoAt', 'updatedAt', 'apiEntregadoAt', 'envioClaimedAt', 'envioCompletadoAt',
    'lastAttemptAt', 'lastError'];
  const item = Object.fromEntries(fields.map(field => [field, variable + '.' + field]));
  item.contentDeferred = { $ne: [{ $ifNull: [variable + '.content', ''] }, ''] };
  return item;
}

const projection = {
  nroTel: 1, estado: 1, pedidoAt: 1, aceptadoAt: 1, updatedAt: 1, createdAt: 1,
  exclusionPermanente: 1, exclusionMotivo: 1, motivoCancelacion: 1, respuestaCancelacion: 1,
  pendientes: { $cond: [
    { $isArray: '$pendientes' },
    { $map: { input: '$pendientes', as: 'entry', in: itemMetadata('$$entry') } },
    { $arrayToObject: { $map: {
      input: { $objectToArray: { $ifNull: ['$pendientes', {}] } }, as: 'entry',
      in: { k: '$$entry.k', v: itemMetadata('$$entry.v') }
    } } }
  ] }
};

async function readAttachment(collection, doc, key, item) {
  if (!/^[\w-]+$/.test(key)) throw new Error('Clave de adjunto inválida');
  const query = { _id: doc._id, exclusionPermanente: { $ne: true } };
  if (doc.estado === 'aceptado') query.estado = 'aceptado';
  const match = { id_msj_dest: item.id_msj_dest, id_msj_renglon: item.id_msj_renglon };
  const array = Array.isArray(doc.pendientes);
  const field = 'pendientes.' + key;
  const options = { projection: array ? { pendientes: { $elemMatch: match } } : { [field]: 1 } };
  const current = await collection.findOne(query, options);
  const stored = array ? current?.pendientes?.[0] : current?.pendientes?.[key];
  if (!stored?.content || stored.id_msj_dest !== item.id_msj_dest || stored.id_msj_renglon !== item.id_msj_renglon ||
      String(stored.content_nombre || '') !== String(item.content_nombre || '') ||
      !['guardadoAt', 'updatedAt', 'envioClaimedAt', 'envioCompletadoAt'].every(field => {
        const timestamp = value => value == null ? null : new Date(value).getTime();
        return timestamp(stored[field]) === timestamp(item[field]);
      })) return null;
  return stored;
}

module.exports = { projection, itemMetadata, readAttachment };
