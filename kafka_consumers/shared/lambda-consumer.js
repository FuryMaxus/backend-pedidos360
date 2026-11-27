const { setTimeout: esperar } = require('node:timers/promises');
const { crearKafka, particionador } = require('./kafka');
const { PEDIDOS, DLT } = require('./topics');
const { deserializar, validar } = require('./dto');
const config = require('./config');

const kafka = crearKafka('pedidos360-lambda-dlt');
const dltProducer = kafka.producer({
  createPartitioner: particionador,
  idempotent: true,
  maxInFlightRequests: 1,
  allowAutoTopicCreation: false
});

let dltConectado = false;

async function asegurarDlt() {
  if (!dltConectado) {
    await dltProducer.connect();
    dltConectado = true;
  }
}

function extraerHeader(headers, nombre) {
  if (!Array.isArray(headers)) return undefined;
  const entry = headers.find(h => Object.prototype.hasOwnProperty.call(h, nombre));
  if (!entry || !entry[nombre]) return undefined;
  return Buffer.from(entry[nombre]).toString('utf8');
}

async function enviarADlt({ keyBase64, valueBase64, partition, offset, groupId, motivo, correlationId, intentos }) {
  await asegurarDlt();
  const key = keyBase64 ? Buffer.from(keyBase64, 'base64').toString('utf8') : null;
  const mensajeOriginal = valueBase64 ? Buffer.from(valueBase64, 'base64').toString('utf8') : null;

  await dltProducer.send({
    topic: DLT,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify({
          motivo,
          grupo: groupId,
          intentos,
          correlationId,
          origen: { topic: PEDIDOS, particion: partition, offset },
          fechaError: new Date().toISOString(),
          mensajeOriginal
        }),
        headers: { correlationId, motivo, grupo: groupId }
      }
    ]
  });
}

function crearLambdaConsumidor({ servicio, groupId, procesar }) {
  return async function handler(event) {
    const gruposDeParticion = Object.values(event.records || {});

    for (const registros of gruposDeParticion) {
      for (const record of registros) {
        const correlationId =
          extraerHeader(record.headers, 'correlationId') ||
          `${record.topic}:${record.partition}:${record.offset}`;

        const meta = { particion: record.partition, offset: record.offset, correlationId };

        let evento;
        try {
          evento = deserializar(Buffer.from(record.value, 'base64'));
        } catch {
          await enviarADlt({
            keyBase64: record.key,
            valueBase64: record.value,
            partition: record.partition,
            offset: record.offset,
            groupId,
            motivo: 'JSON invalido',
            correlationId,
            intentos: 0
          });
          continue;
        }

        const errores = validar(evento);
        if (errores.length) {
          await enviarADlt({
            keyBase64: record.key,
            valueBase64: record.value,
            partition: record.partition,
            offset: record.offset,
            groupId,
            motivo: errores.join('; '),
            correlationId,
            intentos: 0
          });
          continue;
        }

        let procesado = false;
        for (let intento = 1; intento <= config.intentos; intento++) {
          try {
            const resultado = await procesar(evento, meta);
            console.log(JSON.stringify({
              fecha: new Date().toISOString(),
              nivel: 'info',
              servicio,
              accion: 'evento.procesado',
              ...meta,
              eventId: evento.eventId,
              pedidoId: evento.pedidoId,
              tipo: evento.tipo,
              ...resultado
            }));
            procesado = true;
            break;
          } catch (error) {
            console.warn(JSON.stringify({
              fecha: new Date().toISOString(),
              nivel: 'warn',
              servicio,
              accion: 'evento.reintento',
              ...meta,
              eventId: evento.eventId,
              intento,
              error: error.message
            }));
            if (intento < config.intentos) {
              await esperar(config.esperaBaseMs * 2 ** (intento - 1));
            }
          }
        }

        if (!procesado) {
          await enviarADlt({
            keyBase64: record.key,
            valueBase64: record.value,
            partition: record.partition,
            offset: record.offset,
            groupId,
            motivo: 'agotados los reintentos',
            correlationId,
            intentos: config.intentos
          });
        }
      }
    }
  };
}

module.exports = { crearLambdaConsumidor };