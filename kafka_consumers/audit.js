const { DynamoDBClient } = require('@aws-sdk/client-dynamodb');
const { DynamoDBDocumentClient, PutCommand, ScanCommand } = require('@aws-sdk/lib-dynamodb');
const { crearLambdaConsumidor } = require('./shared/lambda-consumer');
const { GRUPOS } = require('./shared/topics');

const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({}));
const TABLA_AUDITORIA = process.env.TABLA_AUDITORIA;

const CORS_HEADERS = {
  'Content-Type': 'application/json',
  'Access-Control-Allow-Origin': '*'
};

async function procesar(evento, meta) {
  try {
    await ddb.send(new PutCommand({
      TableName: TABLA_AUDITORIA,
      Item: {
        id: evento.eventId,
        eventId: evento.eventId,
        pedidoId: evento.pedidoId,
        tipo: evento.tipo,
        clienteId: evento.clienteId,
        total: evento.total,
        fecha: evento.fecha,
        particion: meta.particion,
        offset: String(meta.offset),
        correlationId: meta.correlationId,
        recibidoEn: new Date().toISOString()
      },
      ConditionExpression: 'attribute_not_exists(id)'
    }));
    return { duplicado: false };
  } catch (error) {
    if (error.name === 'ConditionalCheckFailedException') {
      return { duplicado: true };
    }
    throw error;
  }
}

async function ultimosEventos(limite = 50) {
  const items = [];
  let lastKey;
  do {
    const res = await ddb.send(new ScanCommand({
      TableName: TABLA_AUDITORIA,
      ExclusiveStartKey: lastKey
    }));
    items.push(...(res.Items || []));
    lastKey = res.LastEvaluatedKey;
  } while (lastKey);

  return items
    .sort((a, b) => (b.recibidoEn || '').localeCompare(a.recibidoEn || ''))
    .slice(0, limite)
    .map(({ pedidoId, tipo, fecha, total, particion, offset, recibidoEn }) => ({
      pedidoId,
      tipo,
      fecha,
      total,
      particion,
      offset,
      recibidoEn
    }));
}

// Handler para el trigger de Kafka (consumer group: audit)
exports.handler = crearLambdaConsumidor({
  servicio: 'audit',
  groupId: GRUPOS.AUDIT,
  procesar
});

// Handler HTTP GET /api/monitor/eventos para el frontend monitor
exports.listarEventos = async (event) => {
  const limite = Number(event?.queryStringParameters?.limite || 50);
  const eventos = await ultimosEventos(limite);
  return {
    statusCode: 200,
    headers: CORS_HEADERS,
    body: JSON.stringify(eventos)
  };
};