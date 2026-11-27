const { DynamoDBClient } = require('@aws-sdk/client-dynamodb');
const { DynamoDBDocumentClient, PutCommand, GetCommand, ScanCommand } = require('@aws-sdk/lib-dynamodb');
const { crearLambdaConsumidor } = require('./shared/lambda-consumer');
const { GRUPOS } = require('./shared/topics');

const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({}));
const TABLA_REPORTES = process.env.TABLA_REPORTES;

const CORS_HEADERS = {
  'Content-Type': 'application/json',
  'Access-Control-Allow-Origin': '*'
};

async function procesar(evento) {
  // 1. Idempotencia por eventId (equivalente a eventos_procesados)
  try {
    await ddb.send(new PutCommand({
      TableName: TABLA_REPORTES,
      Item: {
        id: `EVT#${evento.eventId}`,
        eventId: evento.eventId,
        fecha: evento.fecha
      },
      ConditionExpression: 'attribute_not_exists(id)'
    }));
  } catch (error) {
    if (error.name === 'ConditionalCheckFailedException') {
      return { duplicado: true };
    }
    throw error;
  }

  // 2. Actualizar estado consolidado del pedido (equivalente a ON CONFLICT en SQLite)
  const pedidoKey = `PED#${evento.pedidoId}`;
  const existente = await ddb.send(new GetCommand({
    TableName: TABLA_REPORTES,
    Key: { id: pedidoKey }
  }));

  const prev = existente.Item;
  const estado = evento.tipo.replace('PEDIDO_', '');
  const esMasReciente = !prev || evento.fecha >= prev.ultima_fecha;

  const registroPedido = {
    id: pedidoKey,
    pedido_id: evento.pedidoId,
    cliente_id: evento.clienteId,
    total: evento.total,
    estado: esMasReciente ? estado : prev.estado,
    ultima_fecha: esMasReciente ? evento.fecha : prev.ultima_fecha,
    creado_en: prev?.creado_en || (evento.tipo === 'PEDIDO_CREADO' ? evento.fecha : null),
    entregado_en: prev?.entregado_en || (evento.tipo === 'PEDIDO_ENTREGADO' ? evento.fecha : null)
  };

  await ddb.send(new PutCommand({
    TableName: TABLA_REPORTES,
    Item: registroPedido
  }));

  return { duplicado: false, estado: registroPedido.estado };
}

async function calcularKpis() {
  const todos = [];
  let lastKey;
  do {
    const res = await ddb.send(new ScanCommand({
      TableName: TABLA_REPORTES,
      ExclusiveStartKey: lastKey
    }));
    todos.push(...(res.Items || []));
    lastKey = res.LastEvaluatedKey;
  } while (lastKey);

  const eventosProcesados = todos.filter(x => x.id.startsWith('EVT#')).length;
  const pedidos = todos.filter(x => x.id.startsWith('PED#'));

  // ventasPorHora
  const mapaHoras = new Map();
  for (const p of pedidos) {
    if (!p.entregado_en) continue;
    const hora = `${p.entregado_en.slice(0, 13)}:00Z`;
    const actual = mapaHoras.get(hora) || { hora, pedidos: 0, monto: 0 };
    actual.pedidos += 1;
    actual.monto += Number(p.total || 0);
    mapaHoras.set(hora, actual);
  }
  const ventasPorHora = Array.from(mapaHoras.values()).sort((a, b) => a.hora.localeCompare(b.hora));

  // tiempoEntrega
  const duraciones = pedidos
    .filter(p => p.creado_en && p.entregado_en)
    .map(p => (Date.parse(p.entregado_en) - Date.parse(p.creado_en)) / 60000)
    .filter(m => Number.isFinite(m));

  const redondear1 = n => Math.round(n * 10) / 10;
  const tiempoEntrega = duraciones.length === 0
    ? { pedidos: 0, promedioMinutos: null, minimoMinutos: null, maximoMinutos: null }
    : {
        pedidos: duraciones.length,
        promedioMinutos: redondear1(duraciones.reduce((a, b) => a + b, 0) / duraciones.length),
        minimoMinutos: redondear1(Math.min(...duraciones)),
        maximoMinutos: redondear1(Math.max(...duraciones))
      };

  // activosPorEstado
  const mapaActivos = new Map();
  for (const p of pedidos) {
    if (p.estado === 'ENTREGADO' || p.estado === 'CANCELADO') continue;
    mapaActivos.set(p.estado, (mapaActivos.get(p.estado) || 0) + 1);
  }
  const activosPorEstado = Array.from(mapaActivos.entries())
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([estado, count]) => ({ estado, pedidos: count }));

  const cancelados = pedidos.filter(p => p.estado === 'CANCELADO').length;

  return {
    eventosProcesados,
    pedidos: pedidos.length,
    ventasPorHora,
    tiempoEntrega,
    activosPorEstado,
    cancelados
  };
}

// Handler para el trigger de Kafka (consumer group: report)
exports.handler = crearLambdaConsumidor({
  servicio: 'report',
  groupId: GRUPOS.REPORT,
  procesar
});

// Handler HTTP GET /api/monitor/kpis para el frontend monitor
exports.obtenerKpis = async () => {
  const kpis = await calcularKpis();
  return {
    statusCode: 200,
    headers: CORS_HEADERS,
    body: JSON.stringify(kpis)
  };
};