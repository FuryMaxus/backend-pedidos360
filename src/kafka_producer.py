import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "vendor"))


import json
import os
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

_producer = None

def _get_producer():
    global _producer
    if _producer is None:
        brokers = [b.strip() for b in os.environ["KAFKA_BROKERS"].split(",") if b.strip()]
        _producer = KafkaProducer(
            bootstrap_servers=brokers,
            acks="all",
            retries=3,
            request_timeout_ms=5000,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    return _producer

def publicar_evento_pedido(estado: str, pedido_id: str, cliente_id: str, total: float, correlation_id: str | None = None):
    tipo_dto = estado if estado.startswith("PEDIDO_") else f"PEDIDO_{estado}"
    corr_id = correlation_id or str(uuid.uuid4())

    evento = {
        "eventId": str(uuid.uuid4()),
        "tipo": tipo_dto,
        "pedidoId": str(pedido_id),
        "clienteId": str(cliente_id),
        "total": float(total),
        "fecha": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }

    producer = _get_producer()
    future = producer.send(
        topic=os.environ.get("KAFKA_TOPIC_PEDIDOS", "pedidos.eventos"),
        key=str(pedido_id),
        value=evento,
        headers=[("correlationId", corr_id.encode("utf-8"))],
    )
    record_metadata = future.get(timeout=5)
    return {
        "eventId": evento["eventId"],
        "particion": record_metadata.partition,
        "offset": record_metadata.offset,
    }