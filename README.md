# Backend Pedidos 360 - Serverless E-Commerce & Event Streaming

Un backend de grado de producción para una plataforma de pedidos de comida, construido con una arquitectura Serverless híbrida orientada a eventos en AWS. Combina microservicios HTTP, mensajería Pub/Sub con SNS/SQS y streaming de eventos en tiempo real con Apache Kafka.

## Arquitectura y Tecnologías

El sistema utiliza un enfoque de microservicios distribuidos, eliminando la necesidad de gestionar servidores de aplicación tradicionales y optimizando los costos mediante `httpApi`.

-   **Infraestructura:** AWS Lambda, API Gateway (HTTP API V2), Amazon VPC (Gateway Endpoint para DynamoDB), Serverless Framework.
-   **Lenguajes y Runtimes:** Python 3.13 (API principal, workers SQS y productor Kafka) y Node.js 22.x (consumidores Kafka y API de monitoreo).
-   **Base de Datos:** Amazon DynamoDB con facturación `PAY_PER_REQUEST` (tablas independientes para Pedidos, Catálogo, Reportes/KPIs y Auditoría).
-   **Eventos y Streaming:**
    -   **Amazon SNS + SQS:** Patrón Pub/Sub para desacoplamiento operativo (descuento de stock, notificaciones por correo, tickets de cocina y boletas) con soporte para reintentos parciales y *Dead Letter Queues* (DLQ).
    -   **Apache Kafka (EC2 + Docker Compose):** Clúster de 3 brokers con 3 nodos ZooKeeper y Kafka UI para ingesta de eventos de dominio (`pedidos.eventos`) y tolerancia a fallos mediante *Dead Letter Topic* (`pedidos.eventos.dlt`).
-   **Autenticación y Seguridad:** Microsoft Entra ID (Azure AD) con validación nativa JWT en API Gateway.

## Características Principales

-   **Seguridad Zero-Trust en la Frontera:** Control de acceso validado criptográficamente en API Gateway mediante Entra ID. Las peticiones sin token, con token expirado o de otro tenant son rechazadas con `401 Unauthorized` antes de invocar las funciones Lambda.
-   **Máquina de Estados Finita (FSM):** Lógica estricta de transiciones (`CREADO -> ACEPTADO -> EN_PREPARACION -> DESPACHADO -> ENTREGADO`, además de `CANCELADO`) para evitar estados inválidos en el ciclo de vida del pedido.
-   **Desacoplamiento Operativo y Resiliencia (SNS / SQS):** Cuando un pedido cambia de estado, `actualizarEstadoPedido` publica eventos hacia SNS para disparar de forma asíncrona `descontarStockEvento`, envío de correos, tickets de cocina y generación de boletas. Los workers en `notificaciones.py` implementan **Partial Batch Responses** (`batchItemFailures`) para reintentar únicamente los mensajes con fallos transitorios y enrutan mensajes con errores no recuperables hacia sus respectivas **Dead Letter Queues (DLQ)**.
-   **Streaming de Eventos e Idempotencia (Kafka + DynamoDB):**
    -   Al crear o actualizar un pedido, `src/kafka_producer.py` normaliza el evento al contrato DTO (`PEDIDO_<ESTADO>`) y lo publica en el tópico `pedidos.eventos`.
    -   Los consumidores `reportConsumer` y `auditConsumer` se ejecutan dentro de la VPC conectándose por red privada a los brokers de Kafka, validan el esquema del mensaje (desviando payloads inválidos a `pedidos.eventos.dlt`) y garantizan **procesamiento idempotente** mediante operaciones atómicas en DynamoDB.

## Estructura del Proyecto

    ├── infra/
    │   └── kafka/
    │       ├── docker-compose.yml  # Clúster Kafka (3 brokers + 3 ZooKeeper + Kafka UI)
    │       └── .env.example        # Plantilla de IPs pública y privada de la EC2
    ├── src/
    │   ├── pedidos.py              # Microservicio: Gestión de órdenes, FSM y emisión de eventos
    │   ├── catalogo.py             # Microservicio: Gestión de productos y stock
    │   ├── notificaciones.py       # Workers SQS: Email, ticket de cocina, boleta y enrutamiento a DLQ
    │   ├── admin_colas.py          # Administración SQS: Creación y eliminación dinámica de colas
    │   ├── kafka_producer.py       # Productor Kafka: Mapeo DTO y publicación en pedidos.eventos
    │   └── utils.py                # Utilidades: CORS global y extracción de Claims JWT
    ├── kafka_consumers/
    │   ├── audit.js                # Consumidor Kafka (auditoría) y handler GET /api/monitor/eventos
    │   ├── report.js               # Consumidor Kafka (métricas) y handler GET /api/monitor/kpis
    │   ├── package.json            # Dependencias Node.js para consumidores (kafkajs, AWS SDK v3)
    │   └── shared/                 # Validación DTO, configuración de tópicos y wrapper Lambda-Kafka
    ├── serverless.yml              # Infraestructura como Código (IaC)
    ├── .env.example                # Plantilla de variables de entorno del backend
    └── README.md

## Instalación y Despliegue

### 1. Prerrequisitos
-   Cuenta de AWS configurada (`aws configure`) en la región `us-east-1`.
-   Instancia EC2 Ubuntu con Docker y Docker Compose instalados, con Security Group habilitando los puertos `9092-9094` (acceso externo), `8080` (Kafka UI) y `19092-19094` (tráfico interno de VPC).
-   VPC Gateway Endpoint activo para `com.amazonaws.us-east-1.dynamodb`.
-   Node.js 22+, Python 3.13 y Serverless Framework instalados: `npm install -g serverless`

### 2. Levantar el Clúster Kafka en EC2
Copia los archivos de `infra/kafka/` a tu instancia EC2, configura las IPs pública (Elastic IP) y privada (`172.31.x.x`) y arranca los contenedores:

    cp infra/kafka/.env.example infra/kafka/.env
    # Editar KAFKA_HOST y KAFKA_PRIVATE_HOST en .env
    docker compose -f infra/kafka/docker-compose.yml up -d

### 3. Instalación de Dependencias de Consumidores
Instala las dependencias Node.js necesarias para las Lambdas consumidoras de Kafka:

    cd kafka_consumers && npm install && cd ..

### 4. Configuración de Entorno (Entra ID y Kafka)
Crea el archivo `.env` en la raíz del proyecto a partir de la plantilla:

    cp .env.example .env

Edita `.env` con las credenciales de Microsoft Entra ID y los parámetros de red de tu clúster Kafka:

    # Microsoft Entra ID
    ENTRA_TENANT_ID=tu-tenant-id
    ENTRA_CLIENT_ID=tu-client-id

    # Brokers Kafka (IP pública para productor Python)
    KAFKA_BROKERS=<ELASTIC_IP_EC2>:9092,<ELASTIC_IP_EC2>:9093,<ELASTIC_IP_EC2>:9094

    # Brokers Kafka y red privada (VPC para Lambdas consumidoras)
    KAFKA_BROKER_1=<IP_PRIVADA_EC2>:19092
    KAFKA_BROKER_2=<IP_PRIVADA_EC2>:19093
    KAFKA_BROKER_3=<IP_PRIVADA_EC2>:19094
    KAFKA_SG_ID=sg-xxxxxxxx
    SUBNET_ID_1=subnet-xxxxxxxx
    SUBNET_ID_2=subnet-yyyyyyyy

### 5. Despliegue en AWS
Despliega toda la infraestructura (Lambdas, DynamoDB, SNS/SQS, Event Source Mappings de Kafka y API Gateway) de forma manual con:

    sls deploy

## API Endpoints (Entorno dev)

URL Base: `https://3pl5bh2pv0.execute-api.us-east-1.amazonaws.com`

Todas las peticiones protegidas deben incluir la cabecera: `Authorization: Bearer <TOKEN_JWT>`

### Catálogo
| Método | Endpoint | Autorización | Función Lambda |
| :--- | :--- | :--- | :--- |
| **GET** | `/api/catalog` | **Pública** | `listarProductos` |
| **POST** | `/api/catalog` | Protegida | `crearProducto` |
| **PATCH** | `/api/catalog/{id}` | Protegida | `actualizarProducto` |
| **PATCH** | `/api/catalog/{id}/stock` | Protegida | `actualizarStockProducto` |
| **DELETE**| `/api/catalog/{id}` | Protegida | `eliminarProducto` |

### Pedidos
| Método | Endpoint | Autorización | Función Lambda |
| :--- | :--- | :--- | :--- |
| **GET** | `/api/orders` | Protegida | `listarPedidos` |
| **POST** | `/api/orders` | Protegida | `crearPedido` |
| **GET** | `/api/orders/{id}` | Protegida | `obtenerPedido` |
| **PATCH** | `/api/orders/{id}/estado` | Protegida | `actualizarEstadoPedido` |

### Monitoreo y Analítica (Kafka)
| Método | Endpoint | Autorización | Función Lambda |
| :--- | :--- | :--- | :--- |
| **GET** | `/api/monitor/kpis` | **Pública** | `monitorKpis` |
| **GET** | `/api/monitor/eventos` | **Pública** | `monitorEventos` |

### Suscripciones y Colas (SQS)
| Método | Endpoint | Autorización | Función Lambda |
| :--- | :--- | :--- | :--- |
| **POST** | `/api/queues` | Protegida | `crearCola` |
| **DELETE** | `/api/queues` | Protegida | `eliminarCola` |

> **Nota sobre funciones asíncronas:** Las funciones `descontarStockEvento`, `notificar-email`, `ticket-cocina` y `generar-boleta` son invocadas internamente por eventos SNS/SQS. Por su parte, `reportConsumer` y `auditConsumer` son invocadas automáticamente por AWS Lambda Event Source Mapping al detectar nuevos mensajes en el tópico `pedidos.eventos` de Kafka.

## Sistema de Roles y Autorización

La identidad es gestionada por Microsoft Entra ID (IDaaS), y el control de acceso se aplica en cada función Lambda analizando el claim `roles` inyectado en el token JWT.

Para que el backend aplique correctamente las reglas de negocio, el administrador del Tenant en Azure debe crear y asignar los siguientes App Roles exactos:

-   **Cliente**: Dueño de su información. Puede crear pedidos y consultar exclusivamente su propio historial.
-   **Operador**: Encargado de logística y atención. Puede listar la cola global de pedidos, crear nuevos pedidos (simulando atención en caja) y avanzar la máquina de estados de los pedidos en curso. No tiene permisos de escritura sobre el catálogo.
-   **Administrador**: Tiene control exclusivo sobre el CRUD del catálogo (crear, editar, eliminar productos y realizar ajustes manuales de stock) y la administración dinámica de colas SQS (`/api/queues`). De acuerdo con el flujo de negocio, no crea pedidos operativamente.

**Excepciones de Acceso Público:**
-   `GET /api/catalog`: Permite que cualquier usuario no autenticado visualice el menú disponible.
-   `GET /api/monitor/kpis` y `GET /api/monitor/eventos`: Exponen las métricas agregadas y la bitácora de eventos procesados por los consumidores Kafka para el dashboard de monitoreo en tiempo real.