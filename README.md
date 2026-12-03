# ms-andesstay-kafka-admin

Microservicio administrador de Apache Kafka de AndesStay. Usa el `AdminClient` de Kafka para crear, listar, modificar y eliminar tópicos e inspeccionar consumer groups (offsets y lag).

- Puerto: `8083`.
- API interna: exige el header `X-Internal-Token`. No se publica fuera de la red Docker.
- El frontend la usa a través del BFF (`/api/kafka/...`), que solo la permite al rol **ADMIN** (JWT de Entra ID o Cognito).

## Reglas de administración

| Regla | Detalle |
|---|---|
| Crear y eliminar | Solo tópicos con el prefijo `admin.` (`KAFKA_ADMIN_PREFIX`). |
| Tópicos protegidos | `reservation-events`, `catalog-events` y sus `.DLT`, más los internos `__*`. Se consultan y se puede cambiar su configuración, pero no se eliminan ni se les agregan particiones (cambiaría el reparto por clave y el orden por entidad). |
| Configuraciones editables | `retention.ms`, `retention.bytes`, `cleanup.policy`, `min.insync.replicas` (≤ factor de replicación), `max.message.bytes`, `segment.ms`. |
| Límites | 1–12 particiones, factor de replicación 1–3. |

## API

El BFF expone exactamente las mismas rutas (`/api/kafka/...`); el frontend las llama con el token del usuario ADMIN y el BFF agrega `X-Internal-Token`.

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/kafka/cluster` | — | `{clusterId, brokers:[{id, host, port, rack, controller}]}` |
| GET | `/api/kafka/topics?includeInternal=false` | — | `[{name, partitions, replicationFactor, internal, protectedTopic}]` |
| GET | `/api/kafka/topics/{name}` | — | `{name, internal, protectedTopic, messages, partitions:[{partition, leader, replicas, isr, earliestOffset, latestOffset}], configs:{...}}` |
| POST | `/api/kafka/topics` | `{name, partitions, replicationFactor, configs?}` | 201 + detalle del tópico |
| PUT | `/api/kafka/topics/{name}/configs` | `{configs:{"retention.ms":"86400000"}}` | detalle del tópico |
| POST | `/api/kafka/topics/{name}/partitions` | `{totalPartitions}` | detalle del tópico |
| DELETE | `/api/kafka/topics/{name}` | — | 204 |
| GET | `/api/kafka/consumer-groups` | — | `[{groupId, state, members, coordinator}]` |
| GET | `/api/kafka/consumer-groups/{groupId}` | — | `{groupId, state, coordinator, members:[{memberId, clientId, host, assignment}], offsets:[{topic, partition, committedOffset, logEndOffset, lag}], totalLag}` |

Solo en el BFF: `GET /api/kafka/events/{reservations|catalog}` devuelve los últimos eventos publicados y consumidos por ese microservicio (`[{at, direction, topic, partition, offset, key, eventId, eventType, outcome}]`).

Errores (cuerpo `{status, error, message}`): 400 entrada inválida (incluye crear un tópico sin prefijo `admin.`), 403 eliminar o agregar particiones a un tópico protegido o sin prefijo `admin.`, 404 tópico o grupo inexistente, 409 tópico ya existe, 503 cluster no disponible.

## Variables de entorno

| Variable | Obligatoria | Por defecto |
|---|---|---|
| `INTERNAL_TOKEN` | Sí | — (sin ella no arranca) |
| `KAFKA_BOOTSTRAP_SERVERS` | No | `localhost:29092,localhost:29093,localhost:29094` (cluster local de andesstay-infraestructura) |
| `KAFKA_ADMIN_PREFIX` | No | `admin.` |
| `KAFKA_PROTECTED_TOPICS` | No | `reservation-events,catalog-events,reservation-events.DLT,catalog-events.DLT` |
| `KAFKA_ADMIN_TIMEOUT` | No | `15s` |

## Ejecutar y probar

```bash
mvn test            # usa un broker Kafka embebido; requiere JDK 17-21
mvn -DskipTests package
INTERNAL_TOKEN=... java -jar target/ms-andesstay-kafka-admin-1.0.0.jar
curl -H "X-Internal-Token: $INTERNAL_TOKEN" localhost:8083/api/kafka/topics
```

Docker: `docker build -t ms-andesstay-kafka-admin .`
