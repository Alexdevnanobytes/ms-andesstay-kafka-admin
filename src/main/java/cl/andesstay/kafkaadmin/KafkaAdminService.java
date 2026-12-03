// =====================================================================================================
// KafkaAdminService · ms-andesstay-kafka-admin
// ROL KAFKA: ADMINISTRACIÓN DEL CLUSTER con AdminClient (la API oficial de Kafka para administrar).
// QUÉ HACE : cluster (brokers y controlador) · tópicos (listar, describir, crear, modificar config,
//            agregar particiones, eliminar) · consumer groups (listar, offsets y lag por partición).
// REGLAS   : solo se crean/eliminan tópicos "admin.*"; los de negocio, sus DLT y los internos (__*)
//            están protegidos; solo se modifican configuraciones de una lista blanca.
// NOTA     : cada llamada a AdminClient devuelve un KafkaFuture; await() espera con tiempo máximo y
//            KafkaErrors traduce los errores de Kafka a códigos HTTP (404, 409, 400, 503...).
// =====================================================================================================
package cl.andesstay.kafkaadmin;

import cl.andesstay.kafkaadmin.Models.*;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/**
 * Operaciones de administración sobre el cluster Kafka con AdminClient.
 *
 * Reglas:
 * - Solo se crean y eliminan tópicos con el prefijo administrado (admin. por defecto).
 * - Los tópicos de negocio, sus DLT y los internos (__*) están protegidos: no se eliminan ni se les
 *   agregan particiones (eso cambiaría a qué partición va cada clave y rompería el orden por entidad).
 * - Solo se pueden modificar configuraciones de una lista conocida.
 */
@Service
public class KafkaAdminService {
    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    // Lista blanca de configuraciones de tópico que la API muestra y permite modificar.
    /** Configuraciones que se muestran y que la API permite modificar. */
    static final List<String> EDITABLE_CONFIGS = List.of(TopicConfig.RETENTION_MS_CONFIG, TopicConfig.RETENTION_BYTES_CONFIG,
        TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, TopicConfig.MAX_MESSAGE_BYTES_CONFIG,
        TopicConfig.SEGMENT_MS_CONFIG);

    private final AdminClient admin;        // cliente de administración (bean de AdminClientConfig)
    private final AdminProperties rules;    // prefijo administrado, tópicos protegidos y timeout

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public KafkaAdminService(AdminClient admin, AdminProperties rules) { this.admin = admin; this.rules = rules; }

    // #################################################################################################
    // BLOQUE 1 · CLUSTER
    // #################################################################################################

    // -------------------------------------------------------------------------------------------------
    // [CLUSTER] Id del cluster y brokers, marcando cuál es el controlador.
    // describeCluster() devuelve tres futuros: controlador, nodos e id.
    // -------------------------------------------------------------------------------------------------
    public Cluster cluster() {
        DescribeClusterResult result = admin.describeCluster();
        Node controller = await(result.controller());
        List<Broker> brokers = await(result.nodes()).stream()
            .sorted(Comparator.comparingInt(Node::id))
            .map(n -> new Broker(n.id(), n.host(), n.port(), n.rack(), controller != null && controller.id() == n.id()))
            .toList();
        return new Cluster(await(result.clusterId()), brokers);
    }

    // #################################################################################################
    // BLOQUE 2 · TÓPICOS
    // #################################################################################################

    // -------------------------------------------------------------------------------------------------
    // [LISTAR TÓPICOS] Nombre, particiones, factor de replicación, si es interno y si está protegido.
    // listTopics() trae los nombres y describeTopics() el detalle de cada uno.
    // -------------------------------------------------------------------------------------------------
    public List<TopicSummary> topics(boolean includeInternal) {
        Set<String> names = await(admin.listTopics(new ListTopicsOptions().listInternal(includeInternal)).names());
        return await(admin.describeTopics(names).allTopicNames()).values().stream()
            .sorted(Comparator.comparing(TopicDescription::name))
            .map(t -> new TopicSummary(t.name(), t.partitions().size(),
                t.partitions().isEmpty() ? 0 : t.partitions().get(0).replicas().size(), t.isInternal(), rules.isProtected(t.name())))
            .toList();
    }

    // -------------------------------------------------------------------------------------------------
    // [DETALLE DE TÓPICO] Por partición: líder, réplicas, ISR y offsets inicial/final.
    // Mensajes retenidos = suma de (offset final - offset inicial). Incluye la configuración editable.
    // -------------------------------------------------------------------------------------------------
    public TopicDetail topic(String name) {
        TopicDescription description = await(admin.describeTopics(List.of(name)).allTopicNames()).get(name);
        List<TopicPartition> partitions = description.partitions().stream().map(p -> new TopicPartition(name, p.partition())).toList();
        Map<TopicPartition, Long> earliest = offsets(partitions, OffsetSpec.earliest());
        Map<TopicPartition, Long> latest = offsets(partitions, OffsetSpec.latest());
        List<PartitionInfo> info = description.partitions().stream().map(p -> {
            TopicPartition tp = new TopicPartition(name, p.partition());
            return new PartitionInfo(p.partition(), p.leader() == null ? null : p.leader().id(),
                p.replicas().stream().map(Node::id).toList(), p.isr().stream().map(Node::id).toList(),
                earliest.getOrDefault(tp, 0L), latest.getOrDefault(tp, 0L));
        }).toList();
        long messages = info.stream().mapToLong(p -> p.latestOffset() - p.earliestOffset()).sum();
        return new TopicDetail(name, description.isInternal(), rules.isProtected(name), messages, info, configs(name));
    }

    // -------------------------------------------------------------------------------------------------
    // [CREAR TÓPICO] Solo con el prefijo administrado (admin.). Valida las configuraciones iniciales,
    // lo crea con createTopics() y espera a que todos los brokers conozcan sus metadatos.
    // -------------------------------------------------------------------------------------------------
    public TopicDetail create(CreateTopicRequest request) {
        if (!rules.isManaged(request.name()))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "Solo se pueden crear tópicos con el prefijo '" + rules.managedPrefix() + "'");
        Map<String, String> configs = request.configs() == null ? Map.of() : request.configs();
        validateConfigKeys(configs, request.replicationFactor());
        NewTopic topic = new NewTopic(request.name(), request.partitions(), request.replicationFactor()).configs(configs);
        await(admin.createTopics(List.of(topic)).all());
        log.info("Tópico creado {} (particiones={}, réplicas={}, configs={})", request.name(), request.partitions(),
            request.replicationFactor(), configs);
        return awaitPropagation(request.name(), request.partitions());
    }

    // -------------------------------------------------------------------------------------------------
    // [MODIFICAR CONFIGURACIÓN] Ej. retention.ms. Usa incrementalAlterConfigs (SET): cambia solo las
    // claves enviadas y deja el resto igual. No se tocan los tópicos internos de Kafka.
    // -------------------------------------------------------------------------------------------------
    public TopicDetail updateConfigs(String name, UpdateConfigsRequest request) {
        TopicDescription description = await(admin.describeTopics(List.of(name)).allTopicNames()).get(name);
        if (description.isInternal()) throw forbidden("No se modifican tópicos internos de Kafka");
        validateConfigKeys(request.configs(), description.partitions().get(0).replicas().size());
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        List<AlterConfigOp> ops = request.configs().entrySet().stream()
            .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
            .toList();
        await(admin.incrementalAlterConfigs(Map.of(resource, ops)).all());
        log.info("Configuración de {} modificada: {}", name, request.configs());
        return topic(name);
    }

    // -------------------------------------------------------------------------------------------------
    // [AGREGAR PARTICIONES] Solo en tópicos no protegidos. En los de negocio está prohibido: con más
    // particiones cambia a qué partición va cada clave y se perdería el orden por reserva/unidad.
    // -------------------------------------------------------------------------------------------------
    public TopicDetail addPartitions(String name, AddPartitionsRequest request) {
        if (rules.isProtected(name))
            throw forbidden("El tópico " + name + " está protegido: agregar particiones cambiaría el reparto por clave");
        await(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(request.totalPartitions()))).all());
        log.info("Tópico {} ahora tiene {} particiones", name, request.totalPartitions());
        return awaitPropagation(name, request.totalPartitions());
    }

    // -------------------------------------------------------------------------------------------------
    // [ELIMINAR TÓPICO] Solo tópicos admin.* que no estén protegidos.
    // -------------------------------------------------------------------------------------------------
    public void delete(String name) {
        if (rules.isProtected(name) || !rules.isManaged(name))
            throw forbidden("Solo se pueden eliminar tópicos con el prefijo '" + rules.managedPrefix() + "'");
        await(admin.deleteTopics(List.of(name)).all());
        log.info("Tópico eliminado {}", name);
    }

    // #################################################################################################
    // BLOQUE 3 · CONSUMER GROUPS
    // #################################################################################################

    // -------------------------------------------------------------------------------------------------
    // [LISTAR GRUPOS] Id, estado (Stable, Empty, PreparingRebalance...), miembros y broker coordinador.
    // -------------------------------------------------------------------------------------------------
    public List<GroupSummary> groups() {
        List<String> ids = await(admin.listConsumerGroups().all()).stream().map(ConsumerGroupListing::groupId).sorted().toList();
        if (ids.isEmpty()) return List.of();
        return await(admin.describeConsumerGroups(ids).all()).values().stream()
            .sorted(Comparator.comparing(ConsumerGroupDescription::groupId))
            .map(g -> new GroupSummary(g.groupId(), g.state().toString(), g.members().size(),
                g.coordinator() == null ? null : g.coordinator().id()))
            .toList();
    }

    // -------------------------------------------------------------------------------------------------
    // [DETALLE DE GRUPO Y LAG] Por cada partición: offset confirmado por el grupo, offset final del
    // tópico y lag = final - confirmado (mensajes pendientes de procesar). Incluye miembros y asignación.
    // -------------------------------------------------------------------------------------------------
    public GroupDetail group(String groupId) {
        ConsumerGroupDescription g = await(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
        // Offsets confirmados (commit) por el grupo en cada partición.
        Map<TopicPartition, OffsetAndMetadata> committed =
            await(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());
        // Kafka no falla con un grupo desconocido: lo describe como DEAD, sin miembros ni offsets.
        if (g.state() == org.apache.kafka.common.ConsumerGroupState.DEAD && committed.isEmpty())
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "El consumer group no existe");
        // Particiones a revisar: las que tienen commit + las asignadas a algún miembro (aunque aún no tengan commit).
        Set<TopicPartition> partitions = new HashSet<>(committed.keySet());
        g.members().forEach(m -> partitions.addAll(m.assignment().topicPartitions()));
        // Offset final (log end offset) de cada partición.
        Map<TopicPartition, Long> ends = offsets(partitions, OffsetSpec.latest());

        List<GroupOffset> offsets = partitions.stream()
            .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
            .map(tp -> {
                OffsetAndMetadata c = committed.get(tp);
                // -1 = el grupo nunca confirmó en esta partición (todo lo que hay está pendiente).
                long committedOffset = c == null ? -1 : c.offset();
                long end = ends.getOrDefault(tp, 0L);
                return new GroupOffset(tp.topic(), tp.partition(), committedOffset, end,
                    committedOffset < 0 ? end : Math.max(0, end - committedOffset));
            }).toList();
        List<Member> members = g.members().stream()
            .map(m -> new Member(m.consumerId(), m.clientId(), m.host(), m.assignment().topicPartitions().stream()
                .map(TopicPartition::toString).sorted().toList()))
            .toList();
        return new GroupDetail(g.groupId(), g.state().toString(), g.coordinator() == null ? null : g.coordinator().id(),
            members, offsets, offsets.stream().mapToLong(GroupOffset::lag).sum());
    }

    // #################################################################################################
    // BLOQUE 4 · UTILIDADES INTERNAS
    // #################################################################################################

    // -------------------------------------------------------------------------------------------------
    // [ESPERAR PROPAGACIÓN] Reintenta describir el tópico cada 200 ms (máx. ~3 s).
    // -------------------------------------------------------------------------------------------------
    /**
     * Con varios brokers, los metadatos de un tópico recién creado (o de sus particiones nuevas) tardan
     * unos milisegundos en llegar a todos. Se reintenta la descripción hasta ~3 s antes de responder.
     */
    private TopicDetail awaitPropagation(String name, int expectedPartitions) {
        ResponseStatusException last = null;
        for (int attempt = 0; attempt < 15; attempt++) {
            try {
                TopicDetail detail = topic(name);
                if (detail.partitions().size() >= expectedPartitions) return detail;
            } catch (ResponseStatusException ex) {
                if (ex.getStatusCode() != HttpStatus.NOT_FOUND) throw ex;
                last = ex;
            }
            try { Thread.sleep(200); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }
        if (last != null) throw last;
        return topic(name);
    }

    // -------------------------------------------------------------------------------------------------
    // [LEER CONFIGURACIÓN] Solo las claves de la lista blanca, con su valor efectivo.
    // -------------------------------------------------------------------------------------------------
    private Map<String, String> configs(String topic) {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Config config = await(admin.describeConfigs(List.of(resource)).all()).get(resource);
        Map<String, String> result = new LinkedHashMap<>();
        EDITABLE_CONFIGS.forEach(key -> {
            ConfigEntry entry = config.get(key);
            if (entry != null) result.put(key, entry.value());
        });
        return result;
    }

    // -------------------------------------------------------------------------------------------------
    // [OFFSETS] listOffsets() para varias particiones a la vez (earliest = primero, latest = final).
    // -------------------------------------------------------------------------------------------------
    private Map<TopicPartition, Long> offsets(Collection<TopicPartition> partitions, OffsetSpec spec) {
        if (partitions.isEmpty()) return Map.of();
        Map<TopicPartition, OffsetSpec> request = partitions.stream().collect(Collectors.toMap(tp -> tp, tp -> spec));
        return await(admin.listOffsets(request).all()).entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    // -------------------------------------------------------------------------------------------------
    // [VALIDAR CONFIGURACIÓN] Rechaza claves fuera de la lista blanca y un min.insync.replicas mayor que
    // el factor de replicación (el tópico dejaría de aceptar escrituras con acks=all).
    // -------------------------------------------------------------------------------------------------
    private void validateConfigKeys(Map<String, String> configs, int replicationFactor) {
        List<String> unknown = configs.keySet().stream().filter(k -> !EDITABLE_CONFIGS.contains(k)).sorted().toList();
        if (!unknown.isEmpty())
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Configuraciones no permitidas: " + unknown
                + ". Permitidas: " + EDITABLE_CONFIGS);
        String minIsr = configs.get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG);
        if (minIsr != null && (!minIsr.matches("\\d+") || Integer.parseInt(minIsr) > replicationFactor))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "min.insync.replicas debe ser un número entre 1 y el factor de replicación (" + replicationFactor + ")");
    }

    // -------------------------------------------------------------------------------------------------
    // [403] Atajo para operaciones prohibidas por las reglas de administración.
    // -------------------------------------------------------------------------------------------------
    private static ResponseStatusException forbidden(String message) {
        return new ResponseStatusException(HttpStatus.FORBIDDEN, message);
    }

    // -------------------------------------------------------------------------------------------------
    // [ESPERAR RESULTADO] Bloquea hasta que el KafkaFuture termine, con el timeout configurado
    // (KAFKA_ADMIN_TIMEOUT). Errores de Kafka -> KafkaErrors.translate(); timeout -> 503.
    // -------------------------------------------------------------------------------------------------
    /** Espera un resultado del AdminClient con el tiempo máximo configurado. KafkaErrors traduce las fallas a HTTP. */
    private <T> T await(KafkaFuture<T> future) {
        try {
            return future.get(rules.timeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Operación interrumpida");
        } catch (ExecutionException e) {
            throw KafkaErrors.translate(e.getCause());
        } catch (TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "El cluster Kafka no respondió a tiempo");
        }
    }
}
