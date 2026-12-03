// =====================================================================================================
// Models · ms-andesstay-kafka-admin
// ROL KAFKA: DTO DE LA API de administración. Entradas validadas antes de llegar a Kafka
//            (nombre válido, 1-12 particiones, RF 1-3) y salidas que lee el panel del frontend.
// =====================================================================================================
package cl.andesstay.kafkaadmin;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import java.util.List;
import java.util.Map;

/** DTO de entrada y salida de la API de administración. */
public final class Models {
    private Models() { }

    // ---- Entradas (validadas antes de llegar a Kafka)
    /** Nombres válidos en Kafka: letras, números, punto, guion bajo y guion; máximo 249 caracteres. */
    public static final String TOPIC_NAME = "[A-Za-z0-9._-]{1,249}";

    public record CreateTopicRequest(
        @Pattern(regexp = TOPIC_NAME) String name,
        @Min(1) @Max(12) int partitions,
        @Min(1) @Max(3) short replicationFactor,
        Map<String, String> configs) { }

    public record UpdateConfigsRequest(@NotEmpty Map<String, String> configs) { }

    public record AddPartitionsRequest(@Min(2) @Max(12) int totalPartitions) { }

    // ---- Salidas
    public record Broker(int id, String host, int port, String rack, boolean controller) { }
    public record Cluster(String clusterId, List<Broker> brokers) { }
    public record TopicSummary(String name, int partitions, int replicationFactor, boolean internal, boolean protectedTopic) { }
    public record PartitionInfo(int partition, Integer leader, List<Integer> replicas, List<Integer> isr,
                                long earliestOffset, long latestOffset) { }
    public record TopicDetail(String name, boolean internal, boolean protectedTopic, long messages,
                              List<PartitionInfo> partitions, Map<String, String> configs) { }
    public record GroupSummary(String groupId, String state, int members, Integer coordinator) { }
    public record Member(String memberId, String clientId, String host, List<String> assignment) { }
    public record GroupOffset(String topic, int partition, long committedOffset, long logEndOffset, long lag) { }
    public record GroupDetail(String groupId, String state, Integer coordinator, List<Member> members,
                              List<GroupOffset> offsets, long totalLag) { }
}
