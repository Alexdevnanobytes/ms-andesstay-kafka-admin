// =====================================================================================================
// AdminProperties · ms-andesstay-kafka-admin
// ROL KAFKA: REGLAS DE ADMINISTRACIÓN desde application.yml / variables de entorno:
//            KAFKA_ADMIN_PREFIX (admin.), KAFKA_PROTECTED_TOPICS (tópicos de negocio y DLT) y
//            KAFKA_ADMIN_TIMEOUT (espera máxima de cada operación del AdminClient).
// =====================================================================================================
package cl.andesstay.kafkaadmin;

import java.time.Duration;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Reglas de administración (prefijo andesstay.kafka-admin en application.yml). */
@ConfigurationProperties(prefix = "andesstay.kafka-admin")
public record AdminProperties(String managedPrefix, Set<String> protectedTopics, Duration timeout) {
    // -------------------------------------------------------------------------------------------------
    // [REGLA] ¿Lo administra la API? Solo si empieza con el prefijo (admin.).
    // -------------------------------------------------------------------------------------------------
    /** Tópicos que la API puede crear y eliminar. */
    public boolean isManaged(String topic) { return topic.startsWith(managedPrefix); }
    // -------------------------------------------------------------------------------------------------
    // [REGLA] ¿Está protegido? Los de la lista y cualquier interno de Kafka (__consumer_offsets...).
    // -------------------------------------------------------------------------------------------------
    /** Tópicos de negocio: solo lectura y cambios de configuración. */
    public boolean isProtected(String topic) { return protectedTopics.contains(topic) || topic.startsWith("__"); }
}
