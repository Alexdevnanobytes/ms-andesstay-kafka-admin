package cl.andesstay.kafkaadmin;

import java.time.Duration;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Reglas de administración (prefijo andesstay.kafka-admin en application.yml). */
@ConfigurationProperties(prefix = "andesstay.kafka-admin")
public record AdminProperties(String managedPrefix, Set<String> protectedTopics, Duration timeout) {
    /** Tópicos que la API puede crear y eliminar. */
    public boolean isManaged(String topic) { return topic.startsWith(managedPrefix); }
    /** Tópicos de negocio: solo lectura y cambios de configuración. */
    public boolean isProtected(String topic) { return protectedTopics.contains(topic) || topic.startsWith("__"); }
}
