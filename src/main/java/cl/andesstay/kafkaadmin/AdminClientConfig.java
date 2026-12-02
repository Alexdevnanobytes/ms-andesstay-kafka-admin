package cl.andesstay.kafkaadmin;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Crea un AdminClient de Apache Kafka con la configuración que Spring Boot arma desde spring.kafka.*
 * (bootstrap servers, client-id, timeouts). Es thread-safe y se reutiliza en todas las peticiones;
 * Spring lo cierra al detener la aplicación.
 */
@Configuration
public class AdminClientConfig {
    @Bean(destroyMethod = "close")
    AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
