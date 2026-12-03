// =====================================================================================================
// AdminClientConfig · ms-andesstay-kafka-admin
// ROL KAFKA: CONEXIÓN AL CLUSTER. Crea el AdminClient con los bootstrap servers de KAFKA_BOOTSTRAP_SERVERS
//            (spring.kafka.bootstrap-servers en application.yml), client-id y timeouts.
// =====================================================================================================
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
    // -------------------------------------------------------------------------------------------------
    // [BEAN] Un solo AdminClient para toda la app; se cierra al apagar el servicio.
    // -------------------------------------------------------------------------------------------------
    @Bean(destroyMethod = "close")
    AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
