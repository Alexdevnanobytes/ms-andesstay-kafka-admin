// Punto de entrada del microservicio administrador de Kafka (puerto 8083).
// Expone una API REST interna para crear, listar, modificar y eliminar tópicos e inspeccionar
// consumer groups (offsets y lag) usando el AdminClient de Apache Kafka. El BFF la publica solo para ADMIN.
package cl.andesstay.kafkaadmin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class KafkaAdminApplication {
    public static void main(String[] args) { SpringApplication.run(KafkaAdminApplication.class, args); }
}
