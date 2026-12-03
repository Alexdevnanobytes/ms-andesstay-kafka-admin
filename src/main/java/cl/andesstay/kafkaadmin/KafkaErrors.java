// =====================================================================================================
// KafkaErrors · ms-andesstay-kafka-admin
// ROL KAFKA: TRADUCCIÓN DE ERRORES. Convierte las excepciones del AdminClient en respuestas HTTP:
//            404 no existe · 409 ya existe · 400 parámetros inválidos · 503 cluster no disponible ·
//            502 cualquier otro error de Kafka.
// =====================================================================================================
package cl.andesstay.kafkaadmin;

import org.apache.kafka.common.errors.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Traduce las excepciones del AdminClient a códigos HTTP con un mensaje claro para el panel. */
final class KafkaErrors {
    private KafkaErrors() { }

    // -------------------------------------------------------------------------------------------------
    // [TRADUCIR] Excepción de Kafka -> ResponseStatusException con código y mensaje claro.
    // -------------------------------------------------------------------------------------------------
    static ResponseStatusException translate(Throwable cause) {
        if (cause instanceof UnknownTopicOrPartitionException)
            return new ResponseStatusException(HttpStatus.NOT_FOUND, "El tópico no existe");
        if (cause instanceof GroupIdNotFoundException)
            return new ResponseStatusException(HttpStatus.NOT_FOUND, "El consumer group no existe");
        if (cause instanceof TopicExistsException)
            return new ResponseStatusException(HttpStatus.CONFLICT, "El tópico ya existe");
        if (cause instanceof InvalidPartitionsException || cause instanceof InvalidReplicationFactorException
            || cause instanceof InvalidConfigurationException || cause instanceof InvalidTopicException
            || cause instanceof PolicyViolationException || cause instanceof InvalidRequestException)
            return new ResponseStatusException(HttpStatus.BAD_REQUEST, cause.getMessage());
        if (cause instanceof org.apache.kafka.common.errors.TimeoutException || cause instanceof DisconnectException)
            return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "El cluster Kafka no está disponible");
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Error de Kafka: " + cause.getMessage());
    }
}
