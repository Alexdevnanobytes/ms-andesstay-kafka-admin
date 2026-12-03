// =====================================================================================================
// KafkaAdminController · ms-andesstay-kafka-admin
// ROL KAFKA: API REST de administración (/api/kafka/...). Solo recibe la petición HTTP, valida la
//            entrada (@Valid, @Pattern) y llama a KafkaAdminService, que habla con Kafka.
// SEGURIDAD: InternalSecurity exige X-Internal-Token; el BFF reenvía estas mismas rutas solo al rol ADMIN.
// =====================================================================================================
package cl.andesstay.kafkaadmin;

import cl.andesstay.kafkaadmin.Models.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

/**
 * API REST interna de administración de Kafka (/api/kafka). InternalSecurity exige X-Internal-Token;
 * el BFF la expone al frontend solo para el rol ADMIN.
 */
@RestController
@Validated
@RequestMapping("/api/kafka")
public class KafkaAdminController {
    private final KafkaAdminService service;
    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta el servicio.
    // -------------------------------------------------------------------------------------------------
    public KafkaAdminController(KafkaAdminService service) { this.service = service; }

    // -------------------------------------------------------------------------------------------------
    // [GET /cluster] Brokers del cluster y cuál es el controlador.
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/cluster") public Cluster cluster() { return service.cluster(); }

    // -------------------------------------------------------------------------------------------------
    // [GET /topics] Tópicos (sin los internos __consumer_offsets, etc., salvo que includeInternal=true).
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/topics")
    public List<TopicSummary> topics(@RequestParam(defaultValue = "false") boolean includeInternal) {
        return service.topics(includeInternal);
    }

    // -------------------------------------------------------------------------------------------------
    // [GET /topics/{name}] Detalle: particiones (líder, réplicas, ISR, offsets), mensajes y configuración.
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/topics/{name}")
    public TopicDetail topic(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name) { return service.topic(name); }

    // -------------------------------------------------------------------------------------------------
    // [POST /topics] Crea un tópico admin.* -> 201 con el detalle.
    // -------------------------------------------------------------------------------------------------
    @PostMapping("/topics") @ResponseStatus(HttpStatus.CREATED)
    public TopicDetail create(@Valid @RequestBody CreateTopicRequest request) { return service.create(request); }

    // -------------------------------------------------------------------------------------------------
    // [PUT /topics/{name}/configs] Cambia configuraciones permitidas (ej. retention.ms).
    // -------------------------------------------------------------------------------------------------
    @PutMapping("/topics/{name}/configs")
    public TopicDetail updateConfigs(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name,
                                     @Valid @RequestBody UpdateConfigsRequest request) {
        return service.updateConfigs(name, request);
    }

    // -------------------------------------------------------------------------------------------------
    // [POST /topics/{name}/partitions] Aumenta particiones (no en tópicos protegidos).
    // -------------------------------------------------------------------------------------------------
    @PostMapping("/topics/{name}/partitions")
    public TopicDetail addPartitions(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name,
                                     @Valid @RequestBody AddPartitionsRequest request) {
        return service.addPartitions(name, request);
    }

    // -------------------------------------------------------------------------------------------------
    // [DELETE /topics/{name}] Elimina un tópico admin.* -> 204.
    // -------------------------------------------------------------------------------------------------
    @DeleteMapping("/topics/{name}") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name) { service.delete(name); }

    // -------------------------------------------------------------------------------------------------
    // [GET /consumer-groups] Consumer groups con estado, miembros y coordinador.
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/consumer-groups") public List<GroupSummary> groups() { return service.groups(); }

    // -------------------------------------------------------------------------------------------------
    // [GET /consumer-groups/{groupId}] Miembros, offsets confirmados y lag por partición.
    // -------------------------------------------------------------------------------------------------
    @GetMapping("/consumer-groups/{groupId}")
    public GroupDetail group(@PathVariable @Pattern(regexp = "[A-Za-z0-9._-]{1,249}") String groupId) {
        return service.group(groupId);
    }
}
