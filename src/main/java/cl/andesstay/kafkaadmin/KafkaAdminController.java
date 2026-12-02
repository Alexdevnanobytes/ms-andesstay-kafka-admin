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
    public KafkaAdminController(KafkaAdminService service) { this.service = service; }

    // Brokers del cluster y cuál es el controlador.
    @GetMapping("/cluster") public Cluster cluster() { return service.cluster(); }

    // Tópicos (sin los internos __consumer_offsets, etc., salvo que includeInternal=true).
    @GetMapping("/topics")
    public List<TopicSummary> topics(@RequestParam(defaultValue = "false") boolean includeInternal) {
        return service.topics(includeInternal);
    }

    // Detalle: particiones (líder, réplicas, ISR, offsets), cantidad de mensajes y configuración.
    @GetMapping("/topics/{name}")
    public TopicDetail topic(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name) { return service.topic(name); }

    @PostMapping("/topics") @ResponseStatus(HttpStatus.CREATED)
    public TopicDetail create(@Valid @RequestBody CreateTopicRequest request) { return service.create(request); }

    @PutMapping("/topics/{name}/configs")
    public TopicDetail updateConfigs(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name,
                                     @Valid @RequestBody UpdateConfigsRequest request) {
        return service.updateConfigs(name, request);
    }

    @PostMapping("/topics/{name}/partitions")
    public TopicDetail addPartitions(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name,
                                     @Valid @RequestBody AddPartitionsRequest request) {
        return service.addPartitions(name, request);
    }

    @DeleteMapping("/topics/{name}") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable @Pattern(regexp = Models.TOPIC_NAME) String name) { service.delete(name); }

    // Consumer groups: estado, miembros y lag por partición.
    @GetMapping("/consumer-groups") public List<GroupSummary> groups() { return service.groups(); }

    @GetMapping("/consumer-groups/{groupId}")
    public GroupDetail group(@PathVariable @Pattern(regexp = "[A-Za-z0-9._-]{1,249}") String groupId) {
        return service.group(groupId);
    }
}
