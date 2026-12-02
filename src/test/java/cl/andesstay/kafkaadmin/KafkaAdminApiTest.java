package cl.andesstay.kafkaadmin;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

/**
 * API de administración contra un broker Kafka embebido: CRUD de tópicos, reglas de protección,
 * validación de entradas, consumer groups con lag y seguridad interna.
 */
@SpringBootTest(properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}", "internal.token=test-secret"})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3, topics = "reservation-events")
class KafkaAdminApiTest {
    @Autowired MockMvc mvc;
    @Autowired EmbeddedKafkaBroker broker;

    private MockHttpServletRequestBuilder auth(MockHttpServletRequestBuilder request) {
        return request.header("X-Internal-Token", "test-secret").contentType(MediaType.APPLICATION_JSON);
    }

    @Test void rejectsCallsWithoutInternalToken() throws Exception {
        mvc.perform(get("/api/kafka/topics")).andExpect(status().isUnauthorized());
    }

    @Test void describesClusterAndBusinessTopic() throws Exception {
        mvc.perform(auth(get("/api/kafka/cluster")))
            .andExpect(status().isOk()).andExpect(jsonPath("$.brokers", hasSize(1)))
            .andExpect(jsonPath("$.brokers[0].controller").value(true));
        mvc.perform(auth(get("/api/kafka/topics")))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[?(@.name=='reservation-events')].protectedTopic").value(true))
            .andExpect(jsonPath("$[?(@.name=='__consumer_offsets')]").isEmpty());
        mvc.perform(auth(get("/api/kafka/topics/reservation-events")))
            .andExpect(status().isOk()).andExpect(jsonPath("$.partitions", hasSize(3)))
            .andExpect(jsonPath("$.configs['retention.ms']").exists());
    }

    @Test void fullLifecycleOfAnAdministeredTopic() throws Exception {
        mvc.perform(auth(post("/api/kafka/topics")).content("""
                {"name":"admin.demo","partitions":2,"replicationFactor":1,"configs":{"retention.ms":"3600000"}}"""))
            .andExpect(status().isCreated()).andExpect(jsonPath("$.partitions", hasSize(2)))
            .andExpect(jsonPath("$.configs['retention.ms']").value("3600000"));
        mvc.perform(auth(post("/api/kafka/topics")).content("""
                {"name":"admin.demo","partitions":2,"replicationFactor":1}"""))
            .andExpect(status().isConflict());
        mvc.perform(auth(put("/api/kafka/topics/admin.demo/configs")).content("""
                {"configs":{"retention.ms":"86400000","cleanup.policy":"compact"}}"""))
            .andExpect(status().isOk()).andExpect(jsonPath("$.configs['retention.ms']").value("86400000"))
            .andExpect(jsonPath("$.configs['cleanup.policy']").value("compact"));
        mvc.perform(auth(post("/api/kafka/topics/admin.demo/partitions")).content("{\"totalPartitions\":4}"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.partitions", hasSize(4)));
        mvc.perform(auth(delete("/api/kafka/topics/admin.demo"))).andExpect(status().isNoContent());
    }

    @Test void protectsBusinessTopicsAndValidatesInput() throws Exception {
        mvc.perform(auth(delete("/api/kafka/topics/reservation-events"))).andExpect(status().isForbidden());
        mvc.perform(auth(post("/api/kafka/topics/reservation-events/partitions")).content("{\"totalPartitions\":6}"))
            .andExpect(status().isForbidden());
        mvc.perform(auth(post("/api/kafka/topics")).content("""
                {"name":"sin-prefijo","partitions":1,"replicationFactor":1}"""))
            .andExpect(status().isBadRequest());
        mvc.perform(auth(post("/api/kafka/topics")).content("""
                {"name":"admin.malo","partitions":50,"replicationFactor":1}"""))
            .andExpect(status().isBadRequest());
        mvc.perform(auth(put("/api/kafka/topics/reservation-events/configs")).content("""
                {"configs":{"unclean.leader.election.enable":"true"}}"""))
            .andExpect(status().isBadRequest());
        mvc.perform(auth(put("/api/kafka/topics/reservation-events/configs")).content("""
                {"configs":{"min.insync.replicas":"3"}}"""))
            .andExpect(status().isBadRequest());
        mvc.perform(auth(get("/api/kafka/topics/no.existe"))).andExpect(status().isNotFound());
    }

    @Test void reportsConsumerGroupLag() throws Exception {
        var producerFactory = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
            new StringSerializer(), new StringSerializer());
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        for (int i = 0; i < 3; i++) template.send("reservation-events", 0, "k" + i, "{\"n\":" + i + "}").get();
        producerFactory.destroy();

        var props = KafkaTestUtils.consumerProps("test-lag-group", "false", broker);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.assign(List.of(new TopicPartition("reservation-events", 0)));
            consumer.commitSync(Map.of(new TopicPartition("reservation-events", 0), new OffsetAndMetadata(1)), Duration.ofSeconds(5));
        }

        mvc.perform(auth(get("/api/kafka/consumer-groups")))
            .andExpect(status().isOk()).andExpect(jsonPath("$[?(@.groupId=='test-lag-group')]").isNotEmpty());
        mvc.perform(auth(get("/api/kafka/consumer-groups/test-lag-group")))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.offsets[0].committedOffset").value(1))
            .andExpect(jsonPath("$.offsets[0].logEndOffset").value(3))
            .andExpect(jsonPath("$.totalLag").value(2));
        mvc.perform(auth(get("/api/kafka/consumer-groups/no-existe"))).andExpect(status().isNotFound());
    }
}
