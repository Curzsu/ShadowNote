package com.tongji.counter.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tongji.counter.config.CounterConfig;
import com.tongji.counter.schema.CounterSchema;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class CounterEventProducerTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void publishesCounterEventWithEntityPartitionKey() throws Exception {
        CounterEventProducer producer = new CounterEventProducer(kafkaTemplate, objectMapper);
        CounterEvent event = CounterEvent.of("knowpost", "888", "like", CounterSchema.IDX_LIKE, 42L, 1);

        producer.publish(event);

        ArgumentCaptor<String> payloadCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq(CounterTopics.EVENTS), eq("knowpost:888"), payloadCaptor.capture());
        CounterEvent deserialized = objectMapper.readValue(payloadCaptor.getValue(), CounterEvent.class);
        assertThat(deserialized).isEqualTo(event);
    }

    @Test
    void buildsDedicatedBatchKafkaListenerContainerFactory() {
        CounterConfig config = new CounterConfig();
        KafkaProperties props = new KafkaProperties();

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                config.counterBatchKafkaListenerContainerFactory(props, 500, 16384, 200, 1000L, 3L);

        assertThat(factory.isBatchListener()).isTrue();
        assertThat(factory.getContainerProperties().getAckMode())
                .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        Map<String, Object> consumerProps = factory.getConsumerFactory().getConfigurationProperties();
        assertThat(consumerProps.get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG)).isEqualTo(500);
        assertThat(consumerProps.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG)).isEqualTo(16384);
        assertThat(consumerProps.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG)).isEqualTo(200);
        assertThat(consumerProps.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)).isEqualTo(false);
    }
}
