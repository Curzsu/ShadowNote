package com.tongji.counter.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * 计数模块配置：启用调度与 Kafka，提供字符串发送模板及计数专用的批量消费容器工厂。
 */
@Configuration
@EnableScheduling // 启用定时调度（如热键窗口轮转等定时任务）
@EnableKafka // 启用 Kafka（计数事件生产与消费）
public class CounterConfig {

    @Bean
    public ProducerFactory<String, String> stringProducerFactory(KafkaProperties properties) {
        var props = properties.buildProducerProperties(null);
        return new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new StringSerializer()); // 统一字符串序列化
    }

    @Bean
    public KafkaTemplate<String, String> stringKafkaTemplate(ProducerFactory<String, String> pf) {
        return new KafkaTemplate<>(pf);
    }

    /**
     * 计数聚合专用的批量消费容器工厂。
     * 不改动全局单条监听模式，避免影响 Outbox 与灾备回放等单条消费者。
     */
    @Bean("counterBatchKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> counterBatchKafkaListenerContainerFactory(
            KafkaProperties properties,
            @Value("${counter.agg.max-poll-records:500}") int maxPollRecords,
            @Value("${counter.agg.fetch-min-bytes:16384}") int fetchMinBytes,
            @Value("${counter.agg.fetch-max-wait-ms:200}") int fetchMaxWaitMs,
            @Value("${counter.agg.retry-backoff-ms:1000}") long retryBackoffMs,
            @Value("${counter.agg.retry-max-attempts:3}") long retryMaxAttempts) {
        Map<String, Object> props = new HashMap<>(properties.buildConsumerProperties(null));
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, fetchMinBytes);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, fetchMaxWaitMs);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ConsumerFactory<String, String> consumerFactory = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer());
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(retryBackoffMs, retryMaxAttempts)));
        return factory;
    }
}