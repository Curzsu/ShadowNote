package com.tongji.counter.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * 计数事件生产者。
 *
 * <p>职责：将业务产生的计数增量事件按实体维度分区异步发送到 Kafka 主题，
 * 保证同一实体的事件落入同一分区以提升消费端批内本地合并率。</p>
 */
@Slf4j
@Service
public class CounterEventProducer {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;

    public CounterEventProducer(KafkaTemplate<String, String> kafka, ObjectMapper objectMapper) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
    }

    /**
     * 发布计数事件到 Kafka。
     * @param event 计数事件（实体类型、ID、指标、delta 等）
     */
    public void publish(CounterEvent event) {
        try {
            String partitionKey = event.getEntityType() + ":" + event.getEntityId();
            String payload = objectMapper.writeValueAsString(event);
            kafka.send(CounterTopics.EVENTS, partitionKey, payload); // 按实体分区异步写入（幂等生产已在配置启用）
        } catch (JsonProcessingException e) {
            log.warn("序列化计数事件失败，跳过发送: {}", event, e);
        }
    }
}