package com.tongji.counter.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tongji.counter.schema.CounterKeys;
import com.tongji.counter.schema.CounterSchema;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 计数事件批量聚合与刷写消费者。
 *
 * <p>职责：</p>
 * - 通过 Kafka Batch Listener 批量拉取点赞/收藏等增量事件；
 * - 在批内局部 Map 中按实体与指标槽位合并增量，自动抵消同批次内的正负波动；
 * - 通过 Redis Pipeline 批量执行原子 Lua 将合并后的净增量折叠到定长 SDS 计数快照；
 * - 全部写入成功后统一手动提交本批次位点，避免逐条写入 Redis Hash 聚合桶与并发删桶丢数问题。
 */
@Slf4j
@Service
public class CounterAggregationConsumer {

    static final String INCR_FIELDS_LUA = """
            local cntKey = KEYS[1]
            local schemaLen = tonumber(ARGV[1])
            local fieldSize = tonumber(ARGV[2]) -- 固定为 4
            local maxVal = 4294967295

            local function read32be(s, off)
              local b = {string.byte(s, off+1, off+4)}
              local n = 0
              for i=1,4 do n = n * 256 + b[i] end
              return n
            end

            local function write32be(n)
              local t = {}
              for i=4,1,-1 do t[i] = n % 256; n = math.floor(n/256) end
              return string.char(unpack(t))
            end

            local cnt = redis.call('GET', cntKey)
            if not cnt then cnt = string.rep(string.char(0), schemaLen * fieldSize) end

            for i = 3, #ARGV, 2 do
              local idx = tonumber(ARGV[i])
              local delta = tonumber(ARGV[i + 1])
              local off = idx * fieldSize
              local v = read32be(cnt, off) + delta
              if v < 0 then v = 0 end
              if v > maxVal then v = maxVal end
              local seg = write32be(v)
              cnt = string.sub(cnt, 1, off) .. seg .. string.sub(cnt, off + fieldSize + 1)
            end

            redis.call('SET', cntKey, cnt)
            return 1
            """;

    private static final byte[] INCR_FIELDS_LUA_BYTES = INCR_FIELDS_LUA.getBytes(StandardCharsets.UTF_8);
    private static final byte[] SCHEMA_LEN_BYTES = String.valueOf(CounterSchema.SCHEMA_LEN).getBytes(StandardCharsets.UTF_8);
    private static final byte[] FIELD_SIZE_BYTES = String.valueOf(CounterSchema.FIELD_SIZE).getBytes(StandardCharsets.UTF_8);

    private final ObjectMapper objectMapper;
    private final StringRedisTemplate redis;

    public CounterAggregationConsumer(ObjectMapper objectMapper, StringRedisTemplate redis) {
        this.objectMapper = objectMapper;
        this.redis = redis;
    }

    /**
     * 批量消费计数事件，批内本地合并后通过 Redis Pipeline 刷写到 SDS，再统一确认位点。
     *
     * @param messages 同一批次拉取的事件 JSON 列表
     * @param ack      手动位点确认对象
     */
    @KafkaListener(
            topics = CounterTopics.EVENTS,
            groupId = "counter-agg",
            containerFactory = "counterBatchKafkaListenerContainerFactory"
    )
    public void onBatch(List<String> messages, Acknowledgment ack) {
        if (messages == null || messages.isEmpty()) {
            ack.acknowledge();
            return;
        }

        // 1. 批内本地合并：cntKey -> (idx -> netDelta)，方法局部变量无锁且无多线程竞态
        Map<String, Map<Integer, Long>> mergedByEntity = new LinkedHashMap<>();
        for (String message : messages) {
            if (message == null || message.isBlank()) {
                continue;
            }
            CounterEvent evt;
            try {
                evt = objectMapper.readValue(message, CounterEvent.class);
            } catch (Exception ex) {
                log.warn("跳过无法解析的计数事件消息: {}", message, ex);
                continue;
            }
            if (!isValidEvent(evt)) {
                log.warn("跳过非法计数事件: {}", evt);
                continue;
            }
            String cntKey = CounterKeys.sdsKey(evt.getEntityType(), evt.getEntityId());
            mergedByEntity
                    .computeIfAbsent(cntKey, k -> new LinkedHashMap<>())
                    .merge(evt.getIdx(), (long) evt.getDelta(), Long::sum);
        }

        // 2. 过滤掉同批次内正负抵消后净增量为 0 的指标，避免无效 Redis 写入
        Map<String, Map<Integer, Long>> nonZeroByEntity = new LinkedHashMap<>();
        for (Map.Entry<String, Map<Integer, Long>> entityEntry : mergedByEntity.entrySet()) {
            Map<Integer, Long> nonZeroFields = new LinkedHashMap<>();
            for (Map.Entry<Integer, Long> fieldEntry : entityEntry.getValue().entrySet()) {
                if (fieldEntry.getValue() != 0L) {
                    nonZeroFields.put(fieldEntry.getKey(), fieldEntry.getValue());
                }
            }
            if (!nonZeroFields.isEmpty()) {
                nonZeroByEntity.put(entityEntry.getKey(), nonZeroFields);
            }
        }

        if (nonZeroByEntity.isEmpty()) {
            ack.acknowledge();
            return;
        }

        // 3. 通过 Redis Pipeline 在单次网络往返中批量执行原子 Lua 刷写所有实体 SDS
        redis.executePipelined((RedisCallback<Object>) connection -> {
            for (Map.Entry<String, Map<Integer, Long>> entityEntry : nonZeroByEntity.entrySet()) {
                byte[] cntKeyBytes = entityEntry.getKey().getBytes(StandardCharsets.UTF_8);
                Map<Integer, Long> fields = entityEntry.getValue();
                byte[][] keysAndArgs = new byte[3 + fields.size() * 2][];
                keysAndArgs[0] = cntKeyBytes;
                keysAndArgs[1] = SCHEMA_LEN_BYTES;
                keysAndArgs[2] = FIELD_SIZE_BYTES;
                int pos = 3;
                for (Map.Entry<Integer, Long> fieldEntry : fields.entrySet()) {
                    keysAndArgs[pos++] = String.valueOf(fieldEntry.getKey()).getBytes(StandardCharsets.UTF_8);
                    keysAndArgs[pos++] = String.valueOf(fieldEntry.getValue()).getBytes(StandardCharsets.UTF_8);
                }
                connection.scriptingCommands().eval(
                        INCR_FIELDS_LUA_BYTES,
                        ReturnType.INTEGER,
                        1,
                        keysAndArgs
                );
            }
            return null;
        });

        // 4. 全部写入成功后再统一提交本批次位点；若刷写异常则抛出，由 Kafka ErrorHandler 回退位点重试
        ack.acknowledge();
    }

    private boolean isValidEvent(CounterEvent evt) {
        return evt != null
                && evt.getEntityType() != null && !evt.getEntityType().isBlank()
                && evt.getEntityId() != null && !evt.getEntityId().isBlank()
                && evt.getIdx() >= 0 && evt.getIdx() < CounterSchema.SCHEMA_LEN
                && evt.getDelta() != 0;
    }
}
