package com.tongji.counter.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tongji.counter.schema.CounterKeys;
import com.tongji.counter.schema.CounterSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisScriptingCommands;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.Acknowledgment;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CounterAggregationConsumerTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private Acknowledgment ack;

    private CounterAggregationConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new CounterAggregationConsumer(objectMapper, redis);
    }

    @Test
    void mergesSameEntityAndMetricInLocalMemoryAndFlushesViaSinglePipeline() throws Exception {
        List<List<String>> capturedCalls = new ArrayList<>();
        RedisConnection connection = mock(RedisConnection.class);
        RedisScriptingCommands scripting = mock(RedisScriptingCommands.class);
        when(connection.scriptingCommands()).thenReturn(scripting);
        when(scripting.eval(any(byte[].class), eq(ReturnType.INTEGER), eq(1), any(byte[][].class)))
                .thenAnswer(invocation -> {
                    byte[][] keysAndArgs = (byte[][]) invocation.getRawArguments()[3];
                    List<String> decoded = Arrays.stream(keysAndArgs)
                            .map(b -> new String(b, StandardCharsets.UTF_8))
                            .toList();
                    capturedCalls.add(decoded);
                    return 1L;
                });
        when(redis.executePipelined(any(RedisCallback.class))).thenAnswer(invocation -> {
            RedisCallback<?> callback = invocation.getArgument(0);
            callback.doInRedis(connection);
            return List.of();
        });

        List<String> batch = List.of(
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 1L, 1)),
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 2L, 1)),
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 3L, 1)),
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 2L, -1)),
                json(CounterEvent.of("knowpost", "101", "fav", CounterSchema.IDX_FAV, 1L, 1)),
                json(CounterEvent.of("knowpost", "202", "like", CounterSchema.IDX_LIKE, 9L, 1))
        );

        consumer.onBatch(batch, ack);

        verify(redis, times(1)).executePipelined(any(RedisCallback.class));
        assertThat(capturedCalls).containsExactly(
                List.of(
                        CounterKeys.sdsKey("knowpost", "101"),
                        String.valueOf(CounterSchema.SCHEMA_LEN),
                        String.valueOf(CounterSchema.FIELD_SIZE),
                        String.valueOf(CounterSchema.IDX_LIKE), "2",
                        String.valueOf(CounterSchema.IDX_FAV), "1"
                ),
                List.of(
                        CounterKeys.sdsKey("knowpost", "202"),
                        String.valueOf(CounterSchema.SCHEMA_LEN),
                        String.valueOf(CounterSchema.FIELD_SIZE),
                        String.valueOf(CounterSchema.IDX_LIKE), "1"
                )
        );
        verify(ack, times(1)).acknowledge();
    }

    @Test
    void skipsRedisPipelineWhenDeltasCancelOutToZero() throws Exception {
        List<String> batch = List.of(
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 1L, 1)),
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 1L, -1))
        );

        consumer.onBatch(batch, ack);

        verify(redis, never()).executePipelined(any(RedisCallback.class));
        verify(ack, times(1)).acknowledge();
    }

    @Test
    void skipsMalformedAndInvalidEventsWithoutBlockingValidOnes() throws Exception {
        List<List<String>> capturedCalls = new ArrayList<>();
        RedisConnection connection = mock(RedisConnection.class);
        RedisScriptingCommands scripting = mock(RedisScriptingCommands.class);
        when(connection.scriptingCommands()).thenReturn(scripting);
        when(scripting.eval(any(byte[].class), eq(ReturnType.INTEGER), eq(1), any(byte[][].class)))
                .thenAnswer(invocation -> {
                    byte[][] keysAndArgs = (byte[][]) invocation.getRawArguments()[3];
                    List<String> decoded = Arrays.stream(keysAndArgs)
                            .map(b -> new String(b, StandardCharsets.UTF_8))
                            .toList();
                    capturedCalls.add(decoded);
                    return 1L;
                });
        when(redis.executePipelined(any(RedisCallback.class))).thenAnswer(invocation -> {
            RedisCallback<?> callback = invocation.getArgument(0);
            callback.doInRedis(connection);
            return List.of();
        });

        List<String> batch = List.of(
                "{bad-json",
                json(CounterEvent.of("knowpost", "101", "like", 99, 1L, 1)),
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 1L, 1))
        );

        consumer.onBatch(batch, ack);

        assertThat(capturedCalls).containsExactly(List.of(
                CounterKeys.sdsKey("knowpost", "101"),
                String.valueOf(CounterSchema.SCHEMA_LEN),
                String.valueOf(CounterSchema.FIELD_SIZE),
                String.valueOf(CounterSchema.IDX_LIKE), "1"
        ));
        verify(ack, times(1)).acknowledge();
    }

    @Test
    void doesNotAcknowledgeWhenRedisPipelineFails() throws Exception {
        when(redis.executePipelined(any(RedisCallback.class)))
                .thenThrow(new RuntimeException("redis unavailable"));

        List<String> batch = List.of(
                json(CounterEvent.of("knowpost", "101", "like", CounterSchema.IDX_LIKE, 1L, 1))
        );

        assertThatThrownBy(() -> consumer.onBatch(batch, ack))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("redis unavailable");
        verify(ack, never()).acknowledge();
    }

    private String json(CounterEvent event) throws Exception {
        return objectMapper.writeValueAsString(event);
    }
}
