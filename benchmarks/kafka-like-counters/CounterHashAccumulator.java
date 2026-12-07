package com.tongji.counter.event;

import com.tongji.counter.schema.CounterKeys;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class CounterHashAccumulator {
    private final StringRedisTemplate redis;
    private final CounterBenchmarkMetrics metrics;

    public CounterHashAccumulator(StringRedisTemplate redis, CounterBenchmarkMetrics metrics) {
        this.redis = redis;
        this.metrics = metrics;
    }

    public void accumulate(CounterEvent event) {
        String key = CounterKeys.aggKey(event.getEntityType(), event.getEntityId());
        redis.opsForHash().increment(key, String.valueOf(event.getIdx()), event.getDelta());
        metrics.note(event.getEntityId()).hashWrites.increment();
    }
}
