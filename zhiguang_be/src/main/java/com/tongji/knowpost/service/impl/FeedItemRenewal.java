package com.tongji.knowpost.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.tongji.cache.hotkey.HotKeyDetector;
import com.tongji.knowpost.api.dto.FeedItemResponse;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

@Component
public class FeedItemRenewal {
    private static final Logger log = LoggerFactory.getLogger(FeedItemRenewal.class);
    private static final int BASE_TTL_SECONDS = 60;
    private static final int QUEUE_NOTES = 2048;
    private static final int BATCH_SIZE = 256;
    private static final DefaultRedisScript<Long> RENEW_BATCH = new DefaultRedisScript<>("""
            local renewed = 0
            for i, key in ipairs(KEYS) do
                local ttl = redis.call('TTL', key)
                local target = tonumber(ARGV[i])
                if ttl == -1 or (ttl >= 0 and ttl < target) then
                    renewed = renewed + redis.call('EXPIRE', key, target)
                end
            end
            return renewed
            """, Long.class);

    private final HotKeyDetector hotKey;
    private final StringRedisTemplate redis;
    private final Map<String, Observation> observations = new ConcurrentHashMap<>();
    private final ArrayBlockingQueue<String> readyNotes = new ArrayBlockingQueue<>(QUEUE_NOTES);
    private final AtomicInteger pendingObservations = new AtomicInteger();
    private final AtomicInteger pendingRenewals = new AtomicInteger();
    private final Cache<String, Object> cooldown = Caffeine.newBuilder()
            .maximumSize(20_000)
            .expireAfterWrite(Duration.ofSeconds(4))
            .build();
    private final ScheduledExecutorService collector = Executors.newSingleThreadScheduledExecutor(
            work -> daemon(work, "feed-heat-collector"));
    private final ThreadPoolExecutor renewalWorker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(QUEUE_NOTES / BATCH_SIZE), work -> daemon(work, "feed-ttl-renewal"),
            new ThreadPoolExecutor.AbortPolicy());
    private final AtomicBoolean redisFailureLogged = new AtomicBoolean();
    private volatile Counters counters = new Counters();

    public FeedItemRenewal(HotKeyDetector hotKey, StringRedisTemplate redis) {
        this.hotKey = hotKey;
        this.redis = redis;
    }

    @PostConstruct
    void start() {
        collector.scheduleWithFixedDelay(this::flushObservations, 25, 25, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        collector.shutdownNow();
        renewalWorker.shutdownNow();
    }

    // Keep every admitted hit, including those whose Redis check will be suppressed by cooldown.
    void observe(List<FeedItemResponse> items) {
        if (items == null || items.isEmpty()) return;
        long segment = hotKey.currentSegment();
        for (FeedItemResponse item : items) {
            observations.compute(item.id(), (id, observation) -> {
                if (observation != null) {
                    observation.record(segment);
                    return observation;
                }
                pendingObservations.incrementAndGet();
                if (readyNotes.offer(id)) return new Observation(segment);
                counters.dropped.increment();
                pendingObservations.decrementAndGet();
                return null;
            });
        }
    }

    void flushObservations() {
        if (readyNotes.isEmpty()) return;
        var ids = new ArrayList<String>(QUEUE_NOTES);
        readyNotes.drainTo(ids);
        try {
            var batch = new ArrayList<Renewal>(BATCH_SIZE);
            for (String id : ids) {
                Observation observation = observations.remove(id);
                if (observation == null) continue;
                observation.apply(hotKey, heatKey(id));
                if (cooldown.getIfPresent(id) != null) {
                    counters.throttled.increment();
                    continue;
                }
                Object token = new Object();
                cooldown.put(id, token);
                batch.add(new Renewal(id, token));
                if (batch.size() == BATCH_SIZE) {
                    submit(batch);
                    batch = new ArrayList<>(BATCH_SIZE);
                }
            }
            if (!batch.isEmpty()) submit(batch);
        } finally {
            pendingObservations.addAndGet(-ids.size());
        }
    }

    private void submit(List<Renewal> batch) {
        var window = counters;
        pendingRenewals.addAndGet(batch.size());
        try {
            renewalWorker.execute(() -> renew(batch, window));
            window.submitted.add(batch.size());
        } catch (RejectedExecutionException rejected) {
            window.dropped.add(batch.size());
            clearCooldown(batch);
            pendingRenewals.addAndGet(-batch.size());
        }
    }

    private void renew(List<Renewal> batch, Counters window) {
        try {
            var keys = new ArrayList<String>(batch.size());
            var targets = new String[batch.size()];
            for (int i = 0; i < batch.size(); i++) {
                String id = batch.get(i).id();
                keys.add("feed:item:" + id);
                targets[i] = Integer.toString(hotKey.ttlForPublic(BASE_TTL_SECONDS, heatKey(id)));
            }
            Long renewed = redis.execute(RENEW_BATCH, keys, (Object[]) targets);
            window.executed.add(batch.size());
            window.batches.increment();
            if (renewed != null) window.renewed.add(renewed);
            redisFailureLogged.set(false);
        } catch (RuntimeException error) {
            window.failed.add(batch.size());
            clearCooldown(batch);
            if (redisFailureLogged.compareAndSet(false, true)) {
                log.warn("Public Feed TTL batch failed", error);
            }
        } finally {
            pendingRenewals.addAndGet(-batch.size());
        }
    }

    private void clearCooldown(List<Renewal> batch) {
        for (Renewal entry : batch) cooldown.asMap().remove(entry.id(), entry.token());
    }

    public int pending() {
        return pendingObservations.get() + pendingRenewals.get();
    }

    public void resetMetrics() {
        counters = new Counters();
    }

    public Metrics metrics() {
        Counters window = counters;
        return new Metrics(window.submitted.sum(), window.executed.sum(), window.throttled.sum(),
                window.dropped.sum(), window.failed.sum(), window.batches.sum(), window.renewed.sum(), pending());
    }

    private static String heatKey(String id) {
        return "knowpost:" + id;
    }

    private static Thread daemon(Runnable work, String name) {
        Thread thread = new Thread(work, name);
        thread.setDaemon(true);
        return thread;
    }

    private record Renewal(String id, Object token) {}

    private static final class Observation {
        private final long firstSegment;
        private int firstHits = 1;
        private Map<Long, Integer> otherSegments;

        private Observation(long firstSegment) {
            this.firstSegment = firstSegment;
        }

        private void record(long segment) {
            if (firstSegment == segment) {
                firstHits++;
            } else {
                if (otherSegments == null) otherSegments = new HashMap<>();
                otherSegments.merge(segment, 1, Integer::sum);
            }
        }

        private void apply(HotKeyDetector detector, String key) {
            detector.record(key, firstSegment, firstHits);
            if (otherSegments != null) {
                otherSegments.forEach((segment, hits) -> detector.record(key, segment, hits));
            }
        }
    }

    private static final class Counters {
        private final LongAdder submitted = new LongAdder();
        private final LongAdder executed = new LongAdder();
        private final LongAdder throttled = new LongAdder();
        private final LongAdder dropped = new LongAdder();
        private final LongAdder failed = new LongAdder();
        private final LongAdder batches = new LongAdder();
        private final LongAdder renewed = new LongAdder();
    }

    public record Metrics(long submitted, long executed, long throttled, long dropped,
                          long failed, long batches, long renewed, int pending) {}
}
