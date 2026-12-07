package com.tongji.knowpost.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.tongji.cache.hotkey.HotKeyDetector;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/** Background renewal for the disposable Feed benchmark. */
@Component
@ConditionalOnProperty(name = "feed.bench.optimized", havingValue = "true")
final class FeedItemRenewal {
    private static final Logger LOGGER = LoggerFactory.getLogger(FeedItemRenewal.class);
    private static final int BASE_TTL_SECONDS = 60;
    private static final int BATCH_SIZE = 256;
    // Spring Data Redis 3.2 lacks a typed EXPIRE GT overload.
    private static final byte[] EXPIRE_ONLY_IF_LONGER =
            "return redis.call('EXPIRE', KEYS[1], ARGV[1], 'GT')".getBytes(StandardCharsets.UTF_8);

    private final HotKeyDetector hotKey;
    private final StringRedisTemplate redis;
    private final ArrayBlockingQueue<String> pending = new ArrayBlockingQueue<>(4096);
    private final Cache<String, Boolean> recentlyOffered = Caffeine.newBuilder()
            .maximumSize(10_000)
            .expireAfterWrite(Duration.ofSeconds(5))
            .build();
    private final LongAdder dropped = new LongAdder();
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(task -> {
        var thread = new Thread(task, "feed-item-renewal");
        thread.setDaemon(true);
        return thread;
    });

    FeedItemRenewal(HotKeyDetector hotKey, StringRedisTemplate redis) {
        this.hotKey = hotKey;
        this.redis = redis;
    }

    void offer(String itemId, String heatKey) {
        if (hotKey.level(heatKey) != HotKeyDetector.Level.NONE
                && recentlyOffered.asMap().putIfAbsent(itemId, Boolean.TRUE) == null
                && !pending.offer(itemId)) {
            dropped.increment();
        }
    }

    @PostConstruct
    void start() {
        worker.scheduleWithFixedDelay(this::renew, 250, 250, TimeUnit.MILLISECONDS);
    }

    private void renew() {
        if (pending.isEmpty()) {
            return;
        }
        var batch = new ArrayList<String>(BATCH_SIZE);
        pending.drainTo(batch, BATCH_SIZE);
        try {
            redis.executePipelined((RedisCallback<Object>) connection -> {
                for (String id : batch) {
                    int target = hotKey.ttlForPublic(BASE_TTL_SECONDS, "knowpost:" + id);
                    if (target > BASE_TTL_SECONDS) {
                        connection.scriptingCommands().eval(EXPIRE_ONLY_IF_LONGER, ReturnType.INTEGER, 1,
                                ("feed:item:" + id).getBytes(StandardCharsets.UTF_8),
                                Integer.toString(target).getBytes(StandardCharsets.UTF_8));
                    }
                }
                return null;
            });
        } catch (RuntimeException error) {
            LOGGER.warn("Feed item renewal batch failed for {} entries", batch.size(), error);
        }
    }

    @PreDestroy
    void stop() {
        worker.shutdownNow();
        if (dropped.sum() > 0) {
            LOGGER.warn("Skipped {} Feed renewal tasks because the queue was full", dropped.sum());
        }
    }
}
