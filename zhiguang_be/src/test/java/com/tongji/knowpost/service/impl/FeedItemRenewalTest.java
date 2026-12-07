package com.tongji.knowpost.service.impl;

import com.tongji.cache.config.CacheProperties;
import com.tongji.cache.hotkey.HotKeyDetector;
import com.tongji.knowpost.api.dto.FeedItemResponse;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

class FeedItemRenewalTest {
    @Test
    void fullObservationQueueDiscardsNewIdsButKeepsCoalescingExistingIds() {
        HotKeyDetector detector = new HotKeyDetector(new CacheProperties());
        FeedItemRenewal renewal = new FeedItemRenewal(detector, mock(StringRedisTemplate.class));
        try {
            renewal.observe(IntStream.range(0, 2049).mapToObj(n -> item(Integer.toString(n))).toList());
            renewal.observe(List.of(item("0")));
            assertEquals(2048, renewal.metrics().pending());
            assertEquals(1, renewal.metrics().dropped());
            assertEquals(0, detector.heat("knowpost:0"));
            renewal.flushObservations();
            assertEquals(2, detector.heat("knowpost:0"));
            assertEquals(0, detector.heat("knowpost:2048"));
        } finally {
            renewal.stop();
        }
    }

    @Test
    void batchedRenewalUsesExistingHeatLevelsAndCooldownKeepsCountingHits() {
        CacheProperties props = new CacheProperties();
        props.getHotkey().setLevelLow(2);
        props.getHotkey().setLevelMedium(4);
        props.getHotkey().setLevelHigh(6);
        props.getHotkey().setExtendLowSeconds(20);
        HotKeyDetector detector = new HotKeyDetector(props);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        FeedItemRenewal renewal = new FeedItemRenewal(detector, redis);
        var page = List.of(item("a"), item("b"));
        try {
            renewal.observe(page);
            renewal.observe(page);
            assertEquals(0, detector.heat("knowpost:a"));
            renewal.flushObservations();
            verify(redis, timeout(1000)).execute(ArgumentMatchers.<RedisScript<Long>>any(),
                    eq(List.of("feed:item:a", "feed:item:b")), eq("80"), eq("80"));
            renewal.observe(page);
            renewal.flushObservations();
            assertEquals(3, detector.heat("knowpost:a"));
            assertEquals(2, renewal.metrics().submitted());
            assertEquals(2, renewal.metrics().throttled());
        } finally {
            renewal.stop();
        }
    }

    private FeedItemResponse item(String id) {
        return new FeedItemResponse(id, null, null, null, null, null, null,
                null, 0L, 0L, false, false, null);
    }
}
