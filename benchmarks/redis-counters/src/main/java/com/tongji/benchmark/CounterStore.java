package com.tongji.benchmark;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import redis.clients.jedis.Jedis;

enum CounterStore {
    PACKED, HASH, NATIVE_STRING;

    static final String[] FIELDS = {"followings", "followers", "posts", "likedPosts", "favedPosts"};
    private static final List<String> FOLLOWER_ARGS = List.of("5", "4", "2", "1");

    String loadIncrement(Jedis redis) throws IOException {
        if (this != PACKED) return null;
        try (InputStream in = Objects.requireNonNull(getClass().getResourceAsStream("/packed-update.lua"))) {
            return redis.scriptLoad(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    long[] read(Jedis redis, String key) {
        return switch (this) {
            case PACKED -> decode(redis.get(bytes(key)));
            case HASH -> decode(redis.hmget(key, FIELDS));
            case NATIVE_STRING -> decode(redis.mget(metricKeys(key)));
        };
    }

    void increment(Jedis redis, String key, String scriptSha) {
        switch (this) {
            case PACKED -> redis.evalsha(scriptSha, List.of(key), FOLLOWER_ARGS);
            case HASH -> redis.hincrBy(key, FIELDS[1], 1);
            case NATIVE_STRING -> redis.incrBy(metricKey(key, 1), 1);
        }
    }

    static String metricKey(String key, int field) {
        return key + ":" + FIELDS[field];
    }

    static String[] metricKeys(String key) {
        String[] keys = new String[FIELDS.length];
        for (int i = 0; i < keys.length; i++) keys[i] = metricKey(key, i);
        return keys;
    }

    static String key(int userId) {
        return "ucnt:" + userId;
    }

    static byte[] bytes(String key) {
        return key.getBytes(StandardCharsets.US_ASCII);
    }

    static byte[] encode(long[] counts) {
        ByteBuffer buf = ByteBuffer.allocate(FIELDS.length * Integer.BYTES);
        for (long count : counts) buf.putInt((int) count);
        return buf.array();
    }

    static long[] decode(byte[] packed) {
        if (packed == null || packed.length != FIELDS.length * Integer.BYTES) {
            throw new IllegalStateException("Missing or malformed binary counter");
        }
        ByteBuffer buf = ByteBuffer.wrap(packed);
        long[] counts = new long[FIELDS.length];
        for (int i = 0; i < counts.length; i++) counts[i] = Integer.toUnsignedLong(buf.getInt());
        return counts;
    }

    static long[] decode(List<String> hash) {
        long[] counts = new long[FIELDS.length];
        for (int i = 0; i < counts.length; i++) counts[i] = Long.parseLong(hash.get(i));
        return counts;
    }
}
