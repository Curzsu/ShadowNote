package com.tongji.benchmark;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;

public final class CounterFixture {
    private static final int BATCH_SIZE = 500;

    public static void main(String[] args) {
        String action = args[0];
        CounterStore store = CounterStore.valueOf(args[1].toUpperCase(Locale.ROOT));
        int port = Integer.parseInt(args[2]);
        int users = Integer.parseInt(args[3]);
        try (Jedis redis = new Jedis("127.0.0.1", port, 5000)) {
            switch (action) {
                case "seed" -> seed(redis, store, users);
                case "sum" -> System.out.println(Arrays.toString(sum(redis, store, users)));
                default -> throw new IllegalArgumentException("Unknown fixture action " + action);
            }
        }
    }

    private static long[] initial(long id) {
        return new long[]{17 * id % 1024, 31 * id % 100000, 13 * id % 256,
                97 * id % 1000000, 47 * id % 100000};
    }

    private static void seed(Jedis redis, CounterStore store, int users) {
        if (redis.dbSize() != 0) throw new IllegalStateException("Redis must be empty before seeding");
        try (Pipeline pipeline = redis.pipelined()) {
            List<Response<?>> pending = new ArrayList<>(BATCH_SIZE);
            for (int i = 1; i <= users; i++) {
                String key = CounterStore.key(i);
                long[] counts = initial(i);
                if (store == CounterStore.PACKED) {
                    pending.add(pipeline.set(CounterStore.bytes(key), CounterStore.encode(counts)));
                } else if (store == CounterStore.NATIVE_STRING) {
                    String[] entries = new String[counts.length * 2];
                    for (int f = 0; f < counts.length; f++) {
                        entries[2 * f] = CounterStore.metricKey(key, f);
                        entries[2 * f + 1] = Long.toString(counts[f]);
                    }
                    pending.add(pipeline.mset(entries));
                } else {
                    Map<String, String> fields = new LinkedHashMap<>();
                    for (int f = 0; f < counts.length; f++) {
                        fields.put(CounterStore.FIELDS[f], Long.toString(counts[f]));
                    }
                    pending.add(pipeline.hset(key, fields));
                }
                if (pending.size() == BATCH_SIZE || i == users) {
                    pipeline.sync();
                    pending.forEach(Response::get);
                    pending.clear();
                }
            }
        }
        checkKeyCount(redis, store, users);
    }

    private static long[] sum(Jedis redis, CounterStore store, int users) {
        checkKeyCount(redis, store, users);
        long[] totals = new long[CounterStore.FIELDS.length];
        try (Pipeline pipeline = redis.pipelined()) {
            for (int start = 1; start <= users; start += BATCH_SIZE) {
                int end = Math.min(users + 1, start + BATCH_SIZE);
                if (store == CounterStore.PACKED) {
                    List<Response<byte[]>> responses = new ArrayList<>(end - start);
                    for (int i = start; i < end; i++) {
                        responses.add(pipeline.get(CounterStore.bytes(CounterStore.key(i))));
                    }
                    pipeline.sync();
                    for (var response : responses) add(totals, CounterStore.decode(response.get()));
                } else {
                    List<Response<List<String>>> responses = new ArrayList<>(end - start);
                    for (int i = start; i < end; i++) {
                        String key = CounterStore.key(i);
                        responses.add(store == CounterStore.NATIVE_STRING
                                ? pipeline.mget(CounterStore.metricKeys(key))
                                : pipeline.hmget(key, CounterStore.FIELDS));
                    }
                    pipeline.sync();
                    for (var response : responses) add(totals, CounterStore.decode(response.get()));
                }
            }
        }
        return totals;
    }

    private static void checkKeyCount(Jedis redis, CounterStore store, int users) {
        long expected = store == CounterStore.NATIVE_STRING ? (long) users * CounterStore.FIELDS.length : users;
        if (redis.dbSize() != expected) throw new IllegalStateException("Unexpected Redis key count");
    }

    private static void add(long[] totals, long[] counts) {
        for (int i = 0; i < totals.length; i++) totals[i] += counts[i];
    }
}
