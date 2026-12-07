package com.tongji.benchmark;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public final class CounterBenchServer {
    private static final Pattern ROUTE = Pattern.compile("/counters/([1-9][0-9]*)(/followers/increment)?");

    public static void main(String[] args) throws Exception {
        CounterStore store = CounterStore.valueOf(args[0].toUpperCase(Locale.ROOT));
        int redisPort = Integer.parseInt(args[1]);
        int httpPort = Integer.parseInt(args[2]);
        int users = Integer.parseInt(args[3]);
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(64);
        config.setMaxIdle(64);
        config.setMinIdle(64);
        config.setTestWhileIdle(false);
        config.setTimeBetweenEvictionRuns(java.time.Duration.ofMillis(-1));
        JedisPool pool = new JedisPool(config, "127.0.0.1", redisPort, 5000);
        pool.preparePool();
        String scriptSha;
        try (Jedis redis = pool.getResource()) {
            scriptSha = store.loadIncrement(redis);
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", httpPort), 128);
        server.setExecutor(Executors.newFixedThreadPool(64));
        server.createContext("/ready", exchange -> {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.createContext("/counters", exchange -> handle(exchange, store, pool, scriptSha, users));
        server.start();
        System.out.println("READY " + httpPort);
    }

    private static void handle(HttpExchange exchange, CounterStore store, JedisPool pool,
                               String scriptSha, int users) throws IOException {
        try (exchange) {
            Matcher route = ROUTE.matcher(exchange.getRequestURI().getPath());
            if (!route.matches() || Integer.parseInt(route.group(1)) > users) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            boolean update = route.group(2) != null;
            if (!exchange.getRequestMethod().equals(update ? "POST" : "GET")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            String key = "ucnt:" + route.group(1);
            byte[] body;
            try (Jedis redis = pool.getResource()) {
                if (update) {
                    store.increment(redis, key, scriptSha);
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                body = Arrays.toString(store.read(redis, key)).getBytes(StandardCharsets.UTF_8);
            } catch (RuntimeException failure) {
                failure.printStackTrace(System.err);
                exchange.sendResponseHeaders(500, -1);
                return;
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
        }
    }
}
