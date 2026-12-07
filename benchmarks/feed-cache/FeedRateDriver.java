import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import org.apache.hc.client5.http.async.methods.SimpleHttpRequest;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.ChainElement;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManager;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.util.Timeout;

/** Fixed-rate public Feed load with one asynchronous HTTP/1.1 pool. */
public final class FeedRateDriver {
    private static final String ORIGIN = "http://127.0.0.1:18089";
    private static final int MAX_OUTSTANDING = 512;
    private static final int PAGES = 200;
    private static final int PAGE_SIZE = 20;
    private static final long NEWEST_ID = 910000000000005000L;
    private static final String[][] EXPECTED = new String[PAGES + 1][];

    static {
        for (int page = 1; page <= PAGES; page++) {
            EXPECTED[page] = new String[PAGE_SIZE];
            for (int item = 0; item < PAGE_SIZE; item++) {
                long id = NEWEST_ID - (page - 1L) * PAGE_SIZE - item;
                EXPECTED[page][item] = "\"id\":\"" + id + "\"";
            }
        }
    }

    private static final String EMPTY_TIMING = ",,,,,,,,,";
    private static final boolean DIAGNOSTICS = Boolean.getBoolean("feed.driver.diagnostics");
    private static final String CONNECTION_READY = "feed.connectionReady";

    private record Sample(int page, long start, long end, int status, String source, String outcome,
                          String timing, String connectionReadyUs) {
        Sample(int page, long start, long end, int status, String source, String outcome) {
            this(page, start, end, status, source, outcome, EMPTY_TIMING, "");
        }
    }

    private static final class Trial {
        final long start = System.nanoTime();
        final int rate;
        final Sample[] samples;
        final CountDownLatch done;
        final AtomicInteger outstanding = new AtomicInteger();

        Trial(int rate, int seconds) {
            this.rate = rate;
            this.samples = new Sample[Math.multiplyExact(rate, seconds)];
            this.done = new CountDownLatch(samples.length);
        }

        long due(int slot) {
            return slot * 1_000_000_000L / rate;
        }

        void complete(int slot, Sample sample) {
            samples[slot] = sample;
            outstanding.decrementAndGet();
            done.countDown();
        }
    }

    public static void main(String[] args) throws Exception {
        Path output = Path.of(args[0]);
        int rate = Integer.parseInt(args[1]);
        int seconds = Integer.parseInt(args[2]);
        var connections = PoolingAsyncClientConnectionManagerBuilder.create()
                .setMaxConnTotal(MAX_OUTSTANDING)
                .setMaxConnPerRoute(MAX_OUTSTANDING)
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.ofSeconds(2)).setSocketTimeout(Timeout.ofSeconds(4)).build())
                .build();
        var builder = HttpAsyncClients.custom()
                .setConnectionManager(connections)
                .setIOReactorConfig(IOReactorConfig.custom().setIoThreadCount(4).setTcpNoDelay(true).build())
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(2)).setResponseTimeout(Timeout.ofSeconds(4)).build())
                .disableCookieManagement()
                .disableAutomaticRetries()
                .disableRedirectHandling();
        if (DIAGNOSTICS) {
            builder.addExecInterceptorAfter(ChainElement.CONNECT.name(), CONNECTION_READY,
                    (request, entity, scope, chain, callback) -> {
                        scope.clientContext.setAttribute(CONNECTION_READY, System.nanoTime());
                        chain.proceed(request, entity, scope, callback);
                    });
        }
        try (CloseableHttpAsyncClient client = builder.build()) {
            client.start();
            client.execute(SimpleRequestBuilder.get(ORIGIN + "/actuator/health").build(), null)
                    .get(6, TimeUnit.SECONDS);
            run(client, 200, 20, 491L);
            run(client, rate, 10, 521L);
            if (args.length > 3) {
                awaitMeasurementStart(Path.of(args[3]));
            }
            if (DIAGNOSTICS) {
                runWithPoolSampler(client, connections, output, rate, seconds);
            } else {
                measure(client, output, rate, seconds);
            }
        }
    }

    private static void measure(CloseableHttpAsyncClient client, Path output, int rate, int seconds) throws Exception {
        long wallStart = System.currentTimeMillis();
        Trial trial = run(client, rate, seconds, 61307L);
        write(output, trial);
        System.out.println("formal_start_ms=" + wallStart);
    }

    private static void runWithPoolSampler(CloseableHttpAsyncClient client,
            PoolingAsyncClientConnectionManager connections, Path output, int rate, int seconds) throws Exception {
        var sampler = Executors.newSingleThreadScheduledExecutor();
        try (var metrics = Files.newBufferedWriter(output.resolveSibling("feed-driver-pool.csv"))) {
            metrics.write("time_ms,leased,pending,available,max\n");
            var poll = sampler.scheduleAtFixedRate(() -> {
                var stats = connections.getTotalStats();
                try {
                    metrics.write(System.currentTimeMillis() + "," + stats.getLeased() + ","
                            + stats.getPending() + "," + stats.getAvailable() + "," + stats.getMax() + "\n");
                } catch (IOException error) {
                    throw new UncheckedIOException(error);
                }
            }, 0, 100, TimeUnit.MILLISECONDS);
            try {
                measure(client, output, rate, seconds);
                if (poll.isDone()) {
                    poll.get();
                }
            } finally {
                sampler.shutdown();
                if (!sampler.awaitTermination(5, TimeUnit.SECONDS)) {
                    throw new IOException("HTTP pool sampler did not stop");
                }
            }
        }
    }

    private static void awaitMeasurementStart(Path marker) throws Exception {
        Files.createFile(marker.resolveSibling("ready"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!Files.exists(marker)) {
            if (System.nanoTime() >= deadline) {
                throw new IOException("Timed out waiting for measurement start");
            }
            Thread.sleep(20);
        }
    }

    private static Trial run(CloseableHttpAsyncClient client, int rate, int seconds, long seed) throws Exception {
        var random = new Random(seed);
        var trial = new Trial(rate, seconds);
        for (int slot = 0; slot < trial.samples.length; slot++) {
            int page = random.nextInt(10) < 4 ? 1 : 2 + random.nextInt(PAGES - 1);
            long due = trial.start + trial.due(slot);
            for (long remaining = due - System.nanoTime(); remaining > 0; remaining = due - System.nanoTime()) {
                LockSupport.parkNanos(remaining);
            }
            if (trial.outstanding.get() >= MAX_OUTSTANDING) {
                trial.samples[slot] = new Sample(page, -1, -1, 0, "", "outstanding_limit");
                trial.done.countDown();
                continue;
            }
            enqueue(client, trial, slot, page);
        }
        if (!trial.done.await(12, TimeUnit.SECONDS)) {
            throw new IOException("HTTP responses did not drain within the timeout");
        }
        return trial;
    }

    private static void enqueue(CloseableHttpAsyncClient client, Trial trial, int slot, int page) {
        SimpleHttpRequest request = SimpleRequestBuilder.get(ORIGIN + "/api/v1/knowposts/feed")
                .addParameter("page", Integer.toString(page))
                .addParameter("size", Integer.toString(PAGE_SIZE)).build();
        var context = DIAGNOSTICS ? HttpClientContext.create() : null;
        long start = System.nanoTime() - trial.start;
        trial.outstanding.incrementAndGet();
        client.execute(request, context, new FutureCallback<SimpleHttpResponse>() {
            @Override
            public void completed(SimpleHttpResponse response) {
                long end = System.nanoTime() - trial.start;
                int status = response.getCode();
                var header = response.getFirstHeader("X-Feed-Bench-Source");
                String source = header == null ? "" : header.getValue();
                String outcome;
                if (status != 200) {
                    outcome = "http_error";
                } else if (source.equals("local") || source.equals("redis") || source.equals("db")) {
                    outcome = validBody(response.getBodyText(), page) ? "ok" : "invalid_body";
                } else {
                    outcome = "missing_source";
                }
                var timing = response.getFirstHeader("X-Feed-Bench-Timing");
                Object connectionReady = context == null ? null : context.getAttribute(CONNECTION_READY);
                String readyUs = connectionReady instanceof Long ready
                        ? Long.toString((ready - trial.start - start) / 1000) : "";
                trial.complete(slot, new Sample(page, start, end, status, source, outcome,
                        timing == null ? EMPTY_TIMING : timing.getValue(), readyUs));
            }

            @Override
            public void failed(Exception error) {
                trial.complete(slot, new Sample(page, start, System.nanoTime() - trial.start,
                        0, "", error.getClass().getSimpleName()));
            }

            @Override
            public void cancelled() {
                trial.complete(slot, new Sample(page, start, System.nanoTime() - trial.start,
                        0, "", "cancelled"));
            }
        });
    }

    private static boolean validBody(String body, int page) {
        if (body == null || !body.endsWith(",\"page\":" + page + ",\"size\":20,\"hasMore\":true}")) {
            return false;
        }
        int offset = 0;
        for (String id : EXPECTED[page]) {
            int start = body.indexOf("\"id\":", offset);
            if (start < 0 || !body.startsWith(id, start)) {
                return false;
            }
            offset = start + id.length();
        }
        return body.indexOf("\"id\":", offset) < 0;
    }

    private static void write(Path path, Trial trial) throws IOException {
        try (BufferedWriter output = Files.newBufferedWriter(path)) {
            output.write("page,scheduled_us,start_us,end_us,status,source,outcome,server_start_ms,api_us,"
                    + "ids_us,cards_us,counts_us,ttl_us,renew_us,sql_us,max_redis_us,max_redis_stage,connection_ready_us\n");
            for (int slot = 0; slot < trial.samples.length; slot++) {
                Sample s = trial.samples[slot];
                output.write(s.page() + "," + trial.due(slot) / 1000 + ","
                        + (s.start() < 0 ? -1 : s.start() / 1000) + ","
                        + (s.end() < 0 ? -1 : s.end() / 1000) + "," + s.status() + ","
                        + s.source() + "," + s.outcome() + "," + s.timing() + "," + s.connectionReadyUs() + "\n");
            }
        }
    }
}
