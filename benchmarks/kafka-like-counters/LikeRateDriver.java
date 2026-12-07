import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Pattern;

import org.apache.hc.client5.http.async.methods.SimpleHttpRequest;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.util.Timeout;

/** Fixed-arrival generator for a single authenticated endpoint over pooled HTTP/1.1. */
public final class LikeRateDriver {
    private static final String ORIGIN = "http://127.0.0.1:18089";
    private static final String LIKE = ORIGIN + "/api/v1/action/like";
    private static final int CONNECTIONS = 1024;
    private static final int MAX_OUTSTANDING = 4096;
    private static final Pattern CHANGED = Pattern.compile("\"changed\"\\s*:\\s*true");
    private static final Pattern LIKED = Pattern.compile("\"liked\"\\s*:\\s*true");

    private record User(long uid, String jwt) {}
    private record Sample(long startNanos, long endNanos, int status, boolean effective, String outcome) {}

    private static final class Trial {
        final long wallStart;
        final long timeStart;
        final int rate;
        final Sample[] samples;
        final AtomicInteger outstanding = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final CountDownLatch done;

        Trial(int rate, int count) {
            this.wallStart = System.currentTimeMillis();
            this.timeStart = System.nanoTime();
            this.rate = rate;
            this.samples = new Sample[count];
            this.done = new CountDownLatch(count);
        }

        long due(int slotIndex) {
            return slotIndex * 1_000_000_000L / rate;
        }

        void complete(int index, long start, int status, boolean effective, String outcome) {
            samples[index] = new Sample(start, System.nanoTime() - timeStart, status, effective, outcome);
            outstanding.decrementAndGet();
            done.countDown();
        }
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        Path accounts = Path.of(args[0]);
        Path output = Path.of(args[1]);
        long note = Long.parseLong(args[2]);
        long warmNote = Long.parseLong(args[3]);
        int rate = Integer.parseInt(args[4]);
        int seconds = Integer.parseInt(args[5]);
        int count = Math.multiplyExact(rate, seconds);
        List<User> users;
        try (var lines = Files.lines(accounts)) {
            users = lines.limit(Math.max(count, 3500)).map(LikeRateDriver::user).toList();
        }
        if (users.size() < Math.max(count, 3500)) {
            throw new IllegalArgumentException("insufficient fixture users");
        }
        try (CloseableHttpAsyncClient client = HttpAsyncClients.custom()
                .setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                        .setMaxConnTotal(CONNECTIONS)
                        .setMaxConnPerRoute(CONNECTIONS)
                        .setDefaultConnectionConfig(ConnectionConfig.custom()
                                .setConnectTimeout(Timeout.ofSeconds(2)).setSocketTimeout(Timeout.ofSeconds(5)).build())
                        .build())
                .setIOReactorConfig(IOReactorConfig.custom().setIoThreadCount(4).setTcpNoDelay(true).build())
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(2)).setResponseTimeout(Timeout.ofSeconds(5)).build())
                .disableCookieManagement()
                .disableAutomaticRetries()
                .disableRedirectHandling()
                .build()) {
            client.start();
            client.execute(SimpleRequestBuilder.get(ORIGIN + "/actuator/health").build(), null)
                    .get(6, TimeUnit.SECONDS);
            Trial warm = run(client, users, warmNote, 500, 7);
            long warmEffective = 0;
            for (Sample sample : warm.samples) {
                if (sample.effective()) {
                    warmEffective++;
                }
            }
            System.out.printf("warmup effective=%d/%d peakOutstanding=%d%n",
                    warmEffective, warm.samples.length, warm.peak.get());
            if (warmEffective < warm.samples.length * 0.99) {
                throw new IllegalStateException("Warmup lost over 1% of requests");
            }
            Thread.sleep(2600);
            Trial result = run(client, users, note, rate, seconds);
            write(output, users, result);
            System.out.printf("start_ms=%d peakOutstanding=%d connections=%d%n",
                    result.wallStart, result.peak.get(), CONNECTIONS);
        }
    }

    private static User user(String csvRow) {
        String[] parts = csvRow.split(",", 2);
        return new User(Long.parseLong(parts[0]), parts[1]);
    }

    private static Trial run(CloseableHttpAsyncClient client, List<User> users, long note,
                             int rate, int seconds) throws Exception {
        String payload = "{\"entityType\":\"knowpost\",\"entityId\":\"" + note + "\"}";
        Trial trial = new Trial(rate, Math.multiplyExact(rate, seconds));
        for (int index = 0; index < trial.samples.length; index++) {
            long remaining = trial.due(index) - (System.nanoTime() - trial.timeStart);
            while (remaining > 0) {
                LockSupport.parkNanos(remaining);
                remaining = trial.due(index) - (System.nanoTime() - trial.timeStart);
            }
            if (trial.outstanding.get() >= MAX_OUTSTANDING) {
                trial.samples[index] = new Sample(-1, -1, 0, false, "client_backpressure");
                trial.done.countDown();
                continue;
            }
            enqueue(client, trial, index, users.get(index), payload);
        }
        if (!trial.done.await(12, TimeUnit.SECONDS)) {
            throw new IOException("Timed out waiting for remaining HTTP requests");
        }
        return trial;
    }

    private static void enqueue(CloseableHttpAsyncClient client, Trial trial, int index, User user, String payload) {
        SimpleHttpRequest request = SimpleRequestBuilder.post(LIKE)
                .setHeader("Authorization", "Bearer " + user.jwt())
                .setBody(payload, ContentType.APPLICATION_JSON)
                .build();
        long start = System.nanoTime() - trial.timeStart;
        trial.peak.accumulateAndGet(trial.outstanding.incrementAndGet(), Math::max);
        try {
            client.execute(request, new FutureCallback<SimpleHttpResponse>() {
                @Override
                public void completed(SimpleHttpResponse response) {
                    int status = response.getCode();
                    if (status != 200) {
                        trial.complete(index, start, status, false, "http_error");
                        return;
                    }
                    String body = response.getBodyText();
                    boolean effective = body != null && CHANGED.matcher(body).find() && LIKED.matcher(body).find();
                    trial.complete(index, start, status, effective, effective ? "ok" : "ineffective");
                }

                @Override
                public void failed(Exception error) {
                    trial.complete(index, start, 0, false, error.getClass().getSimpleName());
                }

                @Override
                public void cancelled() {
                    trial.complete(index, start, 0, false, "cancelled");
                }
            });
        } catch (RuntimeException ex) {
            trial.complete(index, start, 0, false, ex.getClass().getSimpleName());
        }
    }

    private static void write(Path path, List<User> users, Trial trial) throws IOException {
        try (BufferedWriter out = Files.newBufferedWriter(path)) {
            out.write("uid,schedule_start_ms,scheduled_us,start_us,end_us,http_status,effective,outcome\n");
            for (int index = 0; index < trial.samples.length; index++) {
                Sample s = trial.samples[index];
                long startUs = s.startNanos() < 0 ? -1 : s.startNanos() / 1000;
                long endUs = s.endNanos() < 0 ? -1 : s.endNanos() / 1000;
                out.write(users.get(index).uid() + "," + trial.wallStart + "," + trial.due(index) / 1000
                        + "," + startUs + "," + endUs + "," + s.status() + "," + s.effective() + "," + s.outcome());
                out.newLine();
            }
        }
    }
}
