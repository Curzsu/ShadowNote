package com.tongji.knowpost.service.impl;

import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.management.ObjectName;
import javax.sql.DataSource;
import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Installed only in the disposable Feed benchmark build. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
@ConditionalOnProperty(name = "feed.bench.diagnostics", havingValue = "true")
public class FeedDiagnostics extends OncePerRequestFilter {
    public static final int IDS = 0, CARDS = 1, COUNTS = 2, TTL = 3, RENEW = 4, SQL = 5;
    private static final ThreadLocal<Trace> TRACE = new ThreadLocal<>();

    private static final class Trace {
        private final long startMs = System.currentTimeMillis();
        private final long startNs = System.nanoTime();
        private final long[] nanos = new long[6];
        private long maxRedisNs;
        private int maxRedisStage = -1;
    }

    private final DataSource dataSource;
    private final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor(task -> {
        var thread = new Thread(task, "feed-diagnostics");
        thread.setDaemon(true);
        return thread;
    });
    private BufferedWriter observations;
    private ObjectName connector;

    public FeedDiagnostics(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !"/api/v1/knowposts/feed".equals(request.getRequestURI());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        TRACE.set(new Trace());
        try {
            chain.doFilter(request, response);
        } finally {
            TRACE.remove();
        }
    }

    public static long tick() {
        return TRACE.get() == null ? 0 : System.nanoTime();
    }

    public static void record(int stage, long start) {
        if (start == 0) {
            return;
        }
        Trace trace = TRACE.get();
        long duration = System.nanoTime() - start;
        trace.nanos[stage] += duration;
        if (stage != SQL && duration > trace.maxRedisNs) {
            trace.maxRedisNs = duration;
            trace.maxRedisStage = stage;
        }
    }

    public static void writeHeader(HttpServletResponse response) {
        Trace trace = TRACE.get();
        if (trace == null) {
            return;
        }
        var value = new StringBuilder().append(trace.startMs)
                .append(',').append((System.nanoTime() - trace.startNs) / 1000);
        for (long nanos : trace.nanos) {
            value.append(',').append(nanos / 1000);
        }
        value.append(',').append(trace.maxRedisNs / 1000).append(',').append(trace.maxRedisStage);
        response.setHeader("X-Feed-Bench-Timing", value.toString());
    }

    @EventListener(ApplicationReadyEvent.class)
    void startSampler() throws IOException {
        observations = Files.newBufferedWriter(Path.of("/tmp/feed-backend.csv"));
        observations.write("time_ms,hikari_active,hikari_total,hikari_waiting,tomcat_busy,tomcat_max,process_cpu_ns,gc_count,gc_ms\n");
        sampler.scheduleWithFixedDelay(this::sample, 0, 200, TimeUnit.MILLISECONDS);
    }

    private void sample() {
        try {
            var pool = dataSource.unwrap(HikariDataSource.class).getHikariPoolMXBean();
            var mbeans = ManagementFactory.getPlatformMBeanServer();
            if (connector == null) {
                connector = mbeans.queryNames(new ObjectName("*:type=ThreadPool,*"), null).stream()
                        .filter(name -> name.getKeyProperty("name").contains("8080")).findFirst().orElse(null);
            }
            var collectors = ManagementFactory.getGarbageCollectorMXBeans();
            var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            observations.write(System.currentTimeMillis() + "," + (pool == null ? -1 : pool.getActiveConnections())
                    + "," + (pool == null ? -1 : pool.getTotalConnections())
                    + "," + (pool == null ? -1 : pool.getThreadsAwaitingConnection())
                    + "," + (connector == null ? -1 : mbeans.getAttribute(connector, "currentThreadsBusy"))
                    + "," + (connector == null ? -1 : mbeans.getAttribute(connector, "maxThreads"))
                    + "," + os.getProcessCpuTime()
                    + "," + collectors.stream().mapToLong(gc -> gc.getCollectionCount()).sum()
                    + "," + collectors.stream().mapToLong(gc -> gc.getCollectionTime()).sum() + "\n");
            observations.flush();
        } catch (Exception ex) {
            logger.warn("Feed diagnostics sampler failed", ex);
        }
    }

    @PreDestroy
    void stopSampler() {
        sampler.shutdown();
        try {
            sampler.awaitTermination(1, TimeUnit.SECONDS);
            if (observations != null) {
                observations.close();
            }
        } catch (IOException ex) {
            logger.warn("Could not close Feed diagnostics", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
