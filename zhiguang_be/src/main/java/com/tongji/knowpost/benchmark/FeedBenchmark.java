package com.tongji.knowpost.benchmark;

import com.tongji.knowpost.service.impl.FeedItemRenewal;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

@RestController
@ConditionalOnProperty(name = "benchmark.stats.enabled", havingValue = "true")
public class FeedBenchmark {
    public enum Mode { REDIS_ONLY, TWO_LEVEL }

    private static final String STATS_PATH = "/benchmark/stats";
    private static final String RESET_PATH = STATS_PATH + "/reset";
    private static final String TOKEN_HEADER = "X-Benchmark-Token";
    private static final ThreadLocal<Request> CURRENT = new ThreadLocal<>();
    private static final int SAMPLE_EVERY = 32;
    private final Mode mode;
    private final byte[] token;
    private final FeedItemRenewal renewal;
    private final Object admission = new Object();
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile Totals totals = new Totals();

    public FeedBenchmark(@Value("${benchmark.cache.mode:TWO_LEVEL}") Mode mode,
                         @Value("${benchmark.stats.token:}") String token,
                         FeedItemRenewal renewal) {
        if (token.isBlank()) {
            throw new IllegalArgumentException("benchmark.stats.token is required when benchmark stats are enabled");
        }
        this.mode = mode;
        this.token = token.getBytes(StandardCharsets.UTF_8);
        this.renewal = renewal;
    }

    @Bean
    @Order(1)
    SecurityFilterChain feedBenchmarkSecurity(HttpSecurity http) throws Exception {
        return http.securityMatcher(STATS_PATH, RESET_PATH)
                .csrf(AbstractHttpConfigurer::disable)
                .authorizeHttpRequests(auth -> auth.anyRequest().permitAll())
                .build();
    }

    @Bean
    FilterRegistrationBean<OncePerRequestFilter> feedBenchmarkFilter() {
        FilterRegistrationBean<OncePerRequestFilter> registration = new FilterRegistrationBean<>();
        registration.addUrlPatterns("/api/v1/knowposts/feed");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        registration.setFilter(new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                            FilterChain chain) throws ServletException, IOException {
                if (!"GET".equals(request.getMethod())) {
                    chain.doFilter(request, response);
                    return;
                }
                Totals currentTotals;
                synchronized (admission) {
                    inFlight.incrementAndGet();
                    currentTotals = totals;
                }
                Request probe = new Request(response);
                CURRENT.set(probe);
                try {
                    chain.doFilter(request, response);
                } finally {
                    CURRENT.remove();
                    currentTotals.record(probe);
                    inFlight.decrementAndGet();
                }
            }
        });
        return registration;
    }

    @GetMapping(STATS_PATH)
    public ResponseEntity<Snapshot> stats(@RequestHeader(name = TOKEN_HEADER, required = false) String supplied) {
        if (!authorized(supplied)) return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
        return ResponseEntity.ok(snapshot());
    }

    private Snapshot snapshot() {
        Totals current = totals;
        return new Snapshot(mode, current.total.sum(), current.hot.sum(), current.l1Page.sum(),
                current.hotL1Page.sum(), current.l1Full.sum(), current.hotL1Full.sum(),
                current.l2Entered.sum(), current.l2Full.sum(), current.db.sum(), current.redisCalls.sum(),
                current.sampledRedisCalls.sum(), current.redisNanos.sum(), SAMPLE_EVERY, inFlight.get(),
                renewal.metrics(), current.sampledResponses.sum(), current.responseNanos.sum(),
                current.maxResponseNanos.get());
    }

    @PostMapping(RESET_PATH)
    public ResponseEntity<Snapshot> reset(@RequestHeader(name = TOKEN_HEADER, required = false) String supplied) {
        if (!authorized(supplied)) return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
        synchronized (admission) {
            if (inFlight.get() != 0 || renewal.pending() != 0) {
                return ResponseEntity.status(HttpStatus.CONFLICT).build();
            }
            totals = new Totals();
            renewal.resetMetrics();
            return ResponseEntity.ok(snapshot());
        }
    }

    private boolean authorized(String supplied) {
        return supplied != null && MessageDigest.isEqual(token, supplied.getBytes(StandardCharsets.UTF_8));
    }

    public static Request current() {
        return CURRENT.get();
    }

    public static <T> T redis(Request probe, Supplier<T> call) {
        if (probe == null) return call.get();
        probe.redisCalls++;
        if (!probe.sampled) return call.get();
        long start = System.nanoTime();
        try {
            return call.get();
        } finally {
            probe.redisNanos += System.nanoTime() - start;
        }
    }

    public static final class Request {
        private final HttpServletResponse response;
        private final boolean sampled = ThreadLocalRandom.current().nextInt(SAMPLE_EVERY) == 0;
        private final long start = sampled ? System.nanoTime() : 0;
        private boolean hot;
        private boolean l1Page;
        private boolean l2Entered;
        private boolean l2Full;
        private boolean db;
        private long redisCalls;
        private long redisNanos;
        private long dbNanos;
        private long dtoReadyNanos;

        private Request(HttpServletResponse response) {
            this.response = response;
        }

        public void page(int page, int size) {
            hot = size == 20 && page <= 10;
        }

        public void enterL2() {
            l2Entered = true;
        }

        public <T> T queryDb(Supplier<T> query) {
            db = true;
            if (!sampled) return query.get();
            long queryStart = System.nanoTime();
            try {
                return query.get();
            } finally {
                dbNanos += System.nanoTime() - queryStart;
            }
        }

        public void success(String source) {
            l1Page = "L1".equals(source);
            l2Full = "L2".equals(source);
            if (sampled) {
                dtoReadyNanos = System.nanoTime();
                response.setHeader("X-Feed-Benchmark-Timing", source + "|" + (dtoReadyNanos - start)
                        + "|" + redisNanos + "|" + dbNanos + "|" + redisCalls);
            }
        }
    }

    private static final class Totals {
        private final LongAdder total = new LongAdder();
        private final LongAdder hot = new LongAdder();
        private final LongAdder l1Page = new LongAdder();
        private final LongAdder hotL1Page = new LongAdder();
        private final LongAdder l1Full = new LongAdder();
        private final LongAdder hotL1Full = new LongAdder();
        private final LongAdder l2Entered = new LongAdder();
        private final LongAdder l2Full = new LongAdder();
        private final LongAdder db = new LongAdder();
        private final LongAdder redisCalls = new LongAdder();
        private final LongAdder sampledRedisCalls = new LongAdder();
        private final LongAdder redisNanos = new LongAdder();
        private final LongAdder sampledResponses = new LongAdder();
        private final LongAdder responseNanos = new LongAdder();
        private final LongAccumulator maxResponseNanos = new LongAccumulator(Long::max, 0);

        private void record(Request probe) {
            total.increment();
            if (probe.hot) hot.increment();
            if (probe.l1Page) {
                l1Page.increment();
                if (probe.hot) hotL1Page.increment();
                if (probe.redisCalls == 0) {
                    l1Full.increment();
                    if (probe.hot) hotL1Full.increment();
                }
            }
            if (probe.l2Entered) l2Entered.increment();
            if (probe.l2Full) l2Full.increment();
            if (probe.db) db.increment();
            redisCalls.add(probe.redisCalls);
            if (probe.sampled) {
                sampledRedisCalls.add(probe.redisCalls);
                redisNanos.add(probe.redisNanos);
                if (probe.dtoReadyNanos != 0) {
                    long writeNanos = System.nanoTime() - probe.dtoReadyNanos;
                    sampledResponses.increment();
                    responseNanos.add(writeNanos);
                    maxResponseNanos.accumulate(writeNanos);
                }
            }
        }
    }

    public record Snapshot(Mode mode, long totalRequests, long hotRequests, long l1PageHits,
                           long hotL1PageHits, long l1FullHits, long hotL1FullHits, long l2Entered,
                           long l2FullHits, long dbFallbacks, long redisCalls, long sampledRedisCalls,
                           long redisElapsedNanos, int redisTimingSampleEvery, long inFlight,
                           FeedItemRenewal.Metrics asyncRenewal, long sampledResponses,
                           long dtoToResponseNanos, long maxDtoToResponseNanos) {}
}
