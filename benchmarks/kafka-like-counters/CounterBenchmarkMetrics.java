package com.tongji.counter.event;

import com.tongji.auth.token.JwtService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@RestController
public class CounterBenchmarkMetrics {
    static class Note {
        final LongAdder hashWrites = new LongAdder();
        final LongAdder snapshotWrites = new LongAdder();
        final LongAdder sendsStarted = new LongAdder();
        final LongAdder sendsSucceeded = new LongAdder();
        final LongAdder sendsFailed = new LongAdder();
        final LongAdder acknowledged = new LongAdder();
    }

    record Flush(long startMs, long endMs) {}

    private final String transport;
    private final JwtEncoder jwtEncoder;
    private final JwtService jwtService;
    private final Map<String, Note> notes = new ConcurrentHashMap<>();
    private final ArrayDeque<Flush> flushes = new ArrayDeque<>();

    public CounterBenchmarkMetrics(@Value("${counter.benchmark.transport:kafka}") String transport,
                                   JwtEncoder jwtEncoder, JwtService jwtService) {
        if (!List.of("kafka", "direct").contains(transport)) {
            throw new IllegalArgumentException("Unknown benchmark counter transport");
        }
        this.transport = transport;
        this.jwtEncoder = jwtEncoder;
        this.jwtService = jwtService;
    }

    public boolean direct() {
        return transport.equals("direct");
    }

    public void recordHashWrite(String id) {
        note(id).hashWrites.increment();
    }

    Note note(String id) {
        return notes.computeIfAbsent(id, ignored -> new Note());
    }

    synchronized void flushFinished(long startMs) {
        if (flushes.size() == 512) {
            flushes.removeFirst();
        }
        flushes.addLast(new Flush(startMs, System.currentTimeMillis()));
    }

    @GetMapping("/internal/like-benchmark/{id}")
    public synchronized Map<String, Object> read(@PathVariable String id) {
        Note note = note(id);
        return Map.of("transport", transport, "hashWrites", note.hashWrites.sum(),
                "snapshotWrites", note.snapshotWrites.sum(), "sendsStarted", note.sendsStarted.sum(),
                "sendsSucceeded", note.sendsSucceeded.sum(), "sendsFailed", note.sendsFailed.sum(),
                "acknowledged", note.acknowledged.sum(), "flushes", List.copyOf(flushes),
                "serverTimeMs", System.currentTimeMillis());
    }

    @PostMapping("/internal/like-benchmark/tokens")
    public List<String> tokens(@RequestBody List<Long> uids, @AuthenticationPrincipal Jwt jwt) {
        if (jwtService.extractUserId(jwt) != 900001 || uids.size() > 500) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        }
        Instant now = Instant.now();
        return uids.stream().map(uid -> jwtEncoder.encode(JwtEncoderParameters.from(
                JwtClaimsSet.builder().issuer("zhiguang").issuedAt(now).expiresAt(now.plusSeconds(3600))
                        .subject(Long.toString(uid)).claim("uid", uid).claim("token_type", "access")
                        .claim("nickname", "bench-" + uid).build()
        )).getTokenValue()).toList();
    }
}
