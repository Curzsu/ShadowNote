"""Copy the current checkout and apply the benchmark-only counter changes."""
import hashlib
import shutil
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parent
SOURCE = BASE.parents[1] / "zhiguang_be"
WORK = BASE / ".work"
BACKEND = WORK / "backend"
EVENTS = Path("src/main/java/com/tongji/counter/event")


def replace(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"Benchmark patch no longer matches: {old}")
    return source.replace(old, new)


def patch_producer(source):
    return replace(replace(replace(source,
        "    private final ObjectMapper objectMapper;",
        """    private final ObjectMapper objectMapper;
    private final CounterHashAccumulator accumulator;
    private final CounterBenchmarkMetrics metrics;"""),
        "ObjectMapper objectMapper) {",
        """ObjectMapper objectMapper,
                                CounterHashAccumulator accumulator, CounterBenchmarkMetrics metrics) {
        this.accumulator = accumulator;
        this.metrics = metrics;"""),
        """        try {
            String payload = objectMapper.writeValueAsString(event);
            kafka.send(CounterTopics.EVENTS, payload); // 异步写入计数事件主题（幂等生产已在配置启用）
        } catch (JsonProcessingException e) {
            // 生产异常不抛出影响主流程；可接入告警
        }""",
        """        if (metrics.direct()) {
            accumulator.accumulate(event);
            return;
        }
        CounterBenchmarkMetrics.Note note = metrics.note(event.getEntityId());
        note.sendsStarted.increment();
        try {
            String payload = objectMapper.writeValueAsString(event);
            kafka.send(CounterTopics.EVENTS, payload).whenComplete((result, error) -> {
                if (error == null) {
                    note.sendsSucceeded.increment();
                } else {
                    note.sendsFailed.increment();
                }
            });
        } catch (JsonProcessingException e) {
            note.sendsFailed.increment();
        } catch (RuntimeException e) {
            note.sendsFailed.increment();
            throw e;
        }""")


def patch_consumer(source):
    edits = [
        ("    private final ObjectMapper objectMapper;",
         """    private final ObjectMapper objectMapper;
    private final CounterHashAccumulator accumulator;
    private final CounterBenchmarkMetrics metrics;"""),
        ("StringRedisTemplate redis) {",
         """StringRedisTemplate redis,
                                      CounterHashAccumulator accumulator, CounterBenchmarkMetrics metrics) {
        this.accumulator = accumulator;
        this.metrics = metrics;"""),
        ("""        String aggKey = CounterKeys.aggKey(evt.getEntityType(), evt.getEntityId());
        String field = String.valueOf(evt.getIdx());
""", ""),
        ("redis.opsForHash().increment(aggKey, field, evt.getDelta());", "accumulator.accumulate(evt);"),
        ("            ack.acknowledge();", "            ack.acknowledge();\n"
         "            metrics.note(evt.getEntityId()).acknowledged.increment();"),
        ("    public void flush() {", """    public void flush() {
        long startMs = System.currentTimeMillis();
        try {
            flushCounters();
        } finally {
            metrics.flushFinished(startMs);
        }
    }

    private void flushCounters() {"""),
        ("                    // 成功后扣减该字段，若结果为0则删除，避免并发写入丢失",
         """                    metrics.note(parts[3]).snapshotWrites.increment();
                    // 成功后扣减该字段，若结果为0则删除，避免并发写入丢失"""),
    ]
    for old, new in edits:
        source = replace(source, old, new)
    return source


def patch_service(source):
    source = replace(source, 'import com.tongji.counter.event.CounterEventProducer;',
                     'import com.tongji.counter.event.CounterEventProducer;\nimport com.tongji.counter.event.CounterBenchmarkMetrics;')
    source = replace(source, '    private final CounterEventProducer eventProducer;',
                     '    private final CounterEventProducer eventProducer;\n    private final CounterBenchmarkMetrics benchMetrics;\n    private final DefaultRedisScript<Long> atomicToggleScript;')
    source = replace(source, 'ApplicationEventPublisher eventPublisher, RedissonClient redisson) {',
                     'ApplicationEventPublisher eventPublisher, RedissonClient redisson, CounterBenchmarkMetrics benchMetrics) {\n        this.benchMetrics = benchMetrics;\n        this.atomicToggleScript = new DefaultRedisScript<>();\n        this.atomicToggleScript.setResultType(Long.class);\n        this.atomicToggleScript.setScriptText(ATOMIC_TOGGLE_LUA);')
    source = replace(source, '        Long changed = redis.execute(toggleScript, keys, args.toArray());',
                     '''        Long changed;
        if (benchMetrics.direct()) {
            changed = redis.execute(atomicToggleScript, List.of(bmKey, CounterKeys.aggKey(etype, eid)),
                    String.valueOf(bit), add ? "add" : "remove", String.valueOf(idx));
        } else {
            changed = redis.execute(toggleScript, keys, args.toArray());
        }''')
    source = replace(source, '            eventProducer.publish(CounterEvent.of(etype, eid, metric, idx, uid, delta));',
                     '''            if (benchMetrics.direct()) {
                benchMetrics.recordHashWrite(eid);
            } else {
                eventProducer.publish(CounterEvent.of(etype, eid, metric, idx, uid, delta));
            }''')
    source = replace(source, '    private static final String TOGGLE_LUA = """',
                     '''    private static final String ATOMIC_TOGGLE_LUA = """
            local old = redis.call('GETBIT', KEYS[1], ARGV[1])
            local desired = ARGV[2] == 'add' and 1 or 0
            if old == desired then return 0 end
            local kind = redis.call('TYPE', KEYS[2]).ok
            if kind ~= 'none' and kind ~= 'hash' then return redis.error_reply('invalid counter type') end
            local value = redis.call('HGET', KEYS[2], ARGV[3])
            if value and not tonumber(value) then return redis.error_reply('invalid counter value') end
            redis.call('HINCRBY', KEYS[2], ARGV[3], desired == 1 and 1 or -1)
            redis.call('SETBIT', KEYS[1], ARGV[1], desired)
            return 1
            """;
    private static final String TOGGLE_LUA = """''')
    return source


def main(mode):
    BACKEND.mkdir(parents=True, exist_ok=True)
    shutil.copytree(SOURCE / "src", BACKEND / "src", dirs_exist_ok=True)
    shutil.copyfile(SOURCE / "pom.xml", BACKEND / "pom.xml")
    if mode == "baseline":
        return
    for name, patch in (("CounterEventProducer.java", patch_producer),
                        ("CounterAggregationConsumer.java", patch_consumer)):
        path = BACKEND / EVENTS / name
        path.write_text(patch(path.read_text(encoding="utf-8-sig")), encoding="utf-8")
    for name in ("CounterHashAccumulator.java", "CounterBenchmarkMetrics.java"):
        shutil.copyfile(BASE / name, BACKEND / EVENTS / name)
    service = BACKEND / 'src/main/java/com/tongji/counter/service/impl/CounterServiceImpl.java'
    service.write_text(patch_service(service.read_text(encoding='utf-8-sig')), encoding='utf-8')
    hashes = []
    for path in sorted((SOURCE / "src/main").rglob("*")):
        if path.is_file():
            hashes.append(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.relative_to(SOURCE).as_posix()}")
    (WORK / "source-sha256.txt").write_text("\n".join(hashes) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "instrumented")
