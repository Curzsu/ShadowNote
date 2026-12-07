"""Prepare an isolated copy of the checkout for the public Feed comparison."""

import shutil
import sys
from pathlib import Path


HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "zhiguang_be"
BUILD = HERE / ".work" / "backend"
SERVICE = Path("src/main/java/com/tongji/knowpost/service/impl/KnowPostFeedServiceImpl.java")
COUNTERS = Path("src/main/java/com/tongji/counter/service/CounterService.java")
COUNTER_IMPL = COUNTERS.parent / "impl/CounterServiceImpl.java"


def replace(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"Expected one match in benchmark source for {old!r}")
    return source.replace(old, new)


def instrument(source):
    edits = [
        (
            "    private boolean preserveOrder;",
            """    private boolean preserveOrder;

    @org.springframework.beans.factory.annotation.Value("${feed.bench.skip-item-renewal:false}")
    private boolean skipItemRenewal;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private FeedItemRenewal itemRenewal;""",
        ),
        (
            "        hotKey.record(hotKeyId);",
            """        hotKey.record(hotKeyId);
        if (skipItemRenewal) {
            return;
        }
        if (itemRenewal != null) {
            itemRenewal.offer(itemId, hotKeyId);
            return;
        }""",
        ),
        (
            'attributes.getResponse().setHeader("X-Feed-Bench-Source", path);',
            '''attributes.getResponse().setHeader("X-Feed-Bench-Source", path);
        attributes.getResponse().setHeader("X-Feed-Bench-Variant", itemRenewal == null ? "baseline" : "optimized");
        FeedDiagnostics.writeHeader(attributes.getResponse());''',
        ),
        (
            "        List<String> idList = redis.opsForList().range(idsKey, 0, size - 1);\n"
            "        String hasMoreStr = redis.opsForValue().get(hasMoreKey);",
            """        long idsStart = FeedDiagnostics.tick();
        List<String> idList = redis.opsForList().range(idsKey, 0, size - 1);
        String hasMoreStr = redis.opsForValue().get(hasMoreKey);
        FeedDiagnostics.record(FeedDiagnostics.IDS, idsStart);""",
        ),
        (
            "        List<FeedItemResponse> enriched = new ArrayList<>(idList.size());",
            """        Map<String, Map<String, Long>> pageCounts = null;
        if (itemRenewal != null) {
            long batchStart = FeedDiagnostics.tick();
            var countIds = items.stream().filter(java.util.Objects::nonNull).map(FeedItemResponse::id).toList();
            pageCounts = counterService.getFeedCountsBatch("knowpost", countIds, List.of("like", "fav"));
            FeedDiagnostics.record(FeedDiagnostics.COUNTS, batchStart);
        }
        List<FeedItemResponse> enriched = new ArrayList<>(idList.size());""",
        ),
        (
            '            Map<String, Long> counts = counterService.getCounts("knowpost", String.valueOf(base.id()), List.of("like", "fav"));',
            """            Map<String, Long> counts;
            if (pageCounts == null) {
                long countsStart = FeedDiagnostics.tick();
                counts = counterService.getCounts("knowpost", String.valueOf(base.id()), List.of("like", "fav"));
                FeedDiagnostics.record(FeedDiagnostics.COUNTS, countsStart);
            } else {
                counts = pageCounts.get(base.id());
            }""",
        ),
    ]
    for stage, statement in (
        ("CARDS", "        List<String> itemJsons = redis.opsForValue().multiGet(itemKeys);"),
        ("TTL", "        Long itemTtl = redis.getExpire(itemKey);"),
        ("RENEW", "            redis.expire(itemKey, Duration.ofSeconds(target));"),
        ("SQL", "            List<KnowPostFeedRow> rows = mapper.listFeedPublic(safeSize + 1, offset);"),
    ):
        indent = " " * (len(statement) - len(statement.lstrip()))
        timer = stage.lower() + "Start"
        edits.append((statement, f"{indent}long {timer} = FeedDiagnostics.tick();\n{statement}\n"
                                 f"{indent}FeedDiagnostics.record(FeedDiagnostics.{stage}, {timer});"))
    for old, new in edits:
        source = replace(source, old, new)
    return source


def prepare_batch_counts():
    contract = BUILD / COUNTERS
    api = contract.read_text(encoding="utf-8-sig")
    signature = "    Map<String, Map<String, Long>> getCountsBatch(String entityType, List<String> entityIds, List<String> metrics)"
    api = replace(api, signature + ";", signature + ";\n\n" + signature.replace("getCountsBatch", "getFeedCountsBatch") + ";")
    contract.write_text(api, encoding="utf-8")

    implementation = BUILD / COUNTER_IMPL
    source = implementation.read_text(encoding="utf-8-sig")
    method = signature.replace("    Map", "    public Map", 1)
    source = replace(source, method + " {", method + """ {
        return readCountsBatch(entityType, entityIds, metrics, false);
    }

    @Override
""" + method.replace("getCountsBatch", "getFeedCountsBatch") + """ {
        return readCountsBatch(entityType, entityIds, metrics, true);
    }

    private Map<String, Map<String, Long>> readCountsBatch(
            String entityType, List<String> entityIds, List<String> metrics, boolean rebuildMissing) {""")
    original_read = """        List<Object> raws = redis.executePipelined((RedisCallback<Object>) connection -> {
            for (String k : keys) {
                connection.stringCommands().get(k.getBytes(StandardCharsets.UTF_8));
            }
            return null;
        });"""
    source = replace(source, original_read, """        RedisCallback<Object> reader = connection -> {
            for (String k : keys) {
                connection.stringCommands().get(k.getBytes(StandardCharsets.UTF_8));
            }
            return null;
        };
        List<Object> raws = rebuildMissing
                ? redis.executePipelined(reader, org.springframework.data.redis.serializer.RedisSerializer.byteArray())
                : redis.executePipelined(reader);""")
    original_missing = """            } else {
                for (String name : metrics) {
                    m.put(name, 0L);"""
    source = replace(source, original_missing, """            } else if (rebuildMissing) {
                m = getCounts(entityType, eid, metrics);
""" + original_missing)
    implementation.write_text(source, encoding="utf-8")


def prepare(diagnostics=False):
    shutil.copytree(SOURCE / "src", BUILD / "src", dirs_exist_ok=True)
    shutil.copyfile(SOURCE / "pom.xml", BUILD / "pom.xml")
    service = BUILD / SERVICE
    source = service.read_text(encoding="utf-8-sig")
    edits = [
        (
            "    private final Cache<String, FeedPageResponse> feedPublicCache;",
            """    @org.springframework.beans.factory.annotation.Value("${feed.bench.bypass:false}")
    private boolean bypassFeedCache;

    @org.springframework.beans.factory.annotation.Value("${feed.bench.local-only:false}")
    private boolean localOnly;

    @org.springframework.beans.factory.annotation.Value("${feed.bench.redis-only:false}")
    private boolean redisOnly;

    @org.springframework.beans.factory.annotation.Value("${feed.bench.preserve-order:true}")
    private boolean preserveOrder;

    private FeedPageResponse reportPath(FeedPageResponse page, String path) {
        var attributes = (org.springframework.web.context.request.ServletRequestAttributes)
                org.springframework.web.context.request.RequestContextHolder.currentRequestAttributes();
        attributes.getResponse().setHeader("X-Feed-Bench-Source", path);
        return page;
    }

    private FeedPageResponse uncachedFeed(int page, int size, Long uid) {
        List<KnowPostFeedRow> rows = mapper.listFeedPublic(size + 1, (page - 1) * size);
        boolean hasMore = rows.size() > size;
        if (hasMore) {
            rows = rows.subList(0, size);
        }
        List<FeedItemResponse> items = mapRowsToItems(rows, null, false);
        return new FeedPageResponse(enrich(items, uid), page, size, hasMore);
    }

    private final Cache<String, FeedPageResponse> feedPublicCache;""",
        ),
        (
            "        String localPageKey = cacheKey(safePage, safeSize);",
            """        if (bypassFeedCache) {
            return reportPath(uncachedFeed(safePage, safeSize, currentUserIdNullable), "db");
        }
        String localPageKey = cacheKey(safePage, safeSize);""",
        ),
        (
            "            return new FeedPageResponse(enrichedLocal, local.page(), local.size(), local.hasMore());",
            '            return reportPath(new FeedPageResponse(enrichedLocal, local.page(), local.size(), local.hasMore()), "local");',
        ),
        (
            """            for (FeedItemResponse item : local.items()) {
                recordItemHotKey(item.id());
            }""",
            """            if (!localOnly) {
                for (FeedItemResponse item : local.items()) {
                    recordItemHotKey(item.id());
                }
            }""",
        ),
        (
            "FeedPageResponse fromCache = assembleFromCache(idsKey, hasMoreKey, safePage, safeSize, currentUserIdNullable);",
            "FeedPageResponse fromCache = localOnly ? null : assembleFromCache(idsKey, hasMoreKey, safePage, safeSize, currentUserIdNullable);",
        ),
        (
            "            FeedPageResponse again = assembleFromCache(idsKey, hasMoreKey, safePage, safeSize, currentUserIdNullable);",
            """            FeedPageResponse again = localOnly ? feedPublicCache.getIfPresent(localPageKey)
                    : assembleFromCache(idsKey, hasMoreKey, safePage, safeSize, currentUserIdNullable);
            if (localOnly && again != null) {
                singleFlight.remove(idsKey, lock);
                return reportPath(new FeedPageResponse(enrich(again.items(), currentUserIdNullable),
                        again.page(), again.size(), again.hasMore()), "local");
            }""",
        ),
        (
            "            writeCaches(localPageKey, idsKey, hasMoreKey, safeSize, rows, items, hasMore, frTtl);",
            """            if (!localOnly) {
                writeCaches(localPageKey, idsKey, hasMoreKey, safeSize, rows, items, hasMore, frTtl);
            }""",
        ),
        (
            "FeedPageResponse local = feedPublicCache.getIfPresent(localPageKey);",
            "FeedPageResponse local = redisOnly ? null : feedPublicCache.getIfPresent(localPageKey);",
        ),
        *[
            (f"{indent}feedPublicCache.put(localPageKey, {page});",
             f"{indent}if (!redisOnly) {{\n{indent}    feedPublicCache.put(localPageKey, {page});\n{indent}}}")
            for indent, page in ((" " * 12, "fromCache"), (" " * 16, "again"), (" " * 12, "respForCache"))
        ],
        ("            return fromCache;", '            return reportPath(fromCache, "redis");'),
        ("                return again;", '                return reportPath(again, "redis");'),
        (
            "            return new FeedPageResponse(enriched, safePage, safeSize, hasMore);",
            '            return reportPath(new FeedPageResponse(enriched, safePage, safeSize, hasMore), "db");',
        ),
        (
            "            redis.opsForList().leftPushAll(idsKey, idVals);",
            """            if (preserveOrder) {
                java.util.Collections.reverse(idVals);
            }
            redis.opsForList().leftPushAll(idsKey, idVals);""",
        ),
    ]
    for old, new in edits:
        source = replace(source, old, new)
    if diagnostics:
        source = instrument(source)
        for name in ("FeedDiagnostics.java", "FeedItemRenewal.java"):
            shutil.copyfile(HERE / name, service.with_name(name))
        prepare_batch_counts()
    service.write_text(source, encoding="utf-8")


if __name__ == "__main__":
    prepare("--diagnostics" in sys.argv[1:])
