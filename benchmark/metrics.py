from collections import Counter
from datetime import datetime
import csv
import json
import math
import re
from statistics import median


def save_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1] if values else None


def rate(numerator, denominator):
    return numerator / denominator if denominator else None


def read_jtl(path):
    with path.open(newline='', encoding='utf-8') as stream:
        rows = [
            (int(row['timeStamp']), int(row['elapsed']),
             row['success'] == 'true' and row['responseCode'] == '200',
             int(row['page']), row.get('feedTiming', ''))
            for row in csv.DictReader(stream)
        ]
    if not rows:
        raise ValueError(f'No samples in {path}')
    return rows


def warmup_status(rows, points, seconds):
    start = min(row[0] for row in rows)
    window_ms = min(15, seconds // 3) * 1000
    if not window_ms:
        raise ValueError('Warmup duration must be at least 3 seconds')
    end = start + seconds * 1000
    slices = []
    for right in (end - window_ms, end):
        left = right - window_ms
        values = [row for row in rows if left <= row[0] < right]
        before = min(points, key=lambda p: abs(p['atMs'] - left))
        after = min(points, key=lambda p: abs(p['atMs'] - right))
        delta = {key: after['stats'][key] - before['stats'][key] for key in (
            'totalRequests', 'l1PageHits', 'l2Entered', 'l2FullHits')}
        slices.append({
            'effectiveQps': sum(row[2] for row in values) * 1000 / window_ms,
            'errors': sum(not row[2] for row in values),
            'l1PageHitRate': rate(delta['l1PageHits'], delta['totalRequests']),
            'l2HitRate': rate(delta['l2FullHits'], delta['l2Entered']),
            'l2Entered': delta['l2Entered'],
            'l2MissRatePerFeed': rate(delta['l2Entered'] - delta['l2FullHits'], delta['totalRequests']),
            'statsBoundsMs': [before['atMs'], after['atMs']],
        })
    a, b = slices
    stable = abs(a['effectiveQps'] - b['effectiveQps']) <= 0.15 * max(a['effectiveQps'], b['effectiveQps'])
    # A sparse L2 denominator in TWO_LEVEL should not make one refresh burst look like load drift.
    l2_key, l2_tolerance = ('l2HitRate', 0.05) if min(a['l2Entered'], b['l2Entered']) >= 200 else (
        'l2MissRatePerFeed', 0.0025)
    for key, tolerance in (('l1PageHitRate', 0.05), (l2_key, l2_tolerance)):
        if a[key] is None or b[key] is None:
            stable &= a[key] == b[key]
        else:
            stable &= abs(a[key] - b[key]) <= tolerance
    stable &= a['l1PageHitRate'] is not None and b['l1PageHitRate'] is not None
    stable &= min(a['effectiveQps'], b['effectiveQps']) > 0 and (a['errors'] + b['errors'] == 0)
    return {'stable': bool(stable), 'warmupSeconds': seconds, 'windowSeconds': window_ms / 1000,
            'l2StabilityMetric': l2_key, 'windows': slices}


GC_PAUSE = re.compile(r'^\[([^\]]+)\].*\bPause .+\s+([0-9.]+)ms$')


def read_gc(path, start, end):
    pauses = []
    for line in path.read_text(encoding='utf-8').splitlines():
        match = GC_PAUSE.match(line)
        if match:
            finished = datetime.strptime(match[1], '%Y-%m-%dT%H:%M:%S.%f%z').timestamp() * 1000
            elapsed = float(match[2])
            if finished > start and finished - elapsed < end:
                pauses.append((finished - elapsed, finished, elapsed))
    return pauses


def read_cpu(path, start, end):
    by_name = {}
    for line in path.read_text(encoding='utf-8').splitlines():
        point = json.loads(line)
        if start + 1000 <= point['atMs'] <= end:
            name = point['Name'].rsplit('-', 2)[-2]
            by_name.setdefault(name, []).append(float(point['CPUPerc'].removesuffix('%')))
    return {
        name: {'peakPct': max(samples), 'medianPct': median(samples), 'samples': len(samples)}
        for name, samples in by_name.items()
    }


def summarize(folder, seconds):
    rows = read_jtl(folder / 'samples.jtl')
    start = min(row[0] for row in rows)
    end = start + seconds * 1000
    window = [row for row in rows if row[0] < end]
    valid = [row for row in window if row[2]]
    elapsed = [row[1] for row in valid]
    p99 = percentile(elapsed, 0.99)
    bins = Counter((row[0] - start) // 10_000 for row in valid)
    pauses = read_gc(folder / 'gc.log', start, end)
    stats = json.loads((folder / 'stats.json').read_text(encoding='utf-8'))
    late = len(rows) - len(window)
    request_counts_match = len(rows) == stats['totalRequests']
    redis = json.loads((folder / 'redis-delta.json').read_text(encoding='utf-8'))
    quota = json.loads((folder / 'quota-delta.json').read_text(encoding='utf-8'))
    sources = Counter()
    tail = []
    for timestamp, took, _, _, timing in valid:
        if not timing:
            continue
        source, feed_ns, redis_ns, db_ns, calls = timing.split('|')
        sources[source] += 1
        if took >= p99:
            tail.append({
                'source': source, 'clientMs': took, 'serverToDtoMs': int(feed_ns) / 1e6,
                'redisMs': int(redis_ns) / 1e6, 'dbMs': int(db_ns) / 1e6, 'redisCalls': int(calls),
                'gcOverlap': any(timestamp < finish and timestamp + took > begin for begin, finish, _ in pauses),
            })
    tail_all = sum(took >= p99 for took in elapsed) if p99 is not None else 0
    # Nearest-rank P99 ties are included in the tail.
    pause_total = sum(value for _, _, value in pauses)
    load = json.loads((folder / 'driver.json').read_text(encoding='utf-8'))
    driver = [point for point in load if start <= point['atMs'] <= end]
    span_ms = max(row[0] for row in rows) - start
    cpu = read_cpu(folder / 'cpu.jsonl', start, end)
    return {
        'windowStartMs': start, 'windowEndMs': end, 'arrivalSpanMs': span_ms,
        'samples': len(window), 'postWindowSamples': late, 'valid': len(valid),
        'errors': len(window) - len(valid), 'errorsAll': sum(not row[2] for row in rows),
        'errorRate': 1 - len(valid) / len(window), 'statsMatchJtl': request_counts_match,
        'windowComplete': span_ms >= (seconds - 1) * 1000 and late == 0,
        'effectiveQps': len(valid) / seconds, 'p95Ms': percentile(elapsed, 0.95), 'p99Ms': p99,
        'qps10s': [bins[i] / 10 for i in range(seconds // 10)],
        'hotFraction': rate(sum(row[3] <= 10 for row in valid), len(valid)),
        'l1FullRate': rate(stats['l1FullHits'], stats['totalRequests']),
        'hotL1FullRate': rate(stats['hotL1FullHits'], stats['hotRequests']),
        'l1PageRate': rate(stats['l1PageHits'], stats['totalRequests']),
        'hotL1PageRate': rate(stats['hotL1PageHits'], stats['hotRequests']),
        'l2Rate': rate(stats['l2FullHits'], stats['l2Entered']),
        'dbFallbacks': stats['dbFallbacks'],
        'redisCallsPerRequest': rate(stats['redisCalls'], stats['totalRequests']),
        'redisMeanMs': rate(stats['redisElapsedNanos'] / 1e6, stats['sampledRedisCalls']),
        'asyncRenewal': stats.get('asyncRenewal'),
        'dtoToResponseMeanMs': rate(stats.get('dtoToResponseNanos', 0) / 1e6, stats.get('sampledResponses', 0)),
        'dtoToResponseMaxMs': stats.get('maxDtoToResponseNanos', 0) / 1e6,
        'redisCallsServerPerRequest': rate(sum(item['calls'] for item in redis.values()), len(rows)),
        'redisServerCpuMs': sum(item['usec'] for item in redis.values()) / 1000,
        'cgroupThrottledPeriods': quota.get('nr_throttled', 0),
        'cgroupPeriods': quota.get('nr_periods', 0),
        'cpu': cpu,
        'gcPauseCount': len(pauses), 'gcTotalPauseMs': pause_total,
        'gcMaxPauseMs': max((value for _, _, value in pauses), default=0),
        'jmeterMedianCpuPct': median(point['jmeterCpuPct'] for point in driver) if driver else None,
        'hostPeakCpuPct': max((point['hostCpuPct'] for point in driver), default=None),
        'sampledSources': dict(sources), 'tailAll': tail_all, 'tailSamples': tail,
    }


def eligible(run):
    return (run and run['errorsAll'] == 0 and run['statsMatchJtl'] and run['windowComplete']
            and run['warmupStable'] and all(name in run['cpu'] for name in ('app', 'redis', 'mysql')))


def select_threads(trials):
    modes = {
        mode: {run['threads']: run for run in trials if run['mode'] == mode}
        for mode in ('REDIS_ONLY', 'TWO_LEVEL')
    }
    redis = modes['REDIS_ONLY']
    threads = sorted(redis)
    common = {n for n in threads if all(eligible(group.get(n)) for group in modes.values())}
    knees = []
    for left, right in zip(threads, threads[1:]):
        a, b = redis[left], redis[right]
        if not eligible(a) or not eligible(b):
            continue
        growth = b['effectiveQps'] / a['effectiveQps'] - 1
        efficiency = growth / (right / left - 1)
        tail_growth = b['p99Ms'] / max(a['p99Ms'], 1) - 1
        if efficiency <= 0.40 or (growth < 0.15 and tail_growth >= 0.50):
            knees.append({'left': left, 'right': right, 'gain': growth, 'efficiency': efficiency,
                          'p99Growth': tail_growth})
    if not common:
        return {'threads': None, 'kind': 'no-common-zero-error', 'eligibleThreads': [], 'knees': knees}
    if knees:
        knee = knees[0]
        at_or_below = [n for n in common if n <= knee['left']]
        selected = max(at_or_below) if at_or_below else min(common)
        kind = 'measured-knee' if selected == knee['left'] else 'nearest-shared-to-knee'
    else:
        selected = max(common)
        kind = 'no-knee-in-range'
    return {'threads': selected, 'kind': kind, 'eligibleThreads': sorted(common), 'knees': knees}
