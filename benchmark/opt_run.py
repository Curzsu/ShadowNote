"""Select and rerun the qualifying tiers of the optimized Feed experiment."""

import json

from metrics import eligible, save_json

REDIS = 'REDIS_ONLY'
TWO = 'TWO_LEVEL'


def complete(run):
    return (run['errorsAll'] == 0 and run['windowComplete'] and run['statsMatchJtl']
            and all(name in run['cpu'] for name in ('app', 'redis', 'mysql')))


def knees(ladder, mode, *, persistent=False):
    rows = sorted((r for r in ladder if r['mode'] == mode), key=lambda r: r['threads'])
    result = []
    for a, b in zip(rows, rows[1:]):
        if not eligible(a) or not eligible(b):
            continue
        growth = b['effectiveQps'] / a['effectiveQps'] - 1
        efficiency = growth / (b['threads'] / a['threads'] - 1)
        tail_growth = b['p99Ms'] / max(a['p99Ms'], 1) - 1
        if efficiency <= .40 or (growth < .15 and tail_growth >= .50):
            if persistent and any(eligible(later) and later['threads'] > b['threads']
                                  and later['effectiveQps'] > b['effectiveQps'] * 1.20 for later in rows):
                continue
            result.append({'left': a['threads'], 'right': b['threads'], 'qpsGrowth': growth,
                           'qpsEfficiency': efficiency, 'p99Growth': tail_growth})
    return result


def select(ladder):
    modes = {mode: {r['threads']: r for r in ladder if r['mode'] == mode} for mode in (REDIS, TWO)}
    shared = modes[REDIS].keys() & modes[TWO].keys()
    zero = sorted(n for n in shared if all(complete(arm[n]) for arm in modes.values()))
    qualified = [n for n in zero if all(eligible(arm[n]) for arm in modes.values())]
    redis_knees, two_knees = (knees(ladder, mode, persistent=True) for mode in (REDIS, TWO))
    if redis_knees:
        left, right = (redis_knees[0][key] for key in ('left', 'right'))
        near = [n for n in (left, right) if n in zero]
        target = min(near) if near else max((n for n in qualified if n < left), default=None)
    else:
        target = max(qualified or zero, default=None)
    upper = None
    # Require a later measured plateau, or continued material improvement at the last clean tier.
    if target is not None and redis_knees:
        redis_left = redis_knees[0]['left']
        two_qualified = sorted((r for r in modes[TWO].values() if eligible(r)), key=lambda r: r['threads'])
        near_knee = [r for r in two_qualified if r['threads'] == target]
        if near_knee and two_qualified:
            last = two_qualified[-1]
            later_plateau = two_knees and two_knees[0]['left'] > redis_left
            higher_at_boundary = (not two_knees and last['threads'] > redis_left
                                  and last['effectiveQps'] > near_knee[0]['effectiveQps'] * 1.20)
            if later_plateau or higher_at_boundary:
                candidates = [r for r in two_qualified if r['threads'] > target]
                if candidates:
                    best = max(r['effectiveQps'] for r in candidates)
                    upper = min((r for r in candidates if r['effectiveQps'] >= best * .97),
                                key=lambda r: (r['p99Ms'], r['threads']))['threads']
    return {'threads': target, 'zeroErrorThreads': zero, 'qualifiedThreads': qualified,
            'redisKnees': redis_knees, 'twoLevelKnees': two_knees, 'upperThreads': upper,
            'twoLevelTransientPlateaus': [k for k in knees(ladder, TWO) if k not in two_knees]}


def execute_upper(bench):
    output = bench.dir / 'trials.json'
    trials = json.loads(output.read_text(encoding='utf-8'))
    ladder = [t for t in trials if t['phase'] == 'ladder']
    previous = json.loads((bench.dir / 'selection.json').read_text(encoding='utf-8'))
    followup = select(ladder)
    if previous['threads'] != followup['threads']:
        followup['reevaluatedSharedThreads'] = followup['threads']
        followup['threads'] = previous['threads']
    save_json(bench.dir / 'selection.json', followup)
    from report_opt import write_report
    threads = followup['upperThreads']
    if threads is not None:
        print(f'Upper-tier selection: {threads} threads', flush=True)
        bench.args.warmup = max(60, bench.args.warmup)
        for repeat in range(1, 4):
            if any(t['phase'] == 'upper' and t['repeat'] == repeat and t['threads'] == threads for t in trials):
                continue
            for attempt in range(1, 4):
                bench.mode = None
                name = f'upper-{repeat:02d}-{TWO}-{threads}-attempt{attempt}'
                if (bench.dir / name).exists():
                    continue
                result = bench.trial('upper', TWO, threads, repeat, attempt)
                if not eligible(result):
                    result['phase'] = 'rejected-upper'
                    save_json(bench.dir / result['dir'] / 'summary.json', result)
                trials.append(result)
                save_json(output, trials)
                write_report(bench.dir)
                if eligible(result):
                    break
    write_report(bench.dir)


def execute_optimized(bench):
    out = bench.dir / 'trials.json'
    trials = []

    def record(phase, mode, threads, repeat=0, attempt=0):
        bench.mode = None
        result = bench.trial(phase, mode, threads, repeat, attempt)
        if phase != 'ladder' and not eligible(result):
            result['phase'] = f'rejected-{phase}'
            save_json(bench.dir / result['dir'] / 'summary.json', result)
        trials.append(result)
        save_json(out, trials)
        return result

    def sweep(threads, order):
        for mode in order:
            record('ladder', mode, threads)

    for i, threads in enumerate(bench.args.threads):
        sweep(threads, (REDIS, TWO) if i % 2 == 0 else (TWO, REDIS))
    if (bench.args.threads[-1] == 200 and not knees(trials, REDIS)
            and all(any(r['mode'] == REDIS and r['threads'] == n and eligible(r) for r in trials)
                    for n in (150, 200))):
        sweep(250, (REDIS, TWO))

    selection = select(trials)
    save_json(bench.dir / 'selection.json', selection)
    print(f'Optimized selection: {json.dumps(selection)}', flush=True)
    from report_opt import write_report
    write_report(bench.dir)
    bench.args.warmup = max(60, bench.args.warmup)
    save_json(bench.dir / 'repeat-settings.json', {'warmupSeconds': bench.args.warmup,
                                                  'warmupAttempts': bench.args.warmup_attempts})

    def repeats(phase, threads, orders):
        for repeat, order in enumerate(orders, 1):
            for mode in order:
                for attempt in range(1, 4):
                    result = record(phase, mode, threads, repeat, attempt)
                    write_report(bench.dir)
                    if eligible(result):
                        break

    if selection['threads'] is not None:
        repeats('steady', selection['threads'], ((REDIS, TWO), (TWO, REDIS), (REDIS, TWO)))
    if selection['upperThreads'] is not None:
        repeats('upper', selection['upperThreads'], ((TWO,),) * 3)
    write_report(bench.dir)
