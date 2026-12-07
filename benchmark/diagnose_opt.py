"""Use HTTP timing fields already in the JTL to refine the observed long tail."""

import argparse
import csv
from pathlib import Path

from metrics import percentile, save_json
from report import read


def diagnose(results):
    trials = read(results / 'trials.json')
    selection = read(results / 'selection.json')
    knee_end = {(mode, selection[key][0]['right']) for mode, key in (
        ('REDIS_ONLY', 'redisKnees'), ('TWO_LEVEL', 'twoLevelKnees')) if selection[key]}
    summary = []
    for run in trials:
        if (run['phase'] not in ('steady', 'upper')
                and not (run['phase'] == 'ladder' and (run['mode'], run['threads']) in knee_end)):
            continue
        timings = []
        tail_window = []
        with (results / run['dir'] / 'samples.jtl').open(newline='', encoding='utf-8') as source:
            for sample in csv.DictReader(source):
                elapsed = int(sample['elapsed'])
                when = int(sample['timeStamp'])
                if sample['success'] != 'true' or sample['responseCode'] != '200' or when >= run['windowEndMs']:
                    continue
                if when >= run['windowEndMs'] - 30_000:
                    tail_window.append(elapsed)
                if sample.get('feedTiming') and elapsed >= run['p99Ms']:
                    latency = int(sample['Latency'])
                    timings.append((elapsed, latency, max(0, elapsed - latency), int(sample['Connect'])))
        summary.append({
            'dir': run['dir'], 'mode': run['mode'], 'threads': run['threads'], 'phase': run['phase'],
            'samples': len(timings),
            'clientElapsedMs': percentile([t[0] for t in timings], .50),
            'firstByteMs': percentile([t[1] for t in timings], .50),
            'afterFirstByteMs': percentile([t[2] for t in timings], .50),
            'connectMs': percentile([t[3] for t in timings], .50),
            'last30P99Ms': percentile(tail_window, .99),
            'jmeterCpuMedianPct': run['jmeterMedianCpuPct'],
            'hostCpuPeakPct': run['hostPeakCpuPct'],
        })
    save_json(results / 'tail-http.json', summary)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path)
    diagnose(parser.parse_args().results.resolve())
