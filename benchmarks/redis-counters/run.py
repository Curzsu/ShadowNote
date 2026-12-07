import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import threading
import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from textwrap import dedent
from urllib.error import URLError
from urllib.request import ProxyHandler, build_opener

from smoke import check_counter

try:
    import psutil
except ImportError:
    psutil = None


ROOT = Path(__file__).resolve().parent
IMAGE = 'redis:7.4'
USERS = 100_000
PREFIX = 'com.tongji.benchmark.'
MODES = ('packed', 'hash')
STRING_MODES = ('packed', 'native_string')
NATIVE_FIELDS = ('followings', 'followers', 'posts', 'likedPosts', 'favedPosts')
OPENER = build_opener(ProxyHandler({}))


def command(*args, timeout=60):
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True,
                            encoding='utf-8', errors='replace', timeout=timeout)
    if result.returncode:
        raise RuntimeError(f'{args[:3]} exited {result.returncode}\n{result.stdout}\n{result.stderr}')
    return result.stdout.strip() or result.stderr.strip()


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def build(offline):
    maven = shutil.which('mvn') or shutil.which('mvn.cmd')
    if not maven:
        raise RuntimeError('Maven 3 is required')
    args = ['-o'] if offline else []
    return command(maven, *args, '-B', 'compile', 'dependency:build-classpath',
                   '-Dmdep.outputFile=target/dependencies.txt', timeout=240)


def lua_sha256():
    relative = 'zhiguang_be/src/main/java/com/tongji/counter/service/impl/UserCounterServiceImpl.java'
    source = (ROOT.parent.parent / relative).read_text(encoding='utf-8')
    extracted = dedent(re.search(r'INCR_FIELD_LUA = """\n(.*?)""";', source, re.S)[1]).encode()
    local_lua = (ROOT / 'src/main/resources/packed-update.lua').read_text(encoding='utf-8').encode()
    if extracted != local_lua:
        raise RuntimeError('Benchmark Lua differs from the current project source')
    return hashlib.sha256(extracted).hexdigest()


def java_command(*args):
    deps = (ROOT / 'target/dependencies.txt').read_text(encoding='utf-8').strip()
    classpath = os.pathsep.join((str(ROOT / 'target/classes'), deps))
    return ['java', '-Xms128m', '-Xmx256m', '-cp', classpath, *args]


def fixture(action, mode, port, users):
    return command(*java_command(PREFIX + 'CounterFixture', action, mode, str(port), str(users)))


@contextmanager
def redis_instance(results):
    # Docker allocates an unused loopback port, with no connection to the project instance or data.
    container = command('docker', 'run', '--rm', '-d', '--pull=never', '--publish',
                        '127.0.0.1::6379', '--tmpfs', '/data',
                        '--label', 'com.tongji.benchmark=redis-counters', IMAGE,
                        'redis-server', '--save', '', '--appendonly', 'no')

    def cli(*args):
        return command('docker', 'exec', container, 'redis-cli', '--raw', *args)

    try:
        for _ in range(30):
            try:
                if cli('PING') == 'PONG':
                    break
            except RuntimeError:
                pass
            time.sleep(0.25)
        else:
            raise RuntimeError('Isolated Redis did not become ready')
        address = command('docker', 'port', container, '6379/tcp')
        host, port = address.rsplit(':', 1)
        if host != '127.0.0.1' or cli('DBSIZE') != '0':
            raise RuntimeError('Expected an empty loopback-only Redis')
        (results / 'redis-config.txt').write_text(
            cli('INFO', 'server') + '\n' + cli('CONFIG', 'GET', 'appendonly', 'save',
                                              'hash-max-listpack-*') + '\n', encoding='utf-8')
        yield container, int(port), cli
    finally:
        try:
            (results / 'redis.log').write_text(command('docker', 'logs', container) + '\n', encoding='utf-8')
        finally:
            command('docker', 'stop', '-t', '2', container, timeout=25)


@contextmanager
def http_server(results, mode, redis_port, users):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    with (results / 'http.log').open('w', encoding='utf-8') as log:
        args = java_command(PREFIX + 'CounterBenchServer', mode, str(redis_port), str(port), str(users))
        server = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(60):
                if server.poll() is not None:
                    raise RuntimeError(f'HTTP process exited {server.returncode}, see {log.name}')
                try:
                    with OPENER.open(f'http://127.0.0.1:{port}/ready', timeout=1) as response:
                        if response.status == 204:
                            break
                except URLError:
                    time.sleep(0.25)
            else:
                raise RuntimeError(f'HTTP server timed out, see {log.name}')
            yield server, port
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=10)


def monitor(stop, target, container, server, jmeter):
    with target.open('w', newline='', encoding='utf-8') as out:
        writer = csv.writer(out)
        writer.writerow(('timestamp_ms', 'redis_cpu_pct', 'http_cpu_pct', 'jmeter_cpu_pct', 'host_cpu_pct'))
        http_proc = psutil.Process(server.pid) if psutil else None
        load_proc = psutil.Process(jmeter.pid) if psutil else None
        if psutil:
            http_proc.cpu_percent()
            load_proc.cpu_percent()
            psutil.cpu_percent()
        while not stop.wait(4):
            try:
                redis_cpu = command('docker', 'stats', '--no-stream', '--format',
                                    '{{.CPUPerc}}', container, timeout=7).rstrip('%')
                values = ((http_proc.cpu_percent(), load_proc.cpu_percent(), psutil.cpu_percent())
                          if psutil else ('', '', ''))
                writer.writerow((int(time.time() * 1000), redis_cpu, *values))
                out.flush()
            except (RuntimeError, subprocess.TimeoutExpired):
                continue
            except Exception as exc:
                if psutil and isinstance(exc, psutil.NoSuchProcess):
                    break
                raise


def run_jmeter(home, output, container, server, port, operation, users, threads, duration, ramp):
    jar = home / 'bin/ApacheJMeter.jar'
    args = ['java', '-Xms256m', '-Xmx512m', '-Duser.language=en', '-Duser.country=US',
            '-jar', str(jar), '-n', '-t', str(ROOT / 'counters.jmx'),
            '-j', str(output / 'jmeter.log'), '-l', str(output / 'samples.jtl'),
            '-Jhost=127.0.0.1', f'-Jport={port}', f'-Jusers={users}', f'-Jthreads={threads}',
            f'-Joperation={operation}', f'-Jramp={ramp}', f'-Jduration={duration}', '-Jseed=874211',
            '-Jhttpclient4.retrycount=0', '-Jsampleresult.timestamp.start=true',
            '-Jjmeter.save.saveservice.output_format=csv', '-Jjmeter.save.saveservice.print_field_names=true',
            '-Jjmeter.save.saveservice.response_data=false', '-Jjmeter.save.saveservice.url=false']
    write_json(output / 'jmeter-command.json', args)
    with (output / 'jmeter-console.log').open('w', encoding='utf-8') as log:
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        stop = threading.Event()
        sampler = threading.Thread(target=monitor, args=(stop, output / 'cpu.csv', container, server, process))
        sampler.start()
        try:
            if process.wait(timeout=duration + 60):
                raise RuntimeError(f'JMeter exited {process.returncode}, see {log.name}')
        finally:
            stop.set()
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            sampler.join()
    return output / 'samples.jtl'


def read_jtl(path, expected, warmup, duration):
    log = path.with_name('jmeter.log').read_text(encoding='utf-8', errors='replace')
    start = re.search(r'INFO o\.a\.j\.JMeter: [^\n]+?\(([0-9]{13})\)$', log, re.M)
    if not start:
        raise RuntimeError(f'JMeter start timestamp missing, see {path.parent}')
    start_ms = int(start[1]) + warmup * 1000
    end_ms = start_ms + (duration - warmup) * 1000
    latencies = Counter()
    attempts = successes = all_ok = all_attempts = 0
    failed_codes = Counter()
    with path.open(newline='', encoding='utf-8-sig') as raw:
        for row in csv.DictReader(raw):
            correct = row['success'] == 'true' and row['responseCode'] == expected
            all_attempts += 1
            all_ok += correct
            if not correct:
                failed_codes[row['responseCode']] += 1
            if start_ms <= int(row['timeStamp']) < end_ms:
                attempts += 1
                if correct:
                    successes += 1
                    latencies[int(row['elapsed'])] += 1
    if not successes:
        raise RuntimeError(f'No successful requests, see {path}')

    def percentile(percent):
        rank = (successes * percent + 99) // 100
        seen = 0
        for latency, count in sorted(latencies.items()):
            seen += count
            if seen >= rank:
                return latency

    return dict(all_ok=all_ok, all_attempts=all_attempts, window_start_ms=start_ms,
                window_end_ms=end_ms, window_requests=attempts, window_successes=successes,
                requests_per_sec=round(successes / (duration - warmup), 3),
                p50_ms=percentile(50), p95_ms=percentile(95), p99_ms=percentile(99),
                error_pct=round(100 * (attempts - successes) / attempts, 6),
                failed_codes=dict(failed_codes))


def baseline(users):
    return [sum(coef * i % limit for i in range(1, users + 1))
            for coef, limit in ((17, 1024), (31, 100000), (13, 256), (97, 1000000), (47, 100000))]


def key_count(mode, users):
    return users * len(NATIVE_FIELDS) if mode == 'native_string' else users


def run_load(home, output, mode, operation, users, threads, duration, ramp, warmup, smoke=False):
    output.mkdir()
    with redis_instance(output) as (container, redis_port, cli):
        fixture('seed', mode, redis_port, users)
        expected = baseline(users)
        with http_server(output, mode, redis_port, users) as (server, port):
            if smoke:
                check_counter(port, mode, cli)
                expected[1] += 1
            path = run_jmeter(home, output, container, server, port, operation, users, threads, duration, ramp)
        stats = read_jtl(path, '204' if operation == 'update' else '200', warmup, duration)
        if operation == 'update':
            expected[1] += stats['all_ok']
        observed = json.loads(fixture('sum', mode, redis_port, users))
    stats.update(mode=mode, operation=operation, threads=threads, key_count=key_count(mode, users),
                 expected_totals=expected, observed_totals=observed,
                 totals_match=observed == expected, round=output.name)
    write_json(output / 'summary.json', stats)
    if observed != expected or stats['failed_codes']:
        raise RuntimeError(f'Correctness or HTTP errors in {output.name}, see {output / "summary.json"}')
    return stats


def memory_snapshot(cli, path):
    raw = cli('INFO', 'memory')
    path.write_text(raw + '\n', encoding='utf-8')
    attrs = dict(line.split(':', 1) for line in raw.splitlines() if ':' in line)
    return {key: int(attrs[key]) for key in ('used_memory', 'used_memory_rss')}


def measure_memory(results, mode):
    output = results / ('memory-' + mode)
    output.mkdir()
    with redis_instance(output) as (container, port, cli):
        before = memory_snapshot(cli, output / 'before.txt')
        fixture('seed', mode, port, USERS)
        keys_expected = key_count(mode, USERS)
        if cli('DBSIZE') != str(keys_expected):
            raise RuntimeError('Memory fixture has unexpected number of keys')
        time.sleep(1.25)  # Give the Redis cron time to refresh the sampled RSS.
        after = memory_snapshot(cli, output / 'after.txt')
        keys = [f'ucnt:{i}' for i in range(1, USERS + 1, 1000)]
        if mode == 'native_string':
            keys = [f'{key}:{field}' for key in keys for field in NATIVE_FIELDS]
        samples = []
        # One CLI session preserves the measurement context and avoids 200 docker exec calls.
        query = ''.join(f'MEMORY USAGE {key}\nOBJECT ENCODING {key}\n' for key in keys)
        raw = subprocess.run(['docker', 'exec', '-i', container, 'redis-cli', '--raw'],
                             input=query, text=True, capture_output=True, check=True, timeout=25).stdout.splitlines()
        if len(raw) != 2 * len(keys):
            raise RuntimeError('Incomplete Redis memory samples')
        for i, key in enumerate(keys):
            samples.append((key, int(raw[2 * i]), raw[2 * i + 1]))
        with (output / 'keys.csv').open('w', newline='', encoding='utf-8') as out:
            writer = csv.writer(out)
            writer.writerow(('key', 'bytes', 'encoding'))
            writer.writerows(samples)
        if json.loads(fixture('sum', mode, port, USERS)) != baseline(USERS):
            raise RuntimeError('Memory fixture totals do not match the expected values')
    sizes = [size for _, size, _ in samples]
    stats = dict(mode=mode, keys=keys_expected, users=USERS, before=before, after=after,
                 delta=after['used_memory'] - before['used_memory'],
                 rss_delta=after['used_memory_rss'] - before['used_memory_rss'],
                 encodings=dict(Counter(encoding for _, _, encoding in samples)),
                 key_median=statistics.median(sizes), key_min=min(sizes), key_max=max(sizes))
    write_json(output / 'summary.json', stats)
    return stats


def rounds(modes=MODES, thread_counts=(16, 64)):
    for operation in ('read', 'update'):
        for threads in thread_counts:
            for repeat in (1, 2, 3):
                order = modes[::-1] if repeat == 2 else modes
                for mode in order:
                    yield operation, threads, repeat, mode


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--phase', choices=('full', 'smoke', 'memory', 'load'), default='full')
    parser.add_argument('--jmeter-home', default=str(ROOT / '.tools/apache-jmeter-5.6.3'))
    parser.add_argument('--results', type=Path)
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--comparison', choices=('hash', 'strings'), default='hash')
    args = parser.parse_args()
    output = (args.results or ROOT / 'results' / datetime.now().strftime('%Y%m%d-%H%M%S')).resolve()
    output.mkdir(parents=True, exist_ok=True)
    home = Path(args.jmeter_home).resolve()
    phases = ('smoke', 'memory', 'load') if args.phase == 'full' else (args.phase,)
    modes = STRING_MODES if args.comparison == 'strings' else MODES
    thread_counts = (64,) if args.comparison == 'strings' else (16, 64)
    print(f'Results: {output}', flush=True)
    metadata = dict(timestamp=datetime.now().astimezone().isoformat(), phases=phases,
                    modes=modes, thread_counts=thread_counts,
                    project=command('git', 'rev-parse', 'HEAD'), lua_sha256=lua_sha256(),
                    os=platform.platform(), cpu_logical=os.cpu_count(),
                    cpu=os.environ.get('PROCESSOR_IDENTIFIER', platform.processor()),
                    physical_memory_bytes=psutil.virtual_memory().total if psutil else None,
                    java=command('java', '-version'), docker=command('docker', 'version', '--format', '{{.Server.Version}}'),
                    docker_resources=command('docker', 'info', '--format', '{{.NCPU}} vCPU, {{.MemTotal}} bytes'),
                    redis_image=command('docker', 'image', 'inspect', IMAGE, '--format', '{{.Id}}'),
                    preexisting_running_containers=command('docker', 'ps', '--format', '{{.Names}} {{.Image}}'),
                    psutil=psutil.__version__ if psutil else None)
    write_json(output / 'environment.json', metadata)
    (output / 'maven.log').write_text(build(args.offline) + '\n', encoding='utf-8')
    if 'smoke' in phases or 'load' in phases:
        metadata['jmeter'] = command('java', '-jar', str(home / 'bin/ApacheJMeter.jar'), '-v')
        write_json(output / 'environment.json', metadata)
    if 'smoke' in phases:
        for mode in modes:
            for operation in ('read', 'update'):
                name = f'smoke-{mode}-{operation}'
                result = run_load(home, output / name, mode, operation, 20, 2, 6, 1, 0, smoke=True)
                print(f'{name}: {result["all_ok"]} requests, P95 {result["p95_ms"]} ms, totals verified', flush=True)
    if 'memory' in phases:
        for mode in modes:
            result = measure_memory(output, mode)
            print(f'Memory {mode}: {result["delta"]} bytes, encodings {result["encodings"]}', flush=True)
    if 'load' in phases:
        schedule = list(rounds(modes, thread_counts))
        for i, (operation, threads, repeat, mode) in enumerate(schedule, start=1):
            name = f'{i:02d}-{mode}-{operation}-{threads}-r{repeat}'
            existing = output / name / 'summary.json'
            if existing.is_file():
                saved = json.loads(existing.read_text(encoding='utf-8'))
                if saved['totals_match'] and not saved['failed_codes']:
                    print(f'Reusing verified round {name} ({i}/{len(schedule)})', flush=True)
                    continue
            if (output / name).exists():
                previous = output / f'{name}-failed-{datetime.now().strftime("%Y%m%d-%H%M%S-%f")}'
                (output / name).rename(previous)
                print(f'Preserved incomplete or failed run in {previous.name}', flush=True)
            print(f'Starting {name} ({i}/{len(schedule)})', flush=True)
            try:
                result = run_load(home, output / name, mode, operation, USERS, threads, 45, 5, 15)
            except RuntimeError as exc:
                print(f'Round {name} failed, raw outputs retained. {exc}', flush=True)
                raise
            print(f'Finished {name}: {result["requests_per_sec"]} req/s, '
                  f'P95/P99 {result["p95_ms"]}/{result["p99_ms"]} ms, totals verified', flush=True)


if __name__ == '__main__':
    main()
