"""Run the isolated Timeline Feed comparison with the same JAR and CSV."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import subprocess
from threading import Event, Thread
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

from metrics import eligible, read_jtl, save_json, select_threads, summarize, warmup_status
from verify_stats import check_contract

try:
    import psutil
except ImportError:
    psutil = None

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
JAR = ROOT / 'zhiguang_be/target/zhiguang-1.0-SNAPSHOT.jar'
SHANGHAI = timezone(timedelta(hours=8))
MODES = ('REDIS_ONLY', 'TWO_LEVEL')


def run(command, env=None, timeout=180):
    return subprocess.run([str(arg) for arg in command], cwd=ROOT, env=env, check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                          encoding='utf-8', errors='replace', timeout=timeout).stdout.strip()


def now_ms():
    return time.time_ns() // 1_000_000


class FeedApi:
    def __init__(self, port, token):
        self.base = f'http://127.0.0.1:{port}'
        self.token = token
        self.opener = build_opener(ProxyHandler({}))

    def request(self, path, use_token=True, method='GET'):
        headers = {'X-Benchmark-Token': self.token} if use_token else {}
        return self.opener.open(Request(self.base + path, headers=headers, method=method), timeout=10)

    def get(self, path, use_token=True, method='GET'):
        with self.request(path, use_token, method) as response:
            return json.load(response)

    def expect_status(self, path, status, use_token=True, method='GET'):
        try:
            with self.request(path, use_token, method) as response:
                actual = response.status
        except HTTPError as error:
            actual = error.code
        if actual != status:
            raise ValueError(f'{path} returned {actual}, expected {status}')

    def stats(self):
        return self.get('/benchmark/stats')

    def drain(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            stats = self.stats()
            if stats['inFlight'] == 0 and stats.get('asyncRenewal', {}).get('pending', 0) == 0:
                return stats
            time.sleep(0.1)
        raise TimeoutError('Feed or its renewal worker still has in-flight work')

    def reset(self):
        self.drain()
        stats = self.get('/benchmark/stats/reset', method='POST')
        if stats['totalRequests'] != 0 or stats['inFlight'] != 0:
            raise RuntimeError(f'Unclean stats reset: {stats}')
        return stats

    def feed(self, page):
        body = self.get(f'/api/v1/knowposts/feed?page={page}&size=20', use_token=False)
        top_id = 910000000000005000 - (page - 1) * 20
        expected_ids = {str(item_id) for item_id in range(top_id - 19, top_id + 1)}
        actual_ids = {item['id'] for item in body['items']}
        if (body['page'] != page or body['size'] != 20 or body['hasMore'] is not True
                or len(body['items']) != 20 or actual_ids != expected_ids):
            raise ValueError(f'Invalid seeded Feed page {page}')
        return body

    def seed_cache(self):
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(self.feed, range(1, 51)))

    def await_ready(self, mode):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                stats = self.stats()
                if stats['mode'] != mode:
                    raise ValueError(f'Expected {mode}, got {stats["mode"]}')
                self.get('/actuator/health', use_token=False)
                self.feed(1)
                return
            except (URLError, ConnectionError, TimeoutError):
                time.sleep(1)
        raise TimeoutError('App did not become ready')


class Bench:
    def __init__(self, args):
        self.args = args
        self.jmeter = (args.jmeter_home / 'bin' / 'ApacheJMeter.jar').resolve()
        self.dir = args.results.resolve()
        self.compose = ['docker', 'compose', '-f', HERE / 'compose.yml', '-p', args.project]
        self.env = dict(os.environ, BENCHMARK_STATS_TOKEN=secrets.token_urlsafe(24), FEED_PORT=str(args.port))
        self.api = FeedApi(args.port, self.env['BENCHMARK_STATS_TOKEN'])
        self.mode = None
        self.ids = {}

    def docker_exec(self, service, *args):
        return run(['docker', 'exec', self.ids[service], *args], env=self.env, timeout=30)

    def start_dependencies(self):
        run([*self.compose, 'up', '-d', '--wait', 'mysql', 'redis'], env=self.env)
        for service in ('mysql', 'redis'):
            self.ids[service] = run([*self.compose, 'ps', '-q', service], env=self.env)
        mysql = self.docker_exec(
            'mysql', 'sh', '-ec',
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -D zhiguang -Nse '
            '"SELECT COUNT(*) FROM know_posts WHERE status = \'published\' AND visible = \'public\'; SELECT VERSION();"'
        ).splitlines()
        if mysql[0] != '5000' or self.docker_exec('redis', 'redis-cli', 'ping') != 'PONG':
            raise ValueError('Isolated fixtures or Redis readiness check failed')
        images = {
            service: run(['docker', 'inspect', '--format', '{{.Config.Image}} {{.Image}}', cid], env=self.env)
            for service, cid in self.ids.items()
        }
        meta = {
            'at': datetime.now(SHANGHAI).isoformat(timespec='seconds'),
            'project': self.args.project,
            'host': platform.platform(),
            'hostCpu': platform.processor(),
            'hostLogicalCpu': os.cpu_count(),
            'hostMemoryBytes': psutil.virtual_memory().total if psutil else None,
            'docker': json.loads(run(['docker', 'info', '--format',
                                      '{"cpus":{{.NCPU}},"memoryBytes":{{.MemTotal}},'
                                      '"version":{{json .ServerVersion}},"kernel":{{json .KernelVersion}}}'],
                                     env=self.env)),
            'gitHead': run(['git', 'rev-parse', 'HEAD']),
            'jarSha256': sha256(JAR.read_bytes()).hexdigest(),
            'csvSha256': sha256((HERE / 'feed_params.csv').read_bytes()).hexdigest(),
            'jmxSha256': sha256((HERE / 'feed_test.jmx').read_bytes()).hexdigest(),
            'jmeter': self.jmeter.parent.parent.name,
            'jmeterJava': run([self.args.java, '-Xinternalversion']),
            'dbRows': int(mysql[0]), 'mysqlVersion': mysql[1],
            'redisVersion': self.docker_exec('redis', 'redis-server', '--version'),
            'images': images,
            'warmupSecondsPerAttempt': self.args.warmup,
            'formalSeconds': self.args.duration,
            'threads': self.args.threads,
            'appCpuset': self.env.get('FEED_APP_CPUSET', ''),
            'dataCpuset': self.env.get('FEED_DATA_CPUSET', ''),
            'port': self.args.port,
        }
        if self.args.resume_steady or self.args.resume_upper:
            original = json.loads((self.dir / 'environment.json').read_text(encoding='utf-8'))
            keys = ('project', 'host', 'docker', 'jarSha256', 'csvSha256', 'jmxSha256', 'mysqlVersion',
                    'redisVersion', 'jmeterJava', 'formalSeconds', 'threads', 'appCpuset', 'dataCpuset', 'port')
            changed = [key for key in keys if original[key] != meta[key]]
            if changed:
                raise ValueError(f'Original and continuation environments differ: {changed}')
            environment_file = 'upper-environment.json' if self.args.resume_upper else 'continuation-environment.json'
            save_json(self.dir / environment_file, meta)
        else:
            save_json(self.dir / 'environment.json', meta)

    def start_app(self, mode, path):
        if self.mode != mode:
            self.env['BENCHMARK_CACHE_MODE'] = mode
            run([*self.compose, 'up', '-d', '--no-deps', '--force-recreate', 'app'], env=self.env)
            self.ids['app'] = run([*self.compose, 'ps', '-q', 'app'], env=self.env)
            try:
                self.api.await_ready(mode)
            finally:
                log = subprocess.run(['docker', 'logs', self.ids['app']], capture_output=True,
                                     encoding='utf-8', errors='replace', env=self.env)
                (path / 'app-startup.log').write_text(log.stdout + log.stderr, encoding='utf-8')
            self.mode = mode
        config = json.loads(run(['docker', 'inspect', '--format', '{{json .HostConfig}}',
                                 self.ids['app']], env=self.env))
        values = self.docker_exec('app', 'sh', '-ec',
                                  'cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max '
                                  '/sys/fs/cgroup/memory.swap.max /sys/fs/cgroup/cpuset.cpus.effective').splitlines()
        quota, period = map(int, values[0].split())
        cmdline = self.docker_exec('app', 'sh', '-ec', "tr '\\000' ' ' < /proc/1/cmdline")
        version = self.docker_exec('app', 'java', '-Xinternalversion')
        observed = {
            'image': run(['docker', 'inspect', '--format', '{{.Config.Image}} {{.Image}}',
                          self.ids['app']], env=self.env),
            'dockerNanoCpus': config['NanoCpus'], 'dockerMemoryBytes': config['Memory'],
            'dockerMemorySwapBytes': config['MemorySwap'], 'dockerCpuset': config['CpusetCpus'],
            'cpuMax': values[0], 'memoryMax': int(values[1]), 'swapMax': int(values[2]),
            'cpusetCpusEffective': values[3], 'java': version, 'cmdline': cmdline,
        }
        save_json(path / 'limits.json', observed)
        limit = 8 * 1024**3
        cpus = [part.split('-') for part in values[3].split(',')]
        cpu_count = sum(int(bounds[-1]) - int(bounds[0]) + 1 for bounds in cpus)
        if (config['NanoCpus'] != 4_000_000_000 or config['Memory'] != limit or quota != period * 4
                or cpu_count < 4 or int(values[1]) != limit or int(values[2]) != 0 or ' -Xmx4g ' not in cmdline):
            raise ValueError(f'4C8G limit not applied: {observed}')

    def commandstats(self):
        result = {}
        for line in self.docker_exec('redis', 'redis-cli', 'info', 'commandstats').splitlines():
            if line.startswith('cmdstat_'):
                name, raw = line[8:].split(':', 1)
                fields = dict(item.split('=', 1) for item in raw.split(','))
                if name != 'info':
                    result[name] = {field: int(fields[field]) for field in ('calls', 'usec')}
        return result

    def cgroup_cpu(self):
        raw = self.docker_exec('app', 'cat', '/sys/fs/cgroup/cpu.stat')
        return {name: int(value) for name, value in (line.split() for line in raw.splitlines())}

    def jmeter_run(self, path, threads, duration, prefix):
        jtl = path / f'{prefix}.jtl'
        command = [
            self.args.java, '-Xms512m', '-Xmx2g', '-jar', self.jmeter,
            '-n', '-t', HERE / 'feed_test.jmx', '-l', jtl, '-j', path / f'{prefix}.jmeter.log',
            f'-Jthreads={threads}', f'-Jduration={duration}', f'-Jport={self.args.port}',
            f'-Jcsv={HERE / "feed_params.csv"}', '-Jsample_variables=page,size,feedTiming',
            '-Jsampleresult.timestamp.start=true', '-Jjmeter.save.saveservice.timestamp_format=ms',
            '-Jjmeter.save.saveservice.output_format=csv', '-Jjmeter.save.saveservice.print_field_names=true',
            '-Jjmeter.save.saveservice.assertion_results_failure_message=true',
            '-Jhttpclient4.retrycount=0', '-Jhttpclient.reset_state_on_thread_group_iteration=false',
            '-Jjmeterengine.force.system.exit=true',
        ]
        with (path / f'{prefix}.stdout.log').open('w', encoding='utf-8') as output:
            driver = []
            with subprocess.Popen([str(arg) for arg in command], cwd=HERE, stdout=output,
                                  stderr=subprocess.STDOUT) as proc:
                started = time.monotonic()
                monitor = psutil.Process(proc.pid) if psutil else None
                if monitor:
                    monitor.cpu_percent()
                    psutil.cpu_percent()
                try:
                    while proc.poll() is None:
                        if time.monotonic() - started > duration + 60:
                            raise TimeoutError(f'JMeter timed out, see {path}')
                        time.sleep(1)
                        if monitor and proc.poll() is None:
                            driver.append({'atMs': now_ms(), 'jmeterCpuPct': monitor.cpu_percent(),
                                           'hostCpuPct': psutil.cpu_percent()})
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait()
                if proc.returncode != 0:
                    raise RuntimeError(f'JMeter exited with {proc.returncode}, see {path}')
            if prefix == 'samples':
                save_json(path / 'driver.json', driver)
        return jtl

    def warm(self, path, threads):
        attempts = []
        for attempt in range(1, self.args.warmup_attempts + 1):
            signal = Event()
            points = []

            def collect():
                while not signal.is_set():
                    points.append({'atMs': now_ms(), 'stats': self.api.stats()})
                    signal.wait(2)

            worker = Thread(target=collect, daemon=True)
            worker.start()
            try:
                jtl = self.jmeter_run(path, threads, self.args.warmup, f'warmup-{attempt}')
            finally:
                signal.set()
                worker.join()
            points.append({'atMs': now_ms(), 'stats': self.api.drain()})
            save_json(path / f'warmup-{attempt}.stats.json', points)
            status = warmup_status(read_jtl(jtl), points, self.args.warmup)
            attempts.append(status)
            save_json(path / 'warmup.json', attempts)
            if status['stable']:
                return True
        return False

    def measure(self, path, threads):
        redis_before = self.commandstats()
        cgroup_before = self.cgroup_cpu()
        reset = self.api.reset()
        save_json(path / 'reset.json', reset)
        with (path / 'jstat-gcutil.txt').open('w', encoding='utf-8') as jstat_output, \
                (path / 'cpu.jsonl').open('w', encoding='utf-8') as cpu_output:
            jstat = subprocess.Popen(['docker', 'exec', self.ids['app'], 'jstat', '-gcutil', '-t', '1', '1000',
                                      str(self.args.duration + 15)], stdout=jstat_output, stderr=subprocess.STDOUT,
                                     env=self.env)
            cpu = subprocess.Popen(['docker', 'stats', '--format', '{{json .}}', *self.ids.values()],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=self.env,
                                   encoding='utf-8', errors='replace')

            def collect_cpu():
                decoder = json.JSONDecoder()
                for line in cpu.stdout:
                    clean = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', line).strip()
                    while clean.startswith('{'):
                        data, consumed = decoder.raw_decode(clean)
                        data['atMs'] = now_ms()
                        cpu_output.write(json.dumps(data) + '\n')
                        clean = clean[consumed:].lstrip()

            worker = Thread(target=collect_cpu, daemon=True)
            worker.start()
            try:
                self.jmeter_run(path, threads, self.args.duration, 'samples')
                save_json(path / 'stats.json', self.api.drain())
                redis_after = self.commandstats()
                cgroup_after = self.cgroup_cpu()
            finally:
                for proc in (cpu, jstat):
                    proc.terminate()
                    proc.wait(timeout=10)
                worker.join(timeout=10)
            (path / 'cpu-stderr.txt').write_text(cpu.stderr.read(), encoding='utf-8')
        if 'YGCT' not in (path / 'jstat-gcutil.txt').read_text(encoding='utf-8', errors='replace'):
            raise RuntimeError(f'No jstat -gcutil samples in {path}')
        (path / 'gc.log').write_text(self.docker_exec('app', 'cat', '/tmp/feed-gc.log') + '\n', encoding='utf-8')
        save_json(path / 'redis-delta.json', {
            cmd: {field: value - redis_before.get(cmd, {}).get(field, 0) for field, value in fields.items()}
            for cmd, fields in redis_after.items()
        })
        save_json(path / 'quota-delta.json', {
            field: value - cgroup_before.get(field, 0) for field, value in cgroup_after.items()
        })
        return summarize(path, self.args.duration)

    def trial(self, phase, mode, threads, repeat=0, attempt=0):
        suffix = f'-attempt{attempt}' if attempt else ''
        run_id = f'{phase}-{repeat:02d}-{mode}-{threads}{suffix}'
        path = self.dir / run_id
        path.mkdir()
        print(f'{datetime.now(SHANGHAI):%H:%M:%S} starting {run_id}', flush=True)
        self.start_app(mode, path)
        self.api.seed_cache()
        steady = self.warm(path, threads)
        stats = self.measure(path, threads)
        stats.update({'mode': mode, 'threads': threads, 'repeat': repeat, 'phase': phase, 'dir': run_id,
                      'warmupStable': steady})
        save_json(path / 'summary.json', stats)
        print(f'{datetime.now(SHANGHAI):%H:%M:%S} {run_id} {stats["effectiveQps"]:.1f} QPS '
              f'P99={stats["p99Ms"]} ms, errors={stats["errorsAll"]}, warmupStable={steady}', flush=True)
        return stats

    def resume_steady(self):
        output = self.dir / 'trials.json'
        trials = json.loads(output.read_text(encoding='utf-8'))
        ladder = [t for t in trials if t['phase'] == 'ladder']
        if len(ladder) != 2 * len(self.args.threads):
            raise ValueError('A complete recorded ladder is required to continue steady-state testing')
        selection = select_threads(ladder)
        knee = selection['knees'][0] if selection['knees'] else None
        zero_error = {
            n for n in self.args.threads
            if all(any(t['mode'] == mode and t['threads'] == n and t['errorsAll'] == 0
                       and t['statsMatchJtl'] and t['windowComplete'] for t in ladder) for mode in MODES)
        }
        candidates = zero_error & ({knee['left'], knee['right']} if knee else set(self.args.threads))
        if not candidates:
            raise ValueError('No common zero-error tier at the measured knee to confirm')
        threads = min(candidates) if knee else max(candidates)
        selection.update({'threads': threads, 'kind': 'recheck-knee',
                          'zeroErrorThreads': sorted(zero_error), 'continuationWarmupSeconds': self.args.warmup})
        save_json(self.dir / 'selection.json', selection)

        for t in trials:
            if t['phase'] == 'steady' and not t['dir'].startswith('recheck-'):
                t['phase'] = 'exploratory'
        for repeat, order in enumerate((MODES, MODES[::-1], MODES), start=1):
            for mode in order:
                if any(t['phase'] == 'steady' and t['mode'] == mode and t['repeat'] == repeat for t in trials):
                    continue
                for attempt in range(1, 4):
                    if (self.dir / f'recheck-{repeat:02d}-{mode}-{threads}-attempt{attempt}').exists():
                        continue
                    self.mode = None
                    t = self.trial('recheck', mode, threads, repeat, attempt)
                    t['phase'] = 'steady' if eligible(t) else 'rejected-steady'
                    save_json(self.dir / t['dir'] / 'summary.json', t)
                    trials.append(t)
                    save_json(output, trials)
                    if eligible(t):
                        break
        from report import write_report
        write_report(self.dir)

    def execute(self):
        self.start_dependencies()
        if self.args.resume_steady:
            self.resume_steady()
            return
        if self.args.resume_upper:
            from opt_run import execute_upper
            execute_upper(self)
            return
        if self.args.smoke:
            for mode in MODES:
                path = self.dir / mode
                path.mkdir()
                self.start_app(mode, path)
                check_contract(self.api, mode)
                if self.args.baseline_feed:
                    from verify_stats import check_renewal
                    check_renewal(self.api, self.args.baseline_feed, self.docker_exec, path)
                self.api.seed_cache()
                steady = self.warm(path, 5)
                stats = self.measure(path, 5)
                save_json(path / 'summary.json', stats)
                assert stats['errorsAll'] == 0 and stats['statsMatchJtl'], stats
                assert stats['sampledSources'] and all(name in stats['cpu'] for name in ('app', 'redis', 'mysql')), stats
                print(f'{mode} smoke OK, warmupStable={steady}, {stats["valid"]} valid samples', flush=True)
            return
        from opt_run import execute_optimized
        execute_optimized(self)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jmeter-home', type=Path,
                        default=os.environ.get('JMETER_HOME') or ROOT / 'benchmarks/redis-counters/.tools/apache-jmeter-5.6.3')
    parser.add_argument('--java', default='java')
    parser.add_argument('--maven', default=shutil.which('mvn') or shutil.which('mvn.cmd') or 'mvn')
    parser.add_argument('--project', default='zhiguang-feed-4c8g')
    parser.add_argument('--port', type=int, default=18089)
    parser.add_argument('--threads', nargs='+', type=int, default=[50, 100, 150, 200])
    parser.add_argument('--warmup', type=int, default=60)
    parser.add_argument('--warmup-attempts', type=int, default=3)
    parser.add_argument('--duration', type=int, default=60)
    parser.add_argument('--smoke', action='store_true')
    parser.add_argument('--baseline-feed', type=Path)
    parser.add_argument('--resume-steady', action='store_true')
    parser.add_argument('--resume-upper', action='store_true')
    parser.add_argument('--skip-build', action='store_true')
    parser.add_argument('--keep-running', action='store_true')
    parser.add_argument('--results', type=Path, default=None)
    args = parser.parse_args()
    if (args.warmup < 6 or args.duration < 6 or args.warmup_attempts < 1
            or min(args.threads) < 1 or sorted(set(args.threads)) != args.threads
            or not re.fullmatch(r'zhiguang-feed-[a-z0-9][a-z0-9-]*', args.project)):
        parser.error('Use ascending distinct positive threads, durations >= 6s, and a dedicated zhiguang-feed-* project')
    if not args.results:
        args.results = HERE / 'results' / datetime.now(SHANGHAI).strftime('%Y%m%d-%H%M%S')
    elif not args.results.resolve().is_relative_to(HERE):
        parser.error('Keep the result directory under benchmark/')
    if args.resume_steady and (args.smoke or args.warmup < 45 or not (args.results / 'trials.json').is_file()):
        parser.error('--resume-steady needs recorded --results, --warmup >= 45, and excludes --smoke')
    if args.resume_steady:
        recorded = json.loads((args.results / 'trials.json').read_text(encoding='utf-8'))
        if any(t.get('asyncRenewal') is not None for t in recorded):
            parser.error('--resume-steady is for historical results without asynchronous renewal')
    if args.resume_upper and (args.resume_steady or args.smoke or not (args.results / 'selection.json').is_file()
                             or not (args.results / 'trials.json').is_file()):
        parser.error('--resume-upper requires an existing optimized result directory and excludes other modes')
    if args.resume_upper:
        recorded = json.loads((args.results / 'trials.json').read_text(encoding='utf-8'))
        if not recorded or any(t.get('asyncRenewal') is None for t in recorded):
            parser.error('--resume-upper is for optimized results with asynchronous renewal')
    return args


def main():
    args = parse_args()
    bench = Bench(args)
    if not bench.jmeter.is_file():
        raise FileNotFoundError(f'Point --jmeter-home at JMeter 5.6.3 or set JMETER_HOME: {bench.jmeter}')
    bench.dir.mkdir(parents=True, exist_ok=args.resume_steady or args.resume_upper)
    if not args.skip_build:
        try:
            output = run([args.maven, '-B', '-ntp', '-s', ROOT / 'zhiguang_be/docker/maven-settings.xml',
                          '-f', ROOT / 'zhiguang_be/pom.xml', '-DskipTests', 'package'], timeout=600)
        except subprocess.CalledProcessError as error:
            (bench.dir / 'build.log').write_text(error.stdout + error.stderr, encoding='utf-8')
            raise
        (bench.dir / 'build.log').write_text(output + '\n', encoding='utf-8')
    if not JAR.is_file():
        raise FileNotFoundError(JAR)
    try:
        bench.execute()
    finally:
        if not args.keep_running:
            run([*bench.compose, 'stop', 'app', 'mysql', 'redis'], env=bench.env)


if __name__ == '__main__':
    main()
