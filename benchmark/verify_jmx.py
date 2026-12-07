"""Check JMeter's business assertion against deterministic HTTP fixtures."""

import argparse
import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
from threading import Thread
from urllib.parse import parse_qs, urlsplit

from metrics import save_json
from run_bench import HERE


class Fixtures(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_GET(self):
        page = int(parse_qs(urlsplit(self.path).query)['page'][0])
        body = {'page': page, 'size': 20, 'hasMore': True,
                'items': [{'id': str(i)} for i in range(20)]}
        status = 200
        if page == 2:
            body = {'code': 400, 'message': 'business failure', 'data': body}
        elif page == 3:
            body['items'] = []
        elif page == 4:
            status = 401
            body = {'message': 'invalid token'}
        content = json.dumps(body).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, *_args):
        pass


def verify_jmx(jmeter, output):
    output = output.resolve()
    output.mkdir(parents=True)
    inputs = output / 'cases.csv'
    inputs.write_text('page,size\n1,20\n2,20\n3,20\n4,20\n', encoding='utf-8')
    jtl = output / 'cases.jtl'
    with ThreadingHTTPServer(('127.0.0.1', 0), Fixtures) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            subprocess.run([
                'java', '-jar', str(jmeter.resolve()), '-n', '-t', str(HERE / 'feed_test.jmx'),
                '-j', str(output / 'jmeter.log'), '-l', str(jtl), '-Jthreads=1', '-Jduration=6',
                f'-Jport={server.server_port}', f'-Jcsv={inputs}', '-Jsample_variables=page',
                '-Jjmeter.save.saveservice.print_field_names=true',
                '-Jjmeter.save.saveservice.assertion_results_failure_message=true',
            ], check=True, timeout=40, cwd=HERE)
        finally:
            server.shutdown()
            worker.join()
    outcomes = {}
    with jtl.open(encoding='utf-8', newline='') as stream:
        for row in csv.DictReader(stream):
            outcomes.setdefault(row['page'], set()).add((row['responseCode'], row['success']))
    expected = {'1': {('200', 'true')}, '2': {('200', 'false')}, '3': {('200', 'false')},
                '4': {('401', 'false')}}
    assert outcomes == expected, outcomes
    save_json(output / 'summary.json', {key: list(values) for key, values in outcomes.items()})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jmeter_jar', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    verify_jmx(args.jmeter_jar, args.output)
