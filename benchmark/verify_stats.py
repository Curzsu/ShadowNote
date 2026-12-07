"""Exercise the two modes against the actual HTTP service and Redis."""

import json
import time


def check_contract(api, mode):
    for page in (1, 50):
        api.feed(page)
    api.reset()
    zero = api.stats()
    for field in ('totalRequests', 'hotRequests', 'l1PageHits', 'l1FullHits',
                  'l2Entered', 'l2FullHits', 'dbFallbacks', 'redisCalls', 'inFlight'):
        assert zero[field] == 0, (field, zero)

    api.feed(1)
    api.feed(1)
    api.feed(50)
    observed = api.drain()
    assert observed['mode'] == mode, observed
    assert observed['totalRequests'] == 3 and observed['hotRequests'] == 2, observed
    assert observed['dbFallbacks'] == 0 and observed['inFlight'] == 0, observed
    assert observed['asyncRenewal']['dropped'] == observed['asyncRenewal']['failed'] == 0, observed
    if mode == 'TWO_LEVEL':
        assert observed['l1PageHits'] == 3 and observed['hotL1PageHits'] == 2, observed
        assert observed['l2Entered'] == observed['l2FullHits'] == 0, observed
        assert observed['l1FullHits'] == 3 and observed['redisCalls'] == 0, observed
    else:
        assert observed['l1PageHits'] == 0, observed
        assert observed['l2Entered'] == observed['l2FullHits'] == 3, observed
        assert observed['l1FullHits'] == 0 and observed['redisCalls'] == 69, observed

    # The application's existing catch-all handler maps a parameter conversion failure to 500.
    api.expect_status('/api/v1/knowposts/feed?page=bad&size=20', 500)
    assert api.stats()['totalRequests'] == 4
    api.expect_status('/benchmark/stats', 403, use_token=False)
    api.expect_status('/benchmark/stats/reset', 403, use_token=False, method='POST')
    assert api.stats()['totalRequests'] == 4


def check_renewal(api, baseline, docker_exec, output):
    expected = json.loads(baseline.read_text(encoding='utf-8'))
    actual = {page: api.feed(int(page)) for page in expected}
    assert actual == expected, 'Feed fields or item order changed'
    target = 'feed:item:' + expected['1']['items'][0]['id']
    api.reset()
    assert docker_exec('redis', 'redis-cli', 'expire', target, '30') == '1'
    # The baseline contract may have left the selected item in cooldown. Keep it live while waiting.
    seen = 0
    deadline = time.monotonic() + 7
    while time.monotonic() < deadline:
        assert api.feed(1) == expected['1']
        seen += 1
        stats = api.drain()['asyncRenewal']
        ttl = int(docker_exec('redis', 'redis-cli', 'ttl', target))
        if ttl >= 58:
            assert stats['submitted'] > 0 and stats['executed'] > 0 and stats['renewed'] > 0, stats
            (output / 'renewal-contract.json').write_text(json.dumps({
                'responsesMatchBaseline': True, 'itemKey': target, 'initialTtlSeconds': 30,
                'renewedTtlSeconds': ttl, 'requests': seen, 'asyncRenewal': stats,
            }, indent=2), encoding='utf-8')
            return
        time.sleep(0.15)
    raise AssertionError(f'Background renewal did not extend {target}, remaining TTL {ttl}')
