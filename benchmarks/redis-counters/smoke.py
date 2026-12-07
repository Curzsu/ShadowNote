import json
from urllib.request import Request, urlopen


def check_counter(port, mode, redis_cli):
    url = f"http://127.0.0.1:{port}/counters/1"
    with urlopen(url, timeout=5) as response:
        assert response.status == 200
        assert json.load(response) == [17, 31, 13, 97, 47]
    with urlopen(Request(f"{url}/followers/increment", method="POST"), timeout=5) as response:
        assert response.status == 204
    with urlopen(url, timeout=5) as response:
        assert json.load(response) == [17, 32, 13, 97, 47]
    if mode == "packed":
        assert redis_cli("STRLEN", "ucnt:1") == "20"
    elif mode == "native_string":
        assert redis_cli("GET", "ucnt:1:followers") == "32"
        assert redis_cli("OBJECT", "ENCODING", "ucnt:1:followers") == "int"
    else:
        assert redis_cli("HLEN", "ucnt:1") == "5"
