"""Create test-only accounts and read the counter's actual Redis representation."""
import csv
import json
import secrets
import sys
import urllib.request
from pathlib import Path

import bcrypt
import pymysql

BASE = Path(__file__).resolve().parent
WORK = BASE / ".work"
sys.path.insert(0, str(WORK / "deps"))
import redis

HTTP = "http://127.0.0.1:18089"
AUTHOR = 900001
NOTE_FIRST = 710001
NOTE_LAST = 710060
JWT_FILE = WORK / "users.csv"
SHARDS = range(4)


def redis_connection():
    return redis.Redis(host="127.0.0.1", port=16389, socket_timeout=3)


def uid_for(index):
    return (index % 4) * 32768 + index // 4 + 1


def prepare_accounts(count=20000, baseline=False):
    uids = [uid_for(i) for i in range(count)]
    login_uids = [AUTHOR, *uids] if baseline else [AUTHOR]
    password = secrets.token_urlsafe(24)
    password_hash = bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()
    with pymysql.connect(host="127.0.0.1", port=13389, user="root",
                         password="like-bench-local", database="zhiguang",
                         connect_timeout=5, autocommit=True) as db:
        with db.cursor() as cursor:
            cursor.executemany("INSERT IGNORE INTO users (id,nickname) VALUES (%s,%s)",
                               [(uid, f"bench-{uid}") for uid in [AUTHOR, *uids]])
            cursor.executemany("UPDATE users SET email=%s,password_hash=%s WHERE id=%s",
                               [(email(uid), password_hash, uid) for uid in login_uids])
            cursor.executemany(
                "INSERT IGNORE INTO know_posts (id,title,creator_id,status,publish_time) "
                "VALUES (%s,%s,%s,'published',NOW())",
                [(note, f"like-bench-{note}", AUTHOR) for note in range(NOTE_FIRST, NOTE_LAST + 1)])
            cursor.execute("SELECT COUNT(*) FROM know_posts WHERE id BETWEEN %s AND %s AND creator_id=%s",
                           (NOTE_FIRST, NOTE_LAST, AUTHOR))
            assert cursor.fetchone()[0] == NOTE_LAST - NOTE_FIRST + 1
    if baseline:
        tokens = [login(uid, password) for uid in uids]
    else:
        author_token = login(AUTHOR, password)
        tokens = []
        for index in range(0, len(uids), 500):
            batch = uids[index:index + 500]
            tokens.extend(api("/internal/like-benchmark/tokens", author_token,
                              json.dumps(batch).encode()))
        assert len(tokens) == len(uids)
    with JWT_FILE.open("w", newline="", encoding="ascii") as out:
        csv.writer(out).writerows(zip(uids, tokens))


def email(uid):
    return f"bench-{uid}@localhost.test"


def login(uid, password):
    body = json.dumps({"identifierType": "EMAIL", "identifier": email(uid), "password": password})
    return api("/api/v1/auth/login", None, body.encode())["token"]["accessToken"]


def test_tokens(count):
    with JWT_FILE.open(newline="", encoding="ascii") as source:
        reader = csv.reader(source)
        return [next(reader)[1] for _ in range(count)]


def bitmap_key(note, shard):
    return f"bm:like:knowpost:{note}:{shard}"


def snapshot_key(note):
    return f"cnt:v1:knowpost:{note}"


def hash_key(note):
    return f"agg:v1:knowpost:{note}"


def set_initial(redis_client, note):
    with redis_client.pipeline() as pipe:
        pipe.delete(hash_key(note), *(bitmap_key(note, chunk) for chunk in SHARDS))
        pipe.set(snapshot_key(note), bytes(20))
        pipe.delete(f"ucnt:{AUTHOR}")
        pipe.execute()
    assert read_counter(redis_client, note, bitmap=True) == (0, 0, 0)


def read_counter(redis_client, note, bitmap=False):
    with redis_client.pipeline(transaction=False) as pipe:
        pipe.get(snapshot_key(note))
        pipe.hget(hash_key(note), "1")
        if bitmap:
            for chunk in SHARDS:
                pipe.bitcount(bitmap_key(note, chunk))
        raw, pending, *shards = pipe.execute()
    if raw is None or len(raw) != 20:
        raise ValueError(f"Missing or malformed snapshot for note {note}")
    return int.from_bytes(raw[4:8], "big"), int(pending or 0), sum(shards) if bitmap else None


def api(path, token, body=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(HTTP + path, body, headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def like(note, token, operation="like"):
    body = json.dumps({"entityType": "knowpost", "entityId": str(note)}).encode()
    return api(f"/api/v1/action/{operation}", token, body)


def metrics(note, token):
    return api(f"/internal/like-benchmark/{note}", token)
