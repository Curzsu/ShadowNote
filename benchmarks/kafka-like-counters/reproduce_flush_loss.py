"""Force the current flush's HLEN/HINCRBY/DEL interleaving in the isolated Redis."""
import re
import textwrap

from fixtures import BASE, redis_connection


def scripts():
    source = BASE.parents[1] / (
        "zhiguang_be/src/main/java/com/tongji/counter/event/CounterAggregationConsumer.java"
    )
    java = source.read_text(encoding="utf-8-sig")
    return [textwrap.dedent(re.search(rf'{name} = """\n(.*?)"""', java, re.S)[1])
            for name in ("INCR_FIELD_LUA", "DECR_FIELD_LUA")]


def main():
    key = "like-bench:repro:empty-bucket-delete"
    snapshot = "like-bench:repro:counter"
    increment, decrement = scripts()
    with redis_connection() as flush, redis_connection() as writer:
        if flush.exists(key, snapshot):
            raise RuntimeError("Reproduction key already exists")
        try:
            assert writer.hincrby(key, "1", 1) == 1
            delta = int(flush.hget(key, "1"))
            assert flush.eval(increment, 1, snapshot, 5, 4, 1, delta) == 1
            assert flush.eval(decrement, 1, key, "1", delta) == 0
            assert flush.hlen(key) == 0
            assert writer.hincrby(key, "1", 1) == 1
            assert flush.delete(key) == 1
            assert flush.hget(key, "1") is None
            assert int.from_bytes(flush.get(snapshot)[4:8], "big") == 1
            print("2 accepted Hash increments, 1 counted in snapshot, 0 left in bucket")
        finally:
            flush.delete(key, snapshot)


if __name__ == "__main__":
    main()
