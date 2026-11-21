import json
from typing import Optional

import redis
from .config import REDIS_URL


def ensure_group(r: redis.Redis, stream: str, group: str, start_id: str = "0") -> None:
    """Create a consumer group (and the stream); no-op if it already exists."""
    try:
        r.xgroup_create(stream, group, id=start_id, mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def load_json_or_none(r: redis.Redis, key: str) -> Optional[dict]:
    """GET key and parse a JSON object; None if missing, invalid or not a dict."""
    raw = r.get(key)
    if not raw:
        return None
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def load_json_dict(r: redis.Redis, key: str) -> dict:
    """Like load_json_or_none, but {} instead of None."""
    return load_json_or_none(r, key) or {}


class RedisStore:
    def __init__(self):
        self.r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

    def xadd(self, stream: str, payload: dict, maxlen: int):
        # approx trim for speed
        self.r.xadd(stream, payload, maxlen=maxlen, approximate=True)

    def set_latest(self, key: str, value: str, ex_sec: int = 3600):
        self.r.set(key, value, ex=ex_sec)

    def hset_meta(self, key: str, mapping: dict):
        self.r.hset(key, mapping=mapping)

    def hgetall(self, key: str) -> dict:
        return self.r.hgetall(key)

    def ensure_group(self, stream: str, group: str):
        ensure_group(self.r, stream, group, start_id="0-0")

    def xreadgroup(self, group: str, name: str, streams: dict, count: int = 1000, block_ms: int = 2000):
        return self.r.xreadgroup(group, name, streams, count=count, block=block_ms)

    def xack(self, stream: str, group: str, msg_id: str):
        self.r.xack(stream, group, msg_id)
