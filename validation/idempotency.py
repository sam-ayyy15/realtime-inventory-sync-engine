"""Redis-backed idempotency check, used to dedupe Kafka retransmits.

A producer (or its retry after a network blip) can deliver the same event
more than once. Checking the idempotency key against Redis before any write
gives exactly-once write semantics without needing Kafka transactions.
"""

from redis import Redis

DEFAULT_TTL_SECONDS = 24 * 60 * 60  # covers any plausible retry window


class IdempotencyChecker:
    def __init__(self, redis_client: Redis, ttl_seconds: int = DEFAULT_TTL_SECONDS):
        self._redis = redis_client
        self._ttl_seconds = ttl_seconds

    def is_new(self, idempotency_key: str) -> bool:
        """Returns True the first time a key is seen, False on every repeat.

        Uses SET ... NX so the check-and-mark is a single atomic Redis op,
        not a race-prone GET-then-SET.
        """
        key = f"idempotency:{idempotency_key}"
        was_set = self._redis.set(key, "1", nx=True, ex=self._ttl_seconds)
        return bool(was_set)
