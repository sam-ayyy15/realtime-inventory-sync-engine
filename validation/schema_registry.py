"""Minimal Avro schema registry backed by Redis.

Confluent Schema Registry is a separate JVM service; running it alongside
Redpanda, Postgres, and Redis would blow the 6GB container memory budget on
an 8GB dev laptop. This module gives the same register/fetch-by-id/
compatibility-check semantics using the Redis instance we already run for
idempotency, with none of the extra footprint.
"""

import json
from typing import Optional

from redis import Redis

_SCHEMA_KEY = "schema-registry:schema:{schema_id}"
_LATEST_ID_KEY = "schema-registry:latest-id:{subject}"
_ID_COUNTER_KEY = "schema-registry:id-counter"


class SchemaCompatibilityError(ValueError):
    """Raised when a new schema would break backward compatibility."""


class SchemaRegistry:
    def __init__(self, redis_client: Redis):
        self._redis = redis_client

    def get_latest_schema(self, subject: str) -> Optional[dict]:
        schema_id = self._redis.get(_LATEST_ID_KEY.format(subject=subject))
        if schema_id is None:
            return None
        return self.get_schema(int(schema_id))

    def get_schema(self, schema_id: int) -> dict:
        raw = self._redis.get(_SCHEMA_KEY.format(schema_id=schema_id))
        if raw is None:
            raise KeyError(f"no schema registered with id {schema_id}")
        return json.loads(raw)

    def register_schema(self, subject: str, schema: dict) -> int:
        """Register `schema` for `subject`, enforcing backward compatibility.

        Backward-compatible means: every field the previous schema required
        still exists (any new field must carry a "default"), per the schema
        evolution rule in the project guidelines.
        """
        previous = self.get_latest_schema(subject)
        if previous is not None:
            _check_backward_compatible(previous, schema)

        schema_id = self._redis.incr(_ID_COUNTER_KEY)
        self._redis.set(_SCHEMA_KEY.format(schema_id=schema_id), json.dumps(schema))
        self._redis.set(_LATEST_ID_KEY.format(subject=subject), schema_id)
        return schema_id


def _check_backward_compatible(old_schema: dict, new_schema: dict) -> None:
    old_fields = {f["name"]: f for f in old_schema["fields"]}
    new_fields = {f["name"]: f for f in new_schema["fields"]}

    for name, field in old_fields.items():
        if name not in new_fields:
            raise SchemaCompatibilityError(
                f"field '{name}' was removed; old readers would break"
            )

    for name, field in new_fields.items():
        if name not in old_fields and "default" not in field:
            raise SchemaCompatibilityError(
                f"new field '{name}' has no default; old readers can't fill it in"
            )
