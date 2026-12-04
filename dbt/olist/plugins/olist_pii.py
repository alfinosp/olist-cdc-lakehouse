"""dbt-duckdb plugin: registers `pseudonymize(text)` on every dbt connection.

pseudonymize(x) = hex(HMAC-SHA256(key, x)). Same input and key give the same token,
so joins and distinct counts still work in Gold, but the original value cannot be
read back or brute-forced without the key.

The key comes from DBT_ENV_SECRET_PII_HASH_KEY through the profile (see profiles.yml).
It never appears in compiled SQL, manifest.json or the dbt docs artifact, which a
plain `sha256('{{ env_var(...) }}' || col)` in a model would leak; dbt also scrubs
DBT_ENV_SECRET_* values from its logs.
"""

import hashlib
import hmac

from dbt.adapters.duckdb.plugins import BasePlugin
from duckdb import DuckDBPyConnection, sqltypes

MIN_KEY_LENGTH = 16


def make_pseudonymizer(key: str):
    if len(key) < MIN_KEY_LENGTH:
        raise ValueError(
            f"PII hash key must be at least {MIN_KEY_LENGTH} characters; "
            "set DBT_ENV_SECRET_PII_HASH_KEY (see .env.example)"
        )
    key_bytes = key.encode()

    def pseudonymize(value: str | None) -> str | None:
        if value is None:
            return None
        return hmac.new(key_bytes, value.encode(), hashlib.sha256).hexdigest()

    return pseudonymize


class Plugin(BasePlugin):
    def initialize(self, plugin_config: dict):
        self.pseudonymize = make_pseudonymizer(plugin_config.get("key") or "")

    def configure_connection(self, conn: DuckDBPyConnection):
        conn.create_function(
            "pseudonymize", self.pseudonymize, [sqltypes.VARCHAR], sqltypes.VARCHAR, side_effects=False
        )
