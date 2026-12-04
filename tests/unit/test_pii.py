import hashlib
import hmac

import duckdb
import pytest
from olist_pii import MIN_KEY_LENGTH, Plugin, make_pseudonymizer

KEY = "k" * MIN_KEY_LENGTH


def test_is_hmac_sha256_hex():
    expected = hmac.new(KEY.encode(), b"person-1", hashlib.sha256).hexdigest()
    assert make_pseudonymizer(KEY)("person-1") == expected


def test_same_input_same_token_different_key_different_token():
    a, b = make_pseudonymizer(KEY), make_pseudonymizer(KEY + "x")
    assert a("person-1") == a("person-1")
    assert a("person-1") != a("person-2")
    assert a("person-1") != b("person-1")


def test_null_stays_null():
    assert make_pseudonymizer(KEY)(None) is None


@pytest.mark.parametrize("key", ["", "short"])
def test_missing_or_short_key_fails_loudly(key):
    with pytest.raises(ValueError, match="DBT_ENV_SECRET_PII_HASH_KEY"):
        make_pseudonymizer(key)


def test_registers_udf_on_duckdb_connection():
    plugin = Plugin(name="olist_pii", plugin_config={"key": KEY})
    conn = duckdb.connect()
    plugin.configure_connection(conn)
    token, empty = conn.sql("select pseudonymize('person-1'), pseudonymize(null)").fetchone()
    assert token == make_pseudonymizer(KEY)("person-1")
    assert empty is None
