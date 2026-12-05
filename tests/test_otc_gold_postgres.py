"""Optional native PostgreSQL Gold parity in a dedicated disposable schema."""

from test_otc_gold import gold, profile, publish
from test_otc_postgres import migrate
from test_postgres_primary import native_settings as native_settings

__all__ = ["native_settings"]


def test_native_gold_matches_sqlite_current_and_cutoff_without_fallback(tmp_path, native_settings):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL")
    first = publish(tmp_path, a, [("XYZ", 1, 3, "PROVIDER_ID")])
    publish(tmp_path, b, [("XYZ", 2, 4, "AGGREGATED")])
    current = gold(tmp_path, [a, b])
    bound = {"as_of": first["captured_at"], "as_of_sequence": first["capture_sequence"]}
    historical = gold(tmp_path, [a, b], **bound)
    migrate(tmp_path, native_settings)
    (tmp_path / "otc.sqlite3").rename(tmp_path / "otc.recovery")
    assert gold(tmp_path, [a, b]) == current
    assert gold(tmp_path, [a, b], **bound) == historical
    publish(tmp_path, a, [("XYZ", 7, 0, "PROVIDER_ID")])
    assert gold(tmp_path, [a, b])["combined"][0]["ats_share_fraction"] == {
        "numerator": "7",
        "denominator": "9",
    }
    assert gold(tmp_path, [a, b], **bound) == historical
    assert not (tmp_path / "otc.sqlite3").exists()
