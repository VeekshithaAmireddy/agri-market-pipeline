import pytest

from agri_pipeline.cleaning import to_silver
from agri_pipeline.config import QualityConfig
from agri_pipeline.quality import QualityGateError, enforce, run_quality_checks


def _silver(make_raw, rows):
    valid, quarantine = to_silver(make_raw(rows))
    return valid, quarantine


GOOD_ROWS = [
    ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None, "04/03/2019", "1200", "1400", "1300"),
    ("Andhra Pradesh", "Guntur", "Guntur APMC", "Chilli", "Teja", None, "04/03/2019", "9000", "11000", "10000"),
    ("Karnataka", "Bengaluru", "Yeshwanthpur APMC", "Tomato", "Local", None, "04/03/2019", "800", "1200", "1000"),
]


def test_clean_data_passes(make_raw):
    valid, quarantine = _silver(make_raw, GOOD_ROWS)
    report = run_quality_checks(valid, quarantine, QualityConfig(min_rows=1, min_states=1))
    assert report["passed"], report["critical_failures"]
    assert report["stats"]["valid_rows"] == 3
    assert report["stats"]["distinct_states"] == 3


def test_too_few_rows_fails_the_gate(make_raw):
    valid, quarantine = _silver(make_raw, GOOD_ROWS)
    cfg = QualityConfig(min_rows=100, min_states=1, fail_on_critical=True)
    report = run_quality_checks(valid, quarantine, cfg)
    assert not report["passed"]
    assert "row_count" in report["critical_failures"]
    with pytest.raises(QualityGateError):
        enforce(report, cfg)


def test_quarantine_rate_breach_is_a_warning_not_a_stop(make_raw):
    rows = GOOD_ROWS + [
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Maize", "Local", None, "04/03/2019", "1400", "1200", "1300"),
    ]
    valid, quarantine = _silver(make_raw, rows)
    report = run_quality_checks(
        valid, quarantine, QualityConfig(min_rows=1, min_states=1, max_quarantine_pct=1.0)
    )
    assert "quarantine_rate" in report["warnings"]
    assert report["passed"]
