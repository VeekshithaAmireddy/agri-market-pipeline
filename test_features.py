from agri_pipeline.cleaning import to_silver
from agri_pipeline.features import commodity_monthly, state_month_summary


def test_month_on_month_change(make_raw):
    rows = [
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None, "04/03/2019", "1000", "1200", "1100"),
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None, "04/04/2019", "1100", "1320", "1210"),
    ]
    valid, _ = to_silver(make_raw(rows))
    monthly = {r.month: r for r in commodity_monthly(valid).collect()}
    assert monthly[3].mom_pct_change is None          # first month has nothing to compare
    assert round(monthly[4].mom_pct_change, 4) == 0.1  # 1100 -> 1210
    assert monthly[4].prev_value == 1100.0


def test_state_summary_counts_markets(make_raw):
    rows = [
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None, "04/03/2019", "1000", "1200", "1100"),
        ("Telangana", "Nizamabad", "Nizamabad APMC", "Turmeric", "Finger", None, "04/03/2019", "7000", "8000", "7500"),
    ]
    valid, _ = to_silver(make_raw(rows))
    row = state_month_summary(valid).first()
    assert row.records == 2
    assert row.markets == 2
    assert row.commodities == 2
