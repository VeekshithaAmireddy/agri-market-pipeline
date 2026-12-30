from datetime import date

from agri_pipeline.cleaning import to_silver


def test_parses_prices_and_dates(make_raw):
    raw = make_raw(
        [("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy(Dhan)(Common)", "Common", None,
          "04/03/2019", "1,200", "1,400", "1300")]
    )
    valid, quarantine = to_silver(raw)
    assert quarantine.count() == 0
    row = valid.first()
    assert row.arrival_date == date(2019, 3, 4)
    assert row.modal_price == 1300.0
    assert row.min_price == 1200.0
    assert row.year == 2019 and row.month == 3
    assert row.commodity_key == "paddy(dhan)(common)"


def test_accepts_several_date_formats(make_raw):
    rows = [
        ("A", "D", "M", "Potato", "Local", None, "04-03-2019", "100", "200", "150"),
        ("A", "D", "M", "Onion", "Local", None, "2019-03-04", "100", "200", "150"),
        ("A", "D", "M", "Tomato", "Local", None, "04 Mar 2019", "100", "200", "150"),
    ]
    valid, quarantine = to_silver(make_raw(rows))
    assert quarantine.count() == 0
    assert {r.arrival_date for r in valid.collect()} == {date(2019, 3, 4)}


def test_invalid_rows_are_quarantined_with_reasons(make_raw):
    rows = [
        # good
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None,
         "04/03/2019", "1200", "1400", "1300"),
        # max below min
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Maize", "Local", None,
         "04/03/2019", "1400", "1200", "1300"),
        # modal outside the range
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Chilli", "Local", None,
         "04/03/2019", "1000", "1200", "1500"),
        # blank commodity
        ("Telangana", "Nalgonda", "Nalgonda APMC", "", "Local", None,
         "04/03/2019", "1000", "1200", "1100"),
        # impossible date
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Rice", "Local", None,
         "31/02/2019", "1000", "1200", "1100"),
        # unparseable price
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Wheat", "Local", None,
         "04/03/2019", "abc", "1200", "1100"),
    ]
    valid, quarantine = to_silver(make_raw(rows))
    assert valid.count() == 1
    flagged = {r.commodity: r.dq_flags for r in quarantine.collect()}
    assert set(flagged["Maize"]) == {"max_below_min", "modal_outside_range"}
    assert flagged["Chilli"] == ["modal_outside_range"]
    assert flagged[""] == ["missing_commodity"]
    assert flagged["Rice"] == ["unparseable_date"]
    assert flagged["Wheat"] == ["missing_price"]


def test_duplicate_market_day_keeps_one_row(make_raw):
    rows = [
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None,
         "04/03/2019", "1200", "1400", "1300"),
        ("Telangana", "Nalgonda", "Nalgonda APMC", "Paddy", "Common", None,
         "04/03/2019", "1200", "1400", "1300"),
    ]
    valid, _ = to_silver(make_raw(rows))
    assert valid.count() == 1


def test_spread_columns_are_derived(make_raw):
    rows = [("A", "D", "M", "Potato", "Local", None, "04/03/2019", "100", "150", "125")]
    row = to_silver(make_raw(rows))[0].first()
    assert row.price_spread == 50.0
    assert row.spread_pct == 0.4
