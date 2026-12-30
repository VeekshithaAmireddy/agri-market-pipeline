import pytest

from agri_pipeline.io_utils import read_raw
from agri_pipeline.schemas import SchemaContractError


def _write(path, text):
    path.write_text(text)
    return path


def test_files_with_different_headers_are_aligned_by_name(tmp_path, spark):
    # one file has the `grade` column, the other does not
    _write(tmp_path / "a.csv",
           "state,district,market,commodity,variety,arrival_date,min_price,max_price,modal_price\n"
           "Telangana,Nalgonda,Nalgonda APMC,Paddy,Common,04/03/2019,1200,1400,1300\n")
    _write(tmp_path / "b.csv",
           "state,district,market,commodity,variety,grade,arrival_date,min_price,max_price,modal_price\n"
           "Andhra Pradesh,Guntur,Guntur APMC,Chilli,Teja,FAQ,04/03/2019,9000,11000,10000\n")

    df = read_raw(spark, str(tmp_path / "*.csv"), verbose=False)
    rows = {r.commodity: r for r in df.collect()}
    assert rows["Paddy"].modal_price == "1300"
    assert rows["Paddy"].grade is None
    assert rows["Chilli"].grade == "FAQ"
    assert rows["Chilli"].arrival_date == "04/03/2019"


def test_missing_required_column_is_reported(tmp_path, spark):
    _write(tmp_path / "bad.csv",
           "state,district,market,commodity,arrival_date,min_price,max_price\n"
           "Telangana,Nalgonda,Nalgonda APMC,Paddy,04/03/2019,1200,1400\n")
    with pytest.raises(SchemaContractError):
        read_raw(spark, str(tmp_path / "*.csv"), verbose=False)
