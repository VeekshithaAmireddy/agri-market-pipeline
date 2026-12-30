import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

RAW_SCHEMA = StructType(
    [
        StructField(name, StringType(), True)
        for name in [
            "state", "district", "market", "commodity", "variety", "grade",
            "arrival_date", "min_price", "max_price", "modal_price",
        ]
    ]
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("agri-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def make_raw(spark):
    """Build a raw (all-string) DataFrame the way read_raw would."""

    def _make(rows):
        return spark.createDataFrame(rows, schema=RAW_SCHEMA)

    return _make
