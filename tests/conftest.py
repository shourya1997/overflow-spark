import pytest

from orderflow.generate import GenConfig, seller_rates
from orderflow.quality import Rules
from orderflow.session import get_spark


@pytest.fixture(scope="session")
def spark():
    # A few thousand rows: more shuffle partitions would only add tiny tasks and files.
    session = get_spark(
        "orderflow-tests", cores=2, memory="2g", extra={"spark.sql.shuffle.partitions": "2"}
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def rules():
    return Rules.load("conf/rules.yaml")


@pytest.fixture(scope="session")
def cfg():
    return GenConfig(rows_per_batch=3000, sellers=50)


@pytest.fixture(scope="session")
def rates(spark, cfg):
    return seller_rates(spark, cfg).cache()
