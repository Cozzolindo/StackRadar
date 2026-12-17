import shutil

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    if not shutil.which("java"):
        pytest.skip("Java 17+ is required for Spark tests")
    from functions.spark import get_spark

    warehouse = tmp_path_factory.mktemp("warehouse")
    session = get_spark(
        "stackradar-tests",
        master="local[1]",
        extra_conf={
            "spark.sql.warehouse.dir": str(warehouse),
            "spark.sql.shuffle.partitions": "1",
            "spark.ui.enabled": "false",
        },
    )
    yield session
    session.stop()
