import os
import sys

import pytest

# Spark's Python workers must use this interpreter (on Windows there may be no `python3` on PATH).
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

try:
    from delta import configure_spark_with_delta_pip
    HAS_DELTA = True
except ImportError:
    HAS_DELTA = False

# Writing tables on Windows needs Hadoop's winutils.exe; CI (Linux) runs the Delta tests.
CAN_WRITE = sys.platform != "win32" or bool(os.environ.get("HADOOP_HOME"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (SparkSession.builder.master("local[2]").appName("lakehouse-tests")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse"))))
    if HAS_DELTA:
        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def delta(spark):
    if not (HAS_DELTA and CAN_WRITE):
        pytest.skip("needs delta-spark and a writable local filesystem (runs in CI)")
    return spark
