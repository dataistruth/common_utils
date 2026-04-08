import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    print("🔥 USING SPARK FIXTURE")

    try:
        SparkSession.getActiveSession().stop()
    except:
        pass

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("pytest-delta")
        # ✅ Add Delta JAR
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        # ✅ Enable Delta
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    print("✅ Extensions:", spark.conf.get("spark.sql.extensions"))
    print("✅ Catalog:", spark.conf.get("spark.sql.catalog.spark_catalog"))

    yield spark
    spark.stop()