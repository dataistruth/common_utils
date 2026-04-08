import pytest
from pyspark.sql import Row
from common_utils.common.scd_transform import scd2_merge_delta

def test_scd2_insert(spark, tmp_path):
    print("Spark Extensions:", spark.conf.get("spark.sql.extensions"))
    print("Spark Catalog:", spark.conf.get("spark.sql.catalog.spark_catalog"))
    tmp_path="/Users/mukesh.singh/spark/common_utils/data"
    data = [(1, "Alice"), (2, "Bob")]
    df = spark.createDataFrame(data, ["id", "name"])

    path = tmp_path + "/" + "test_scd2"

    # Create empty delta table
    df.limit(0).write.format("delta").mode("overwrite").save(path)

    # Run merge
    scd2_merge_delta(
        input_df=df,
        primary_cols=["id"],
        silver_table=path,   # now path-based
        sequence_cols=[]
    )

    result = spark.read.format("delta").load(path)

    assert result.count() == 2
    assert result.count() == 2
    assert result.filter("is_current = true").count() == 2