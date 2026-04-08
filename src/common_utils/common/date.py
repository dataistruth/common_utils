from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
def generate_date_dim(spark: SparkSession,start_date: str, end_date: str):
    return (
        spark.sql(f"""
        SELECT
            explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date
        """)
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("week_of_year", F.weekofyear("date"))
        .withColumn("day_of_week", F.date_format("date", "E"))
        .withColumn("is_weekend", F.col("day_of_week").isin("Sat", "Sun"))
    )