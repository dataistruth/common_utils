from pyspark.sql import functions as F
from pyspark.sql import DataFrame

def lower_column(df: DataFrame, column: str) -> DataFrame:
    return df.withColumn(column, F.lower(F.col(column)))

def clean_phone_number(df: DataFrame, column: str) -> DataFrame:
    df = df.withColumn(
        column,
        F.regexp_replace(F.col(column), r"[^0-9]", "")
    )

    # Validate length
    df = df.withColumn(
        column,
        F.when(
            (F.length(F.col(column)) == 10) | (F.length(F.col(column)) == 11),
            F.col(column)
        ).otherwise(None)
    )
    return df

def clean_ssn(df: DataFrame, column: str) -> DataFrame:
    df = df.withColumn(
        column,F.when(F.length(F.col(column)) == 9, F.col(column))
        .otherwise(None)
    )
    return df
def validate_member_id(df: DataFrame,column: str ) -> DataFrame:
    df = df.withColumn(column,F.regexp_replace(F.col(column), r"[^0-9]", ""))
    df = df.withColumn(
        column,F.when(F.length(F.col(column))==10,F.col(column))
        .otherwise(None)
    )
    return df



