from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from typing import List


def sk_hash_expr(primary_col_list: List[str]) -> F.Column:
    """
    Returns an MD5 Column expression for the given natural key columns.
    Use directly inside withColumn().
    """
    if not primary_col_list:
        raise ValueError("primary_col_list cannot be empty")

    return F.md5(
        F.concat_ws("|",
            *[F.coalesce(F.col(c), F.lit("NULL")) for c in primary_col_list]
        )
    )