from typing import List

from common_utils.constants import BRONZE_AUDIT_COLS, SILVER_AUDIT_COLS, ALL_AUDIT_COLS
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
from pyspark.sql.window import Window
from functools import reduce


def scd2_merge_delta(
    input_df: DataFrame,
    primary_cols: List[str],
    silver_table: str,
    sequence_cols: List[str],
) -> str:
    """
    SCD Type-2 merge for a Delta silver table.

    Parameters
    ----------
    input_df      : Incoming staging DataFrame (bronze / DLT output).
    primary_cols  : Business-key columns (list of str).
    silver_table  : Fully-qualified Unity Catalog table name
                    (e.g. "cdc.silver.claim_header") or an absolute
                    DBFS / S3 path.
    sequence_cols : Columns used to order duplicates within a primary key;
                    the *latest* row (descending) wins.

    Returns
    -------
    str : Completion message.
    """

    spark = input_df.sparkSession

    # Columns that belong to the business payload (strip all audit cols).
    silver_cols: List[str] = list(set(input_df.columns) - set(ALL_AUDIT_COLS))
    primary_key: List[str] = primary_cols

    print(f"Silver columns  : {silver_cols}")
    print(f"Primary key     : {primary_key}")
    print(f"Sequence cols   : {sequence_cols}")

    # ------------------------------------------------------------------
    # Helper – resolve DeltaTable whether caller passes a path or a name.
    # ------------------------------------------------------------------
    def get_delta_table(spark, table_or_path: str) -> DeltaTable:
        if "/" in table_or_path:
            return DeltaTable.forPath(spark, table_or_path)
        return DeltaTable.forName(spark, table_or_path)

    # ══════════════════════════════════════════════════════════════════
    # Step 0 – Deduplicate staging
    #   Use the caller-supplied sequence_cols so the "latest" row per
    #   primary key wins (fixes BUG 9 – hard-coded insert_ts ignored
    #   the sequence_cols parameter).
    # ══════════════════════════════════════════════════════════════════
    w = Window.partitionBy(*primary_key).orderBy(
        *[F.desc(c) for c in sequence_cols]          # BUG 9 fixed
    )

    staging_deduped_df = (
        input_df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    print(f"Unique staging records: {staging_deduped_df.count()}")

    # ══════════════════════════════════════════════════════════════════
    # Step 1 – LEFT JOIN staging → active target rows
    #   Note: .cache() / .persist() are not used here because Serverless
    #   compute does not support in-memory caching — calls are silent
    #   no-ops on Serverless. joined_df is built once and reused for
    #   all downstream operations to minimise re-scans.
    # ══════════════════════════════════════════════════════════════════
    cols: List[str] = list(dict.fromkeys(primary_key + silver_cols))

    existing_active_df = (
        spark.read.table(silver_table)
        .filter(F.col("is_current") == True)         # BUG 4 fixed – boolean
        .select(
            *[F.col(c).alias(f"_t_{c}") for c in cols],
        )
    )

    # Build join condition across all primary-key columns.
    join_condition = reduce(
        lambda acc, c: acc & (
            F.col(f"s.{c}") == F.col(f"t._t_{c}")
        ),
        primary_key[1:],
        F.col(f"s.{primary_key[0]}") == F.col(f"t._t_{primary_key[0]}")
    )

    # Predicate: target PK IS NOT NULL  → row exists in target (matched).
    pk_not_null_condition = reduce(
        lambda acc, c: acc & F.col(f"t._t_{c}").isNotNull(),
        primary_key[1:],
        F.col(f"t._t_{primary_key[0]}").isNotNull()
    )

    # Predicate: target PK IS NULL      → row is brand-new (insert).
    pk_null_condition = reduce(
        lambda acc, c: acc & F.col(f"t._t_{c}").isNull(),
        primary_key[1:],
        F.col(f"t._t_{primary_key[0]}").isNull()
    )

    # Row-level content hashes (NULL-safe) for change detection.
    hash_s = F.md5(F.concat_ws("||", *[
        F.coalesce(F.col(f"s.{c}"), F.lit("__NULL__"))
        for c in silver_cols
    ]))

    hash_t = F.md5(F.concat_ws("||", *[
        F.coalesce(F.col(f"t._t_{c}"), F.lit("__NULL__"))
        for c in silver_cols
    ]))

    joined_df = (
        staging_deduped_df.alias("s")
        .join(
            existing_active_df.alias("t"),
            join_condition,
            how="left",
        )
        .withColumn("is_new",     pk_null_condition)
        .withColumn("is_changed", pk_not_null_condition & (hash_s != hash_t))
        .drop(*[f"_t_{c}" for c in cols])
    )

    # Diagnostics.
    total      = joined_df.count()
    inserts    = joined_df.filter(F.col("is_new")).count()
    updates    = joined_df.filter(F.col("is_changed")).count()
    no_change  = total - inserts - updates

    print(f"Total incoming : {total}")
    print(f"INSERT rows    : {inserts}")
    print(f"UPDATE rows    : {updates}")
    print(f"NO_CHANGE rows : {no_change}")

    # ══════════════════════════════════════════════════════════════════
    # Step 2 – Close out changed rows in target
    #   Merge condition uses boolean literal, not the string 'Y'
    #   (fixes BUG 4 – inconsistent is_current type).
    # ══════════════════════════════════════════════════════════════════
    join_condition_sql = (
        " AND ".join([f"c.{c} = s.{c}" for c in primary_key])
        + " AND c.is_current = true"                 # BUG 4 fixed – no quotes
    )
    print(f"Merge condition : {join_condition_sql}")

    updates_to_close_df = (
        joined_df
        .filter(F.col("is_changed"))
        .select(*primary_key)
        .distinct()
    )

    delta_target = get_delta_table(spark, silver_table)  # BUG 2 fixed – spark arg

    (
        delta_target.alias("c")
        .merge(
            updates_to_close_df.alias("s"),
            join_condition_sql,
        )
        .whenMatchedUpdate(set={
            "is_current":  "false",                  # BUG 4 fixed – boolean string
            "eff_end_ts":  "current_timestamp()",
        })
        .execute()
    )

    # ══════════════════════════════════════════════════════════════════
    # Step 3 – Append new and changed rows as current SCD2 versions
    #   silver_cols used instead of undefined TRACKED_COLS (fixes BUG 3).
    #   is_current dropped before re-adding to avoid column conflict
    #   (fixes BUG 5).
    # ══════════════════════════════════════════════════════════════════
    insert_cols: List[str] = list(dict.fromkeys(primary_key + silver_cols))

    inserts_df = (
        joined_df
        .filter(F.col("is_new") | F.col("is_changed"))
        .select(*insert_cols)
        .drop("is_current")                          # BUG 5 fixed – avoid conflict
        .dropDuplicates()
    )

    (
        inserts_df
        .withColumn("is_current",  F.lit(True))      # BUG 4 fixed – boolean
        .withColumn("eff_start_ts", F.current_timestamp())
        .withColumn("eff_end_ts",   F.lit(None).cast("timestamp"))
        .withColumn("insert_ts",    F.current_timestamp())
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(silver_table)
    )

    msg = f"SCD2 CDC complete for silver table: {silver_table}"
    print(msg)
    return msg

    # BUG 10 fixed – return str, not None