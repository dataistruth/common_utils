import json
from pyspark.sql import SparkSession


def get_active_gold_tables(
    spark: SparkSession,
    catalog: str,
    gold_schema: str,
) -> list[dict]:
    """
    Reads active records from gold_dataset_properties.
    Returns list of dicts with schema, table_nm, resolved_sql.
    """
    fqn = f"{catalog}.{gold_schema}.gold_dataset_properties"

    rows = (
        spark.table(fqn)
        .filter("is_active = true")
        .select("schema", "table_nm", "resolved_sql")
        .collect()
    )

    return [r.asDict() for r in rows]


def get_active_gold_tables_json(
    spark: SparkSession,
    catalog: str,
    gold_schema: str,
) -> str:
    """
    Returns JSON string — used to pass to ForEach task input.
    """
    return json.dumps(get_active_gold_tables(spark, catalog, gold_schema))