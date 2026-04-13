# common_utils/databricks/job_utils.py
from __future__ import annotations


def get_job_id_by_name(job_name: str, conn_id: str) -> int:
    """
    Resolves a Databricks job ID by matching job name suffix.

    Handles DABs environment prefixes automatically:
        '[dev msingh] bronze_job'  → matches 'bronze_job'
        '[qa] bronze_job'          → matches 'bronze_job'
        'bronze_job'               → matches 'bronze_job'  (prod, no prefix)

    Args:
        job_name : Exact job base name as defined in your DABs YAML (name: field)
        conn_id  : Airflow Databricks connection ID (e.g. 'databricks_dev')

    Returns:
        Numeric Databricks job ID

    Raises:
        ValueError: if no match or multiple matches found
    """
    try:
        from airflow.providers.databricks.hooks.databricks import DatabricksHook
    except ImportError:
        raise ImportError(
            "airflow-providers-databricks is required to use get_job_id_by_name. "
            "Install it in your orchestration environment."
        )

    hook    = DatabricksHook(databricks_conn_id=conn_id)
    jobs    = hook.list_jobs()

    matches = [
        j["job_id"]
        for j in jobs
        if j.get("settings", {}).get("name", "").endswith(job_name)
    ]

    if not matches:
        raise ValueError(
            f"No Databricks job found matching suffix: '{job_name}'. "
            f"Available jobs: {[j.get('settings', {}).get('name') for j in jobs]}"
        )
    if len(matches) > 1:
        raise ValueError(
            f"Multiple jobs matched '{job_name}': {matches}. "
            f"Use a more specific name."
        )

    return matches[0]