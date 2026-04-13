# common_utils/logging/job_logger.py
import json
import traceback
from datetime  import datetime, timezone
from typing    import Any

import psycopg2
from psycopg2.extras import Json

from common_utils.logging.pg_settings import PgSettings


class JobLogger:
    """
    Context-manager logger that writes job run entries to PostgreSQL job_run_log table.

    On entry  : INSERT row with status=RUNNING and start_ts
    On exit   : UPDATE row with status=SUCCESS/FAIL, end_ts, duration_secs, log_msg, error_msg

    Usage:
        pg_settings = get_pg_settings(dbutils=dbutils)

        with JobLogger(
            pg_settings = pg_settings,
            job_name    = "gold_mv_orchestrator",
            task_key    = "execute_gold_mv",
            run_id      = run_id,
            job_params  = job_params,
        ) as logger:
            logger.log("Starting materialized view refresh...")
            spark.sql(resolved_sql)
    """

    def __init__(
        self,
        pg_settings: PgSettings,
        job_name:    str,
        task_key:    str  = None,
        run_id:      int  = None,
        job_params:  dict = None,
    ):
        self.pg_settings = pg_settings
        self.job_name    = job_name
        self.task_key    = task_key
        self.run_id      = run_id
        self.job_params  = job_params or {}
        self.log_buffer  = []
        self.start_ts    = None
        self.row_id      = None

    # ── Context manager ───────────────────────────────────────────────
    def __enter__(self):
        self.start_ts = datetime.now(timezone.utc)
        self._insert_start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        end_ts    = datetime.now(timezone.utc)
        duration  = (end_ts - self.start_ts).total_seconds()
        error_msg = None
        status    = "SUCCESS"

        if exc_type is not None:
            status    = "FAIL"
            error_msg = "".join(
                traceback.format_exception(exc_type, exc_val, exc_tb)
            )

        self._update_finish(
            status    = status,
            end_ts    = end_ts,
            duration  = duration,
            error_msg = error_msg,
        )
        return False    # never suppress exceptions

    # ── Public ────────────────────────────────────────────────────────
    def log(self, msg: str):
        """
        Append a message to the log buffer.
        Buffer is flushed and truncated to 400 chars on INSERT and UPDATE.
        Also prints to stdout for Databricks notebook output.
        """
        print(msg)
        self.log_buffer.append(msg)

    # ── Private ───────────────────────────────────────────────────────
    def _connect(self):
        return psycopg2.connect(self.pg_settings.conn_str)

    def _flush_log(self) -> str:
        """Join buffer entries and truncate to 400 chars."""
        combined        = " | ".join(self.log_buffer)
        self.log_buffer = []
        return combined[:400] if combined else None

    def _insert_start(self):
        log_msg = self._flush_log()
        sql = """
            INSERT INTO job_run_log
                (job_name, task_key, run_id, job_params, log_msg, status, start_ts)
            VALUES
                (%s, %s, %s, %s, %s, 'RUNNING', %s)
            RETURNING id
        """
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (
                    self.job_name,
                    self.task_key,
                    self.run_id,
                    Json(self.job_params),
                    log_msg,
                    self.start_ts,
                ))
                self.row_id = cur.fetchone()[0]
            conn.commit()

    def _update_finish(
        self,
        status:    str,
        end_ts:    datetime,
        duration:  float,
        error_msg: str = None,
    ):
        # flush any remaining log() calls made after _insert_start
        log_msg = self._flush_log()
        sql = """
            UPDATE job_run_log
            SET
                status        = %s,
                end_ts        = %s,
                duration_secs = %s,
                log_msg       = %s,
                error_msg     = %s
            WHERE id = %s
        """
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (
                    status,
                    end_ts,
                    round(duration, 2),
                    log_msg,
                    error_msg[:2000] if error_msg else None,
                    self.row_id,
                ))
            conn.commit()