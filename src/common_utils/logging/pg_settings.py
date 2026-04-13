# common_utils/logging/pg_settings.py
import os
from pydantic_settings import BaseSettings, SettingsConfigDict


def is_databricks() -> bool:
    """True when running inside a Databricks notebook/job."""
    return os.environ.get("DATABRICKS_RUNTIME_VERSION") is not None


class PgSettings(BaseSettings):
    """
    Reads PostgreSQL connection params from environment variables or .env file.

    Local (Neon) env vars expected (NEON_PG_ prefix):
        NEON_PG_HOST, NEON_PG_PORT, NEON_PG_DB,
        NEON_PG_USER, NEON_PG_PASSWORD, NEON_PG_SCHEMA

    Databricks: injected from secret scope 'neon-pg'
    """

    model_config = SettingsConfigDict(
        env_prefix="NEON_PG_",
        env_file=".env",        # silently ignored if file missing
        extra="ignore",
    )

    host:     str
    port:     int = 5432
    db:       str
    user:     str
    password: str
    schema:   str = "public"   # defaults to public if NEON_PG_SCHEMA not set

    @property
    def conn_str(self) -> str:
        return (
            f"host={self.host} "
            f"port={self.port} "
            f"dbname={self.db} "
            f"user={self.user} "
            f"password={self.password} "
            f"options=-csearch_path={self.schema}"
        )

    @property
    def url(self) -> str:
        """SQLAlchemy-style URL with sslmode for Neon."""
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.db}"
            f"?sslmode=require&options=-csearch_path%3D{self.schema}"
        )


def get_pg_settings(dbutils=None) -> PgSettings:
    if is_databricks():
        if dbutils is None:
            raise ValueError(
                "dbutils must be passed to get_pg_settings() "
                "when running on Databricks"
            )
        os.environ["NEON_PG_HOST"]     = dbutils.secrets.get("neon-pg", "host")
        os.environ["NEON_PG_PORT"]     = dbutils.secrets.get("neon-pg", "port")
        os.environ["NEON_PG_DB"]       = dbutils.secrets.get("neon-pg", "db")
        os.environ["NEON_PG_USER"]     = dbutils.secrets.get("neon-pg", "user")
        os.environ["NEON_PG_PASSWORD"] = dbutils.secrets.get("neon-pg", "password")
        os.environ["NEON_PG_SCHEMA"]   = dbutils.secrets.get("neon-pg", "schema")

        # Explicitly pass values — don't rely on PgSettings re-reading os.environ
        return PgSettings(
            host     = os.environ["NEON_PG_HOST"],
            port     = int(os.environ["NEON_PG_PORT"]),
            db       = os.environ["NEON_PG_DB"],
            user     = os.environ["NEON_PG_USER"],
            password = os.environ["NEON_PG_PASSWORD"],
            schema   = os.environ["NEON_PG_SCHEMA"],
        )

    # Local — PgSettings reads NEON_PG_* from .env automatically
    return PgSettings()