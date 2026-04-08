BRONZE_AUDIT_COLS = [
    "_rescued_data",
    "source_file_path",
    "file_name",
    "file_size",
    "file_modification_time",
    "ingestion_ts",
    "ingestion_date"
]

SILVER_AUDIT_COLS = [
    "insert_ts",
    "eff_start_ts",
    "eff_end_ts",
    "is_current"
]

ALL_AUDIT_COLS = BRONZE_AUDIT_COLS + SILVER_AUDIT_COLS