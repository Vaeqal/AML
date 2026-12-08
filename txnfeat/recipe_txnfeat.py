# PySpark code recipe (Dataiku or spark-submit): builds the txnfeat tables. Edit CONFIG only.
# Needs txnfeat.py importable: Dataiku project library (Libraries > python/txnfeat.py), or next to this file,
# or pasted above this block. Writes Hive tables <output.database>.<table_prefix>*; nothing else leaves the cluster.
from pyspark.sql import SparkSession

import txnfeat

CONFIG = {
    # ---- where the transactions are (one of table / path). month_filter picks one partition per month;
    # tokens: {month}=2026-01 {yyyy}=2026 {mm}=01 {yyyymm}=202601. Leave None to filter on the date (slow).
    "input": {
        "table": "mydb.transactions",            # or None and set "path"
        "path": None,                            # e.g. "hdfs:///data/txn/" (parquet, partitioned by month)
        "month_filter": "part_month = '{yyyymm}'",
    },
    # ---- canonical name: your column name, or a Spark SQL expression. Only this block knows your names.
    "columns": {
        "txn_id": "TRX_ID",
        "orig_acct": "ORIGINATOR_ACCOUNT",
        "bene_acct": "BENEFICIARY_ACCOUNT",
        "orig_ctry": "ORIGINATOR_COUNTRY",
        "bene_ctry": "BENEFICIARY_COUNTRY",
        "ccy": "CURRENCY",
        "txn_date": "TRX_DATE",                  # e.g. "to_date(TRX_DATE, 'yyyyMMdd')" if it is a string
        "amt_usd": "AMOUNT_USD",
        "amt_orig": "AMOUNT",                    # original-currency amount (round / near-threshold features)
        "txn_type": "TRX_TYPE",
        "orig_entity": "ORIGINATOR_PARTY_ID",    # internal entity id; empty for external accounts
        "bene_entity": "BENEFICIARY_PARTY_ID",
        "cd": "CD_INDICATOR",                    # only needed for cleaning.dedupe = internal_debit_only
    },
    "values": {
        "txn_type_map": {"CASH_DEP": "CASH", "CASH_WDL": "CASH"},   # your type codes -> CASH etc.
        "cash_types": ["CASH"],
        "placeholder_accounts": ["", "0", "NA", "N/A", "NULL", "NONE", "UNKNOWN"],
    },
    # internal transfers arrive as C and D rows: "txn_id" keeps one row per id;
    # "internal_debit_only" drops credit rows of internal-to-internal transfers (use if ids differ per leg).
    "cleaning": {"dedupe": "txn_id", "drop_negative": True},
    "months": {"start": "2025-10", "end": "2026-09"},  # loaded history
    "as_of": "last",                                   # "last" | "all" | ["2026-06", "2026-09"]
    "levels": ["party"],                               # party = internal entity or external account; add "account"
    "sample": {"mode": "account_hash", "per_mille": 10},  # first runs: 1% of parties; "none" for production
    "output": {
        "database": "mydb",
        "table_prefix": "txnfeat_",
        "checkpoint_dir": "hdfs:///user/me/txnfeat_ckpt",  # reliable checkpoints for graph loops
    },
    "run": {
        "stages": ["ingest", "base", "snapshot", "graph", "score", "publish"],
        "only_months": None,                           # e.g. ["2026-10"] for a monthly increment
        "log_prefix": "TXNFEAT",
    },
    # "features": {...}, "graph": {...}, "score": {...}   # optional overrides, see GUIDE.md
}

if __name__ == "__main__":
    spark = SparkSession.builder.enableHiveSupport().getOrCreate()
    txnfeat.run(spark, CONFIG)
