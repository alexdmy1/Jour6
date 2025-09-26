from __future__ import annotations
import os
from pathlib import Path
from datetime import datetime

import requests
import pandas as pd

from prefect import flow, task, get_run_logger
from google.cloud import storage, bigquery

PROJECT_ID = os.getenv("PROJECT_ID", "tasty-471007")
BUCKET = os.getenv("BUCKET", "tasty-bucket-elt")
DATASET = os.getenv("DATASET", "elt_lab")
LOCATION = os.getenv("LOCATION", "EU")

DATA_DIR = Path("./data")
RAW_LOCAL = DATA_DIR / "covid.csv"
CLEAN_LOCAL = DATA_DIR / "covid_clean.csv"

RAW_BLOB = "raw/covid.csv"
CLEAN_BLOB = "raw/covid_clean.csv"

TABLE_ID = f"{PROJECT_ID}.{DATASET}.covid_clean"

SOURCE_URL = "https://raw.githubusercontent.com/owid/covid-19-data/master/public/data/latest/owid-covid-latest.csv"


@task
def extract_csv(url: str, dest: Path) -> Path:
    logger = get_run_logger()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    logger.info(f"Téléchargement CSV depuis {url}")
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    dest.write_bytes(r.content)
    logger.info(f"CSV écrit: {dest.resolve()}")
    return dest


@task
def upload_to_gcs(local_path: Path, bucket_name: str, blob_name: str) -> str:
    logger = get_run_logger()
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    blob.upload_from_filename(str(local_path))
    uri = f"gs://{bucket_name}/{blob_name}"
    logger.info(f"Upload vers GCS: {uri}")
    return uri


@task
def transform_keep_columns(src: Path, dest: Path) -> Path:
    logger = get_run_logger()
    logger.info(f"Transformation Pandas: lecture {src}")
    df = pd.read_csv(src)
    keep_cols = ["location", "new_cases"]
    df2 = df[keep_cols].copy()
    df2["load_date"] = datetime.utcnow().date().isoformat()
    df2["new_cases"] = pd.to_numeric(df2["new_cases"], errors="coerce").fillna(0).astype("float64")
    dest.parent.mkdir(parents=True, exist_ok=True)
    df2.to_csv(dest, index=False)
    logger.info(f"CSV nettoyé: {dest.resolve()} cols={list(df2.columns)}")
    return dest


@task
def load_to_bigquery_from_gcs(gcs_uri: str, table_id: str) -> None:
    logger = get_run_logger()
    client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    job_config = bigquery.LoadJobConfig(
        autodetect=True,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    logger.info(f"Chargement BigQuery: {gcs_uri} -> {table_id}")
    load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
    load_job.result()
    table = client.get_table(table_id)
    logger.info(f"Table {table_id}: {table.num_rows} lignes, {len(table.schema)} colonnes.")


@task
def verify_query(table_id: str) -> list[tuple[str, float]]:
    logger = get_run_logger()
    client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    sql = f"""
    SELECT location, SUM(new_cases) AS total_cases
    FROM `{table_id}`
    GROUP BY location
    ORDER BY total_cases DESC
    LIMIT 10
    """
    logger.info("Requête de vérification…")
    rows = list(client.query(sql).result())
    for r in rows:
        logger.info(f"{r.location}: {r.total_cases}")
    return [(r.location, float(r.total_cases)) for r in rows]


@flow(name="covid_pipeline_prefect")
def covid_flow():
    raw_path = extract_csv(SOURCE_URL, RAW_LOCAL)
    raw_gcs_uri = upload_to_gcs(raw_path, BUCKET, RAW_BLOB)
    clean_path = transform_keep_columns(raw_path, CLEAN_LOCAL)
    clean_gcs_uri = upload_to_gcs(clean_path, BUCKET, CLEAN_BLOB)
    load_to_bigquery_from_gcs(clean_gcs_uri, TABLE_ID)
    verify_query(TABLE_ID)


if __name__ == "__main__":
    covid_flow()