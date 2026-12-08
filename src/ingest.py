"""Ingestion: load raw CSV files from data/ into the `raw` schema in PostgreSQL. """
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.db import get_engine

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).resolve().parents[1] / "data"
RAW_SCHEMA = "raw"
READ_CHUNK_ROWS = 50_000 
INSERT_CHUNK_ROWS = 5_000

# 1. define dict of source files and names of the tables to create in the raw schema
SOURCES = {
    "olist_orders_dataset.csv": "orders",
    "olist_products_dataset.csv": "products",
    "olist_customers_dataset.csv": "customers",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_name_translation",
}


def _clean_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Lowercase snake_case column names so SQL doesn't need quoted identifiers."""
    df.columns = [
        re.sub(r"[^0-9a-z]+", "_", str(c).strip().lower()).strip("_") for c in df.columns
    ]
    return df


def create_schema(engine: Engine, schema: str = RAW_SCHEMA) -> None:
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))


def load_csv(engine: Engine, path: Path, table: str, schema: str = RAW_SCHEMA) -> int:
    """Load one CSV into schema.table. Returns the number of rows loaded."""
    loaded_at = datetime.now(timezone.utc)
    rows = 0

    with engine.begin() as conn:  # one transaction: any error rolls everything back
        chunks = pd.read_csv(path, dtype=str, chunksize=READ_CHUNK_ROWS)
        for i, chunk in enumerate(chunks):
            chunk = _clean_columns(chunk)
            chunk["_source_file"] = path.name
            chunk["_loaded_at"] = loaded_at
            chunk.to_sql(
                table,
                conn,
                schema=schema,
                if_exists="replace" if i == 0 else "append",
                index=False,
                method="multi",
                chunksize=INSERT_CHUNK_ROWS,
            )
            rows += len(chunk)

        if rows == 0:
            raise ValueError(f"{path.name} contains no data rows")

        # Basic reconciliation check: rows read from file == rows now in the table
        in_db = conn.execute(text(f'SELECT COUNT(*) FROM "{schema}"."{table}"')).scalar()
        if in_db != rows:
            raise ValueError(f"{table}: read {rows} rows but table has {in_db}")

    return rows

# function to ingest all source files into db
def run(sources: dict[str, str] = SOURCES) -> None:
    # Fail early and loudly if any expected file is missing
    missing = [name for name in sources if not (DATA_DIR / name).exists()]
    if missing:
        raise FileNotFoundError(f"Missing files in {DATA_DIR}: {missing}")

    engine = get_engine()
    create_schema(engine)

    for filename, table in sources.items():
        logger.info("Loading %s -> %s.%s", filename, RAW_SCHEMA, table)
        rows = load_csv(engine, DATA_DIR / filename, table)
        logger.info("Loaded %s rows into %s.%s", f"{rows:,}", RAW_SCHEMA, table)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    run()