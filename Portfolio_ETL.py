# =============================================================================
# Urban Mobility Analytics — ETL Pipeline
# NYC TLC Yellow Taxi  →  SQL Server Express  →  MobilityAnalyticsDB
# =============================================================================

import io, time, logging
import numpy as np
import pandas as pd
import pyodbc, requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# =============================================================================
# CONFIG
# =============================================================================

SERVER      = r"localhost\SQLExpress02"
DATABASE    = "MobilityAnalyticsDB"
TRIP_URL    = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
LOOKUP_URL  = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
SAMPLE_SIZE = 250_000
BATCH_SIZE  = 10_000

# CloudFront blocks requests without a browser user-agent — this spoofs one
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}


# =============================================================================
# FETCH & CLEAN
# =============================================================================

def fetch_trip_data() -> pd.DataFrame:
    """Download parquet, keep only required columns, apply business filters, sample."""

    logging.info("Downloading trip parquet...")
    response = requests.get(TRIP_URL, headers=HEADERS)
    response.raise_for_status()

    df = pd.read_parquet(io.BytesIO(response.content), engine="pyarrow")
    logging.info(f"Raw rows: {len(df):,}")

    # Keep only the 9 columns our star schema needs — drops memory pressure immediately
    df = df[[
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance",
        "PULocationID", "DOLocationID",
        "fare_amount", "tip_amount", "total_amount"
    ]].copy()

    # Drop rows with any nulls — NaN in a datetime or ID column crashes the SQL insert
    df = df.dropna()

    # Business-logic filters: remove test records, GPS failures, obvious data errors
    df = df[
        (df["fare_amount"]   >  0) & (df["fare_amount"]   < 1000) &
        (df["trip_distance"] >  0) & (df["trip_distance"] <  200) &
        (df["total_amount"]  >  0)
    ]

    # Replace any inf/-inf values left by derived calculations, then drop those rows
    # NOTE: This is the ONE AND ONLY NaN/inf sweep — normalize_to_records() does NOT repeat it
    df = df.replace([np.inf, -np.inf], np.nan).dropna()

    # Reproducible sample — random_state=42 keeps Power BI numbers consistent across runs
    df = df.sample(n=SAMPLE_SIZE, random_state=42)
    logging.info(f"Clean rows ready for SQL: {len(df):,}")
    return df


def fetch_locations() -> pd.DataFrame:
    """Download zone lookup CSV. fillna("Unknown") prevents VARCHAR null crashes in PyODBC."""

    logging.info("Downloading zone lookup CSV...")
    response = requests.get(LOOKUP_URL, headers=HEADERS)
    response.raise_for_status()
    return pd.read_csv(io.StringIO(response.text)).fillna("Unknown")


# =============================================================================
# DATABASE SETUP
# =============================================================================

def initialize_database() -> None:
    """Create MobilityAnalyticsDB if missing. autocommit=True required for DDL."""

    # CREATE DATABASE cannot run inside a transaction — autocommit must be True
    conn = pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={SERVER};"
        f"DATABASE=master;Trusted_Connection=yes;",
        autocommit=True
    )
    cursor = conn.cursor()
    cursor.execute(f"IF DB_ID('{DATABASE}') IS NULL CREATE DATABASE [{DATABASE}];")

    # SET ONLINE + 2s sleep: without this the next connect() throws Error 4060
    # (SQL Express needs a moment to bring the new database fully online)
    cursor.execute(f"ALTER DATABASE [{DATABASE}] SET ONLINE;")
    time.sleep(2)
    conn.close()
    logging.info(f"Database '{DATABASE}' ready.")


def create_tables(cursor: pyodbc.Cursor) -> None:
    """Drop and recreate staging + dimension tables for a clean-slate load."""

    cursor.execute("IF OBJECT_ID('stg_uber_trips','U') IS NOT NULL DROP TABLE stg_uber_trips;")
    cursor.execute("""
        CREATE TABLE stg_uber_trips (
            pickup_datetime     DATETIME,
            dropoff_datetime    DATETIME,
            passenger_count     INT,
            trip_distance       DECIMAL(10,2),  -- DECIMAL not FLOAT: avoids IEEE 754 rounding in Power BI totals
            pickup_location_id  INT,
            dropoff_location_id INT,
            fare_amount         DECIMAL(10,2),
            tip_amount          DECIMAL(10,2),
            total_amount        DECIMAL(10,2)
        );
    """)

    cursor.execute("IF OBJECT_ID('dim_locations','U') IS NOT NULL DROP TABLE dim_locations;")
    cursor.execute("""
        CREATE TABLE dim_locations (
            LocationID   INT,
            Borough      VARCHAR(100),
            Zone         VARCHAR(255),
            service_zone VARCHAR(100)
        );
    """)


# =============================================================================
# TYPE CONVERSION
# =============================================================================

def normalize_to_records(df: pd.DataFrame) -> list[tuple]:
    """
    Convert DataFrame → list of plain Python tuples safe for PyODBC.

    WHY: PyODBC's TDS stream rejects numpy.float64 / numpy.integer — they cause:
      "The supplied value is not a valid instance of data type float"
    Casting to native Python int/float/str/datetime eliminates this entirely.

    NOTE: No NaN/inf cleanup here — fetch_trip_data() already handled that.
    """
    records = []
    for row in df.itertuples(index=False):
        records.append(tuple(
            int(v)              if isinstance(v, np.integer)
            else float(round(v, 2)) if isinstance(v, np.floating)
            else v
            for v in row
        ))
    return records


# =============================================================================
# BULK INSERT
# =============================================================================

def bulk_insert(cursor: pyodbc.Cursor, query: str, records: list) -> None:
    """
    Send records in BATCH_SIZE chunks using fast_executemany.

    fast_executemany batches params into one server-side RPC call — ~10-30x
    faster than standard executemany(). Chunking prevents TDS packet-size
    errors on SQL Express under heavy load.
    """
    cursor.fast_executemany = True
    for start in range(0, len(records), BATCH_SIZE):
        batch = records[start : start + BATCH_SIZE]
        cursor.executemany(query, batch)
        logging.info(f"  ↳ {start + len(batch):,} / {len(records):,} rows inserted")


# =============================================================================
# MAIN
# =============================================================================

def main() -> None:
    logging.info("=== ETL Pipeline Starting ===")

    initialize_database()

    trips_df     = fetch_trip_data()
    locations_df = fetch_locations()

    conn = pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={SERVER};"
        f"DATABASE={DATABASE};Trusted_Connection=yes;"
    )
    cursor = conn.cursor()

    create_tables(cursor)
    conn.commit()

    # --- Trips ---
    logging.info("Loading trip records...")
    bulk_insert(cursor, "INSERT INTO stg_uber_trips VALUES (?,?,?,?,?,?,?,?,?)", normalize_to_records(trips_df))
    conn.commit()

    # --- Locations ---
    # to_numpy() is sufficient here — the CSV contains only strings + one int,
    # no NumPy floats, so a full normalize_to_records() pass is unnecessary.
    logging.info("Loading location records...")
    bulk_insert(cursor, "INSERT INTO dim_locations VALUES (?,?,?,?)", [tuple(r) for r in locations_df.to_numpy()])
    conn.commit()

    # --- Validation ---
    cursor.execute("SELECT COUNT(*) FROM stg_uber_trips;")
    logging.info(f"VALIDATION — stg_uber_trips : {cursor.fetchone()[0]:,} rows")
    cursor.execute("SELECT COUNT(*) FROM dim_locations;")
    logging.info(f"VALIDATION — dim_locations  : {cursor.fetchone()[0]:,} rows")

    cursor.close()
    conn.close()
    logging.info("=== ETL Pipeline Complete — open SSMS and run vw_FactTrips.sql ===")


if __name__ == "__main__":
    main()