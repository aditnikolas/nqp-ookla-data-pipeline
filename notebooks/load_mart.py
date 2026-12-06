from dotenv import load_dotenv
from pathlib import Path

import time
import logging
import os
import psycopg
import duckdb as dcb
import argparse

load_dotenv()
# POSTGRES_USER = os.getenv("POSTGRES_USER")
# POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
# POSTGRES_DB = os.getenv("POSTGRES_DB")

# if POSTGRES_DB == None or POSTGRES_PASSWORD == None or POSTGRES_USER==None:
#     raise ValueError("There is missing DB Name, Password or Username information on .env files")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

GOLD_ROOT = Path("data/gold/network-performance-province")
MART_TABLE = "mart_network_quality_province"
COLUMNS = ['prov_id', 'type', 'year', 'quarter', 'provinsi',
           'n_tiles', 'tests', 'devices',  
           'dl_mbps', 'ul_mbps', 'latency_ms']

    
def parser_args(argv=None):
    parser = argparse.ArgumentParser(description="Create Silver Data")
    parser.add_argument("--n-quarter", type=int, default=2)
    parser.add_argument("--quarter", type=int, choices=[1, 2, 3, 4], default=None)
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--type", choices=["mobile", "fixed"], default="mobile")
    parser.add_argument("--dry-run", action="store_true")

    args = parser.parse_args(argv)

    if ((args.year is None) and (args.quarter is not None)) or ((args.year is not None) and (args.quarter is None)):
        parser.error("--year and --quarter must be provided together")

    return args

def get_db_config() -> dict:
    configuration = {
        "user" : os.getenv("POSTGRES_USER"), 
        "password" : os.getenv("POSTGRES_PASSWORD"),
        "dbname" : os.getenv("POSTGRES_DB"),
        "host" : os.getenv("POSTGRES_HOST", "localhost"),
        "port" : os.getenv("POSTGRES_PORT", "5432")
    }
    for key, value in configuration.items():
        if value is None:
            raise ValueError("There is None Value in : ", key)
    return configuration

def list_gold_quarters(n: int, data_type: str, year, quarter) -> list[dict]:
    folder = {f.parent for f in GOLD_ROOT.rglob("*.parquet")}
    quarter_list = []
    for f in folder:
        term = {}
        slash_strip = f.parts
        for part in slash_strip:
            if "=" in part:
                key, value = part.split("=", 1)
                if value.isdigit():
                    value = int(value)
                term[key] = value

        if term.get("type") == data_type:
            quarter_list.append(term)
    selected = []
    if year is not None and quarter is not None:
        for d in quarter_list:
            if d['year'] == year and d['quarter'] == quarter:
                selected.append(d)
    else:
        all_quarter = {(d['year'], d['quarter']) for d in quarter_list}
        latest_quarter = sorted(all_quarter)[-n:]
        for d in quarter_list:
            if (d["year"], d["quarter"]) in latest_quarter:
                selected.append(d)

    if not selected:
        if year is not None:
            raise ValueError(f"No data {year} Q{quarter} in gold layer, running gold layer first")
        raise ValueError(f"No data ({data_type}) in gold layer, running gold layer first")
    
    selected.sort(key=lambda d: (d["year"], d["quarter"]))
    return selected

def read_gold_quarter(d: dict) -> list[tuple]:

    cols = ", ".join(COLUMNS)
    pattern = f"{GOLD_ROOT}/*/*/*/*.parquet" 

    rows = dcb.execute(
        f"""
        SELECT {cols}
        FROM read_parquet('{pattern}', hive_partitioning = true)
        WHERE type = ? AND year = ? AND quarter = ?
        """,
        [d["type"], d["year"], d["quarter"]]
    ).fetchall()

    if not rows:
        raise ValueError(f"Empty Gold Data {d}: check path : {pattern}")
    logger.info("Gold %s %s Q%s: %d baris", d["type"], d["year"], d["quarter"], len(rows))
    return rows

def load_quarter(conn, d: dict, rows: list[tuple]) -> int:
    sstring = []
    for i in range(len(COLUMNS)):
        sstring.append('%s')

    placer = ", ".join(sstring)
    cols = ", ".join(COLUMNS)

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(f"""
                DELETE FROM {MART_TABLE}
                WHERE type=%s AND year=%s AND quarter=%s;
            """, (d['type'], d['year'], d['quarter']))
            cur.executemany(f"""
                INSERT INTO {MART_TABLE} ({cols})
                VALUES ({placer})
                """, rows)
    logger.info("Load %s %s Q%s: %d baris", d["type"], d["year"], d["quarter"], len(rows))
    return len(rows)

def verify_load(conn, d: dict, rows: list[tuple]) -> None:
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT COUNT(*) as total_row, sum(tests) as total_test
            FROM {MART_TABLE}
            WHERE type=%s AND year=%s AND quarter=%s;
        """, (d['type'], d['year'], d['quarter']))
        pg_rows, pg_tests = cur.fetchone()

    idx_tests = COLUMNS.index('tests')              # posisi kolom tests di tuple
    exp_rows = len(rows)                          # jumlah baris Gold
    exp_tests = sum(r[idx_tests] for r in rows)       # total tests Gold

    if pg_rows != exp_rows:
        raise ValueError(
            f"Verify GAGAL {d['type']} {d['year']} Q{d['quarter']}: "
            f"baris postgres={pg_rows}, gold={exp_rows}"
        )
    if pg_tests != exp_tests:
        raise ValueError(
            f"Verify GAGAL {d['type']} {d['year']} Q{d['quarter']}: tests postgres= {pg_tests}, gold={exp_tests}"      # lengkapi sendiri
        )

    logger.info(
        "Verify OK %s %s Q%s: %d baris, tests %d",
        d["type"], d["year"], d["quarter"], pg_rows, pg_tests,
    )

def start_run(conn, d: dict) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ingestion_log (type, year, quarter, status)
            VALUES (%s, %s, %s, %s)
            RETURNING run_id
            """,
            (d["type"], d["year"], d["quarter"], "running"),
        )
        run_id = cur.fetchone()[0]
    return run_id


def finish_run(conn, run_id: int, status: str, rows_loaded=None, message=None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ingestion_log
            SET status = %s, rows_loaded = %s, finished_at = CURRENT_TIMESTAMP, message = %s
            WHERE run_id = %s
            """,
            (status, rows_loaded, message, run_id),
        )

def main(argv=None):
    args = parser_args(argv)
    cfg = get_db_config()

    quarter_dict = list_gold_quarters(args.n_quarter, args.type, args.year, args.quarter)
        # print(len(rows), rows[0])

    if args.dry_run:
        for d in quarter_dict:
            logger.info("[dry-run] %s %s Q %s", d['type'], d['year'], d['quarter'])
        return

    with psycopg.connect(
        host=cfg["host"],
        port=cfg["port"],
        dbname=cfg["dbname"],
        user=cfg["user"],
        password=cfg["password"],
        autocommit=True
    ) as conn:
        for d in quarter_dict:
            run_id = start_run(conn, d)
            try:
                rows = read_gold_quarter(d)
                n = load_quarter(conn, d, rows)
                verify_load(conn, d, rows)
                finish_run(conn, run_id, status="success", rows_loaded=n)
            except Exception as e:
                finish_run(conn, run_id, status="failed", message=str(e))
                raise

if __name__ == "__main__":
    main()