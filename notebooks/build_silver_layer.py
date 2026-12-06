import duckdb as dcb
import logging
import argparse
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

GEO = "reference/provinsi_indonesia.json"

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
    

def build_silver(con, src, out_path):
    con.sql(f"""
        COPY (
            WITH tiles AS (
                SELECT quadkey, tile_x, tile_y,
                    avg_d_kbps, avg_u_kbps, avg_lat_ms, tests, devices,
                    ST_Point(tile_x, tile_y) AS pt
                FROM read_parquet('{src}')
                WHERE tile_x BETWEEN 95 AND 141 AND tile_y BETWEEN -11 AND 6
            )
            SELECT t.quadkey, t.tile_x, t.tile_y,
                t.avg_d_kbps, t.avg_u_kbps, t.avg_lat_ms, t.tests, t.devices,
                p.prov_id, p.provinsi
            FROM tiles t
            INNER JOIN prov p ON ST_Within(t.pt, p.geom)
        ) TO '{out_path}' (FORMAT PARQUET)
    """)
    logger.info("Finish Silver Data: %s", out_path)

def bronze_folder_list(base, data_type):
    folder = {f.parent for f in base.rglob("*.parquet")}
    d_folder = [get_folder_key(f) for f in sorted(folder)]
    filter_folder = [d for d in d_folder if d['type'] == data_type]
    return filter_folder

def get_folder_key(folder):
    term = {}
    slash_strip = folder.parts
    for part in slash_strip:
        if "=" in part:
            key, value = part.split("=", 1)
            if value.isdigit():
                value = int(value)
            term[key] = value
    return term

def quarter_sort(quarter_list, n:int):
    all_quarter = {(d['year'], d['quarter']) for d in quarter_list}
    latest_quarter = sorted(all_quarter)[-n:]
    selected = []
    for d in quarter_list:
        if (d["year"], d["quarter"]) in latest_quarter:
            selected.append(d)
    selected.sort(key=lambda d: (d["year"], d["quarter"]))
    return selected

def main(argv=None):
    BASEDIR = Path("data/bronze/ookla")
    args = parser_args(argv)    
    logger.info("Default settings: %s", vars(args))
    
    con = dcb.connect()
    con.sql("INSTALL spatial;")
    con.sql("LOAD spatial;")

    # 1x read map + makevalid geometry and store in memory
    con.sql(f"""
        CREATE OR REPLACE TEMP TABLE prov AS
        SELECT id AS prov_id, PROVINSI AS provinsi, ST_MakeValid(geom) AS geom
        FROM ST_Read('{GEO}')
    """)

    bronze_folder = bronze_folder_list(BASEDIR, args.type)
    selected_bronze = []

    if args.year is not None and args.quarter is not None:
        for d in bronze_folder:
            if d['year'] == args.year and d['quarter'] == args.quarter:
                selected_bronze.append(d)
    else:
        selected_bronze = quarter_sort(bronze_folder, args.n_quarter)

    if not selected_bronze:
        raise ValueError(f"No data for {args.year} Q {args.quarter} type {args.type} in bronze folder")

    for d in selected_bronze:
        silver_path = Path(f"data/silver/ookla_idn/type={d['type']}/year={d['year']}/quarter={d['quarter']}")
        out_path = f"{silver_path}/data.parquet"
        src_path = f"data/bronze/ookla/type={d['type']}/year={d['year']}/quarter={d['quarter']}/*.parquet"

        if args.dry_run:
            logger.info("[dry-run] %s %s Q%s: %s -> %s", d['type'], d['year'], d['quarter'], src_path, out_path)
            continue

        silver_path.mkdir(parents=True, exist_ok=True)
        build_silver(con, src_path, out_path)
        
        n_rows, total_tests = con.sql(
            f"SELECT COUNT(*), SUM(tests) FROM read_parquet('{out_path}')"
        ).fetchall()[0]
        logger.info("Silver %s %s Q%s: %d baris, tests %d", d['type'], d['year'], d['quarter'], n_rows, total_tests)

if __name__ == "__main__":
    main()
