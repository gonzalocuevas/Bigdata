import argparse
import csv
import json
import platform
import shutil
import sys
import time
from pathlib import Path
import duckdb
import psutil

RAW_DIR = Path("data/raw")
PARQUET_DIR = Path("data/parquet")
RESULTS_DIR = Path("results")
PARQUET_DIR.mkdir(parents=True, exist_ok=True)
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

WINDOWS = {
    "2026-04": RAW_DIR / "Viajes_2026-04" / "Tabla de Viajes",
    "2025-04": RAW_DIR / "Viajes_2025-04" / "viajes",
}

THEORETICAL_CUBE = 777 * 777 * 48  # 28,978,992 celdas/día/modo
REQUIRED_COLS = [
    "tipodia",
    "factor_expansion",
    "n_etapas",
    "tiempo_inicio_viaje",
    "tiempo_fin_viaje",
    "mediahora_inicio_viaje",
    "periodo_inicio_viaje",
    "comuna_inicio_viaje",
    "comuna_fin_viaje",
    "zona_inicio_viaje",
    "zona_fin_viaje",
    "modos",
    "ultimaetapaconbajada",
    "entrada",
    "te0",
    "egreso",
    "tviaje2",
]


def dir_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def q_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def file_list_sql(paths: list[Path]) -> str:
    return "[" + ", ".join(sql_str(p.resolve().as_posix()) for p in paths) + "]"


def clean_dash(col_expr: str) -> str:
    return f"NULLIF(NULLIF(TRIM({col_expr}), ''), '-')"


def build_norm_select(release_id: str, files_sql: str, col_map: dict[str, str]) -> str:
    c = lambda name: q_ident(col_map[name])
    raw_dest = f"TRIM({c('zona_fin_viaje')})"
    dest_missing = (
        f"({raw_dest} IS NULL OR UPPER({raw_dest}) IN "
        f"('', '-', '0', '-1', 'NA', 'NULL', 'SIN INFO', 'NONE'))"
    )
    ts_ini = f"TRY_CAST({clean_dash(c('tiempo_inicio_viaje'))} AS TIMESTAMP)"
    ts_fin = f"TRY_CAST({clean_dash(c('tiempo_fin_viaje'))} AS TIMESTAMP)"
    dur_s = f"TRY_CAST({clean_dash(c('tviaje2'))} AS DOUBLE)"
    overhead_s = (
        f"(COALESCE(TRY_CAST({clean_dash(c('te0'))} AS DOUBLE), 0.0) + "
        f"COALESCE(TRY_CAST({clean_dash(c('entrada'))} AS DOUBLE), 0.0) + "
        f"COALESCE(TRY_CAST({clean_dash(c('egreso'))} AS DOUBLE), 0.0))"
    )
    return f"""
        SELECT
            {sql_str(release_id)} AS release_id,
            SUBSTR({clean_dash(c('tiempo_inicio_viaje'))}, 1, 10) AS service_date,
            {clean_dash(c('tipodia'))} AS tipodia,
            {clean_dash(c('zona_inicio_viaje'))} AS origin_zone,
            CASE WHEN {dest_missing} THEN NULL ELSE {raw_dest} END AS dest_zone,
            {dest_missing} AS is_dest_missing,
            TRY_CAST({clean_dash(c('ultimaetapaconbajada'))} AS INTEGER) AS ultima_con_bajada,
            {clean_dash(c('comuna_inicio_viaje'))} AS origin_comuna,
            {clean_dash(c('comuna_fin_viaje'))} AS dest_comuna,
            TRY_CAST({clean_dash(c('mediahora_inicio_viaje'))} AS INTEGER) AS time_bin,
            COALESCE({clean_dash(c('modos'))}, 'UNKNOWN') AS mode,
            {clean_dash(c('periodo_inicio_viaje'))} AS periodo_inicio,
            TRY_CAST({clean_dash(c('n_etapas'))} AS INTEGER) AS n_etapas,
            {dur_s} AS duration_s,
            CASE WHEN {ts_ini} IS NOT NULL AND {ts_fin} IS NOT NULL
                 THEN DATE_DIFF('second', {ts_ini}, {ts_fin})
                 ELSE NULL END AS elapsed_s,
            {overhead_s} AS overhead_s,
            TRY_CAST({clean_dash(c('factor_expansion'))} AS DOUBLE) AS weight_val
        FROM read_csv(
            {files_sql},
            delim='|',
            header=true,
            all_varchar=true,
            compression='gzip',
            ignore_errors=false,
            quote=''
        )
    """


def check_equivalence(
    con: duckdb.DuckDBPyConnection,
    qname: str,
    sql_dir: str,
    sql_pre: str,
    keys: list[str],
    int_cols: list[str],
    float_cols: list[str],
) -> dict:
    con.execute(f"CREATE OR REPLACE TEMP TABLE _t_dir AS {sql_dir}")
    con.execute(f"CREATE OR REPLACE TEMP TABLE _t_pre AS {sql_pre}")

    n_dir = con.execute("SELECT COUNT(*) FROM _t_dir").fetchone()[0]
    n_pre = con.execute("SELECT COUNT(*) FROM _t_pre").fetchone()[0]
    join_cond = " AND ".join(f"d.{k} IS NOT DISTINCT FROM p.{k}" for k in keys)

    int_mismatch_terms = [
        f"CASE WHEN d.{c} IS DISTINCT FROM p.{c} THEN 1 ELSE 0 END" for c in int_cols
    ]
    float_checks = []
    for c in float_cols:
        tol = f"(1e-9 + 1e-9 * ABS(CAST(p.{c} AS DOUBLE)))"
        float_checks.append(
            f"SUM(CASE WHEN (d.{c} IS NULL) != (p.{c} IS NULL) "
            f"OR (d.{c} IS NOT NULL AND ABS(CAST(d.{c} AS DOUBLE) - CAST(p.{c} AS DOUBLE)) > {tol}) "
            f"THEN 1 ELSE 0 END) AS bad_{c}, "
            f"MAX(CASE WHEN d.{c} IS NOT NULL AND p.{c} IS NOT NULL AND ABS(CAST(p.{c} AS DOUBLE)) > 0 "
            f"THEN ABS(CAST(d.{c} AS DOUBLE) - CAST(p.{c} AS DOUBLE)) / ABS(CAST(p.{c} AS DOUBLE)) "
            f"ELSE 0.0 END) AS max_rel_{c}"
        )

    unmatched_expr = (
        f"SUM(CASE WHEN d.{keys[0]} IS NULL AND p.{keys[0]} IS NOT NULL THEN 1 "
        f"WHEN p.{keys[0]} IS NULL AND d.{keys[0]} IS NOT NULL THEN 1 ELSE 0 END)"
    )
    int_expr = " + ".join(int_mismatch_terms) if int_mismatch_terms else "0"
    select_parts = [
        f"{unmatched_expr} AS unmatched_keys",
        f"SUM({int_expr}) AS int_mismatches",
    ] + float_checks

    row = con.execute(
        f"SELECT {', '.join(select_parts)} FROM _t_dir d FULL OUTER JOIN _t_pre p ON {join_cond}"
    ).fetchone()
    con.execute("DROP TABLE _t_dir")
    con.execute("DROP TABLE _t_pre")

    unmatched = int(row[0] or 0)
    int_bad = int(row[1] or 0)
    float_bad = {}
    max_rel = {}
    idx = 2
    for c in float_cols:
        float_bad[c] = int(row[idx] or 0)
        max_rel[c] = float(row[idx + 1] or 0.0)
        idx += 2

    passed = (
        n_dir == n_pre
        and unmatched == 0
        and int_bad == 0
        and all(v == 0 for v in float_bad.values())
    )
    if not passed:
        raise AssertionError(
            f"[{qname}] FALLO equivalencia: rows {n_dir} vs {n_pre}, "
            f"unmatched={unmatched}, int_bad={int_bad}, float_bad={float_bad}"
        )
    return {
        "query": qname,
        "groups": n_dir,
        "passed": passed,
        "max_rel_err": max_rel,
    }


def run_window(window_id: str, repeats: int):
    win_dir = WINDOWS[window_id]
    gz_files = sorted(win_dir.glob("*.viajes.csv.gz"))
    if not gz_files:
        raise FileNotFoundError(f"No se encontraron *.viajes.csv.gz en {win_dir}")

    print("\n" + "=" * 72)
    print(f"VENTANA: {window_id} ({len(gz_files)} archivos .csv.gz)")
    for p in gz_files:
        print(f"  - {p.name}: {p.stat().st_size / (1024 * 1024):.2f} MB")

    files_sql = file_list_sql(gz_files)
    con = duckdb.connect()
    desc = con.execute(
        f"SELECT * FROM read_csv({files_sql}, delim='|', header=true, "
        f"all_varchar=true, compression='gzip', ignore_errors=false, quote='') LIMIT 0"
    ).description
    raw_cols = [d[0] for d in desc]
    col_map = {name.lstrip("\ufeff").strip(): name for name in raw_cols}
    missing = [c for c in REQUIRED_COLS if c not in col_map]
    if missing:
        raise KeyError(f"Faltan columnas esperadas: {missing}")

    norm_select = build_norm_select(window_id, files_sql, col_map)

    p_all = PARQUET_DIR / f"{window_id}_all.parquet"
    p_part = PARQUET_DIR / f"{window_id}_by_date"
    p_od = PARQUET_DIR / f"{window_id}_sparse_od.parquet"
    p_orig = PARQUET_DIR / f"{window_id}_sparse_origin.parquet"

    # 1) Conversión CSV.GZ -> Parquet (sin partición y particionado por fecha)
    print(f"\n[1/4] Convirtiendo .csv.gz -> Parquet ZSTD...")
    t0 = time.perf_counter()
    con.execute(
        f"COPY ({norm_select}) TO {sql_str(p_all.resolve().as_posix())} "
        f"(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    t_to_parquet = time.perf_counter() - t0
    print(f"      Listo en {t_to_parquet:.2f} s ({dir_size_bytes(p_all) / (1024 * 1024):.2f} MB)")

    if p_part.exists():
        shutil.rmtree(p_part)
    t0 = time.perf_counter()
    con.execute(
        f"COPY (SELECT * FROM read_parquet({sql_str(p_all.resolve().as_posix())})) "
        f"TO {sql_str(p_part.resolve().as_posix())} "
        f"(FORMAT PARQUET, PARTITION_BY (service_date), COMPRESSION ZSTD)"
    )
    t_to_part = time.perf_counter() - t0
    print(f"      Particionado listo en {t_to_part:.2f} s ({dir_size_bytes(p_part) / (1024 * 1024):.2f} MB)")

    p_all_sql = sql_str(p_all.resolve().as_posix())

    # 2) Perfilado real
    print(f"\n[2/4] Perfilando dataset completo...")
    basic = con.execute(f"""
        SELECT
            COUNT(*) AS n_rows,
            SUM(CASE WHEN is_dest_missing THEN 1 ELSE 0 END) AS n_dest_miss,
            SUM(CASE WHEN ultima_con_bajada = 0 THEN 1 ELSE 0 END) AS n_ult_0,
            SUM(CASE WHEN is_dest_missing AND ultima_con_bajada = 1 THEN 1 ELSE 0 END) AS n_miss_but_ult1,
            SUM(CASE WHEN NOT is_dest_missing AND ultima_con_bajada = 0 THEN 1 ELSE 0 END) AS n_dest_but_ult0,
            SUM(CASE WHEN weight_val IS NOT NULL THEN 1 ELSE 0 END) AS n_valid_w,
            SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN 1 ELSE 0 END) AS n_valid_dur,
            SUM(CASE WHEN time_bin BETWEEN 0 AND 47 THEN 1 ELSE 0 END) AS n_valid_bin,
            MIN(service_date) AS min_date,
            MAX(service_date) AS max_date,
            MIN(TRY_CAST(origin_zone AS INTEGER)) AS min_oz,
            MAX(TRY_CAST(origin_zone AS INTEGER)) AS max_oz,
            COUNT(DISTINCT origin_zone) AS distinct_oz,
            COUNT(DISTINCT dest_zone) AS distinct_dz,
            COUNT(DISTINCT mode) AS distinct_modes,
            COUNT(DISTINCT time_bin) AS distinct_bins,
            COUNT(DISTINCT service_date) AS distinct_dates
        FROM read_parquet({p_all_sql})
    """).fetchone()

    (
        n_rows, n_dest_miss, n_ult_0, n_miss_but_ult1, n_dest_but_ult0,
        n_valid_w, n_valid_dur, n_valid_bin, min_date, max_date,
        min_oz, max_oz, distinct_oz, distinct_dz, distinct_modes,
        distinct_bins, distinct_dates,
    ) = basic

    # Chequeo empírico de unidades de tviaje2 (segundos vs [min] en .txt)
    unit_chk = con.execute(f"""
        SELECT
            COUNT(*) AS n_checked,
            MEDIAN(duration_s) AS med_tviaje2,
            MEDIAN(elapsed_s) AS med_elapsed_s,
            MEDIAN(duration_s / NULLIF(elapsed_s, 0)) AS med_ratio,
            MEDIAN((duration_s - overhead_s) - elapsed_s) AS med_diff_after_overhead_s
        FROM read_parquet({p_all_sql})
        WHERE duration_s > 0 AND elapsed_s > 0
    """).fetchone()

    # Filas por día (sirve para elegir el día hábil con más filas)
    daily_counts = con.execute(f"""
        SELECT service_date, tipodia, COUNT(*) AS n_rows
        FROM read_parquet({p_all_sql})
        WHERE service_date IS NOT NULL
        GROUP BY service_date, tipodia
        ORDER BY service_date
    """).fetchall()
    target_date = max(daily_counts, key=lambda r: r[2])[0]

    # Top días/modos ocupados (cota: 777^2 * 48 por día y modo)
    occ_by_mode = con.execute(f"""
        SELECT service_date, mode, COUNT(*) AS k_occ
        FROM (
            SELECT DISTINCT service_date, mode, origin_zone, dest_zone, time_bin
            FROM read_parquet({p_all_sql})
            WHERE service_date IS NOT NULL
              AND origin_zone IS NOT NULL
              AND NOT is_dest_missing
              AND time_bin BETWEEN 0 AND 47
        )
        GROUP BY service_date, mode
        ORDER BY k_occ DESC
        LIMIT 10
    """).fetchall()

    # Celdas únicas (o, d, t) por día sumando todos los modos
    occ_all_modes = con.execute(f"""
        SELECT service_date, COUNT(*) AS k_occ_any_mode
        FROM (
            SELECT DISTINCT service_date, origin_zone, dest_zone, time_bin
            FROM read_parquet({p_all_sql})
            WHERE service_date IS NOT NULL
              AND origin_zone IS NOT NULL
              AND NOT is_dest_missing
              AND time_bin BETWEEN 0 AND 47
        )
        GROUP BY service_date
        ORDER BY k_occ_any_mode DESC
    """).fetchall()

    # Códigos distintos de periodo_inicio (documentar cambio 2025 vs 2026)
    period_codes = [
        r[0] for r in con.execute(
            f"SELECT DISTINCT periodo_inicio FROM read_parquet({p_all_sql}) "
            f"WHERE periodo_inicio IS NOT NULL ORDER BY periodo_inicio"
        ).fetchall()
    ]

    # Top 5 valores de destino vacío/anómalo en CSV
    dest_missing_breakdown = con.execute(f"""
        SELECT COALESCE(TRIM({q_ident(col_map['zona_fin_viaje'])}), '<NULL>') AS raw_val, COUNT(*) AS cnt
        FROM read_csv({files_sql}, delim='|', header=true, all_varchar=true, compression='gzip', ignore_errors=false, quote='')
        WHERE TRIM({q_ident(col_map['zona_fin_viaje'])}) IS NULL
           OR UPPER(TRIM({q_ident(col_map['zona_fin_viaje'])})) IN ('', '-', '0', '-1', 'NA', 'NULL', 'SIN INFO', 'NONE')
        GROUP BY raw_val
        ORDER BY cnt DESC
        LIMIT 10
    """).fetchall()

    # 3) H4: Lectura selectiva de 1 día (CSV.GZ vs Parquet sin partición vs Parquet particionado)
    print(f"\n[3/4] Ejecutando H4 (fecha objetivo = {target_date}, {repeats} repeticiones)...")
    part_glob_sql = sql_str((p_part / "**" / "*.parquet").resolve().as_posix())
    target_part_dir = p_part / f"service_date={target_date}"
    target_part_bytes = dir_size_bytes(target_part_dir) if target_part_dir.exists() else 0
    gz_bytes = sum(p.stat().st_size for p in gz_files)
    p_all_bytes = dir_size_bytes(p_all)

    h4_queries = {
        "csv_gz_raw": (
            f"SELECT origin_zone, COUNT(*) AS n FROM ({norm_select}) "
            f"WHERE service_date = {sql_str(target_date)} GROUP BY origin_zone",
            gz_bytes,
        ),
        "parquet_unpart": (
            f"SELECT origin_zone, COUNT(*) AS n FROM read_parquet({p_all_sql}) "
            f"WHERE service_date = {sql_str(target_date)} GROUP BY origin_zone",
            p_all_bytes,
        ),
        "parquet_date_part": (
            f"SELECT origin_zone, COUNT(*) AS n FROM read_parquet({part_glob_sql}, hive_partitioning=true) "
            f"WHERE service_date = DATE {sql_str(target_date)} GROUP BY origin_zone",
            target_part_bytes,
        ),
    }

    # Verificar que los 3 formatos entregan exactamente los mismos conteos
    h4_check_cols = {}
    for variant, (sql, _) in h4_queries.items():
        res = dict(con.execute(sql).fetchall())
        h4_check_cols[variant] = res
    assert (
        h4_check_cols["csv_gz_raw"] == h4_check_cols["parquet_unpart"]
        and h4_check_cols["csv_gz_raw"] == h4_check_cols["parquet_date_part"]
    ), "H4: los tres formatos no devolvieron el mismo resultado!"

    # Verificar pruning en EXPLAIN
    plan_txt = "\n".join(
        r[1] for r in con.execute("EXPLAIN " + h4_queries["parquet_date_part"][0]).fetchall()
    )
    pruned_ok = target_date in plan_txt

    h4_rows = []
    for rep in range(1, repeats + 1):
        for variant, (sql, footprint_bytes) in h4_queries.items():
            c_run = duckdb.connect()
            t0 = time.perf_counter()
            c_run.execute(f"CREATE TEMP TABLE _h4 AS {sql}")
            dt = time.perf_counter() - t0
            cnt_groups = c_run.execute("SELECT COUNT(*) FROM _h4").fetchone()[0]
            c_run.close()
            h4_rows.append({
                "window": window_id,
                "rep": rep,
                "variant": variant,
                "runtime_s": dt,
                "artifact_bytes": footprint_bytes,
                "groups": cnt_groups,
                "pruned_confirmed": pruned_ok if variant == "parquet_date_part" else "",
            })

    # 4) H1: Construcción dispersa (B) + Consultas directas vs preagregadas
    print(f"\n[4/4] Ejecutando H1 (construcción B + 3 consultas x {repeats} repeticiones)...")
    p_od_sql = sql_str(p_od.resolve().as_posix())
    p_orig_sql = sql_str(p_orig.resolve().as_posix())

    build_od_sql = f"""
        SELECT
            release_id, service_date, origin_zone, dest_zone,
            origin_comuna, dest_comuna, time_bin, mode,
            COUNT(*) AS n,
            SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN 1 ELSE 0 END) AS n_dur,
            SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN duration_s ELSE 0.0 END) AS sum_dur,
            SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN duration_s * duration_s ELSE 0.0 END) AS sum_dur2,
            SUM(CASE WHEN weight_val IS NOT NULL THEN 1 ELSE 0 END) AS n_w,
            SUM(CASE WHEN weight_val IS NOT NULL THEN weight_val ELSE 0.0 END) AS sum_w
        FROM read_parquet({p_all_sql})
        WHERE service_date IS NOT NULL
          AND origin_zone IS NOT NULL
          AND NOT is_dest_missing
          AND time_bin BETWEEN 0 AND 47
        GROUP BY release_id, service_date, origin_zone, dest_zone,
                 origin_comuna, dest_comuna, time_bin, mode
    """
    build_orig_sql = f"""
        SELECT
            release_id, service_date, origin_zone, time_bin, mode,
            COUNT(*) AS n_total,
            SUM(CASE WHEN is_dest_missing THEN 1 ELSE 0 END) AS n_unknown
        FROM read_parquet({p_all_sql})
        WHERE service_date IS NOT NULL
          AND origin_zone IS NOT NULL
          AND time_bin BETWEEN 0 AND 47
        GROUP BY release_id, service_date, origin_zone, time_bin, mode
    """

    build_times = []
    for rep in range(1, repeats + 1):
        c_run = duckdb.connect()
        t0 = time.perf_counter()
        c_run.execute(f"COPY ({build_od_sql}) TO {p_od_sql} (FORMAT PARQUET, COMPRESSION ZSTD)")
        c_run.execute(f"COPY ({build_orig_sql}) TO {p_orig_sql} (FORMAT PARQUET, COMPRESSION ZSTD)")
        build_times.append(time.perf_counter() - t0)
        c_run.close()

    sparse_od_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet({p_od_sql})").fetchone()[0]
    sparse_orig_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet({p_orig_sql})").fetchone()[0]
    sparse_bytes = dir_size_bytes(p_od) + dir_size_bytes(p_orig)

    h1_specs = {
        "Q1_daily_od": (
            f"""
            SELECT service_date, origin_zone, dest_zone, mode,
                   COUNT(*) AS n,
                   SUM(CASE WHEN weight_val IS NOT NULL THEN 1 ELSE 0 END) AS n_w,
                   SUM(CASE WHEN weight_val IS NOT NULL THEN weight_val ELSE 0.0 END) AS sum_w
            FROM read_parquet({p_all_sql})
            WHERE service_date IS NOT NULL AND origin_zone IS NOT NULL
              AND NOT is_dest_missing AND time_bin BETWEEN 0 AND 47
            GROUP BY service_date, origin_zone, dest_zone, mode
            """,
            f"""
            SELECT service_date, origin_zone, dest_zone, mode,
                   SUM(n) AS n, SUM(n_w) AS n_w, SUM(sum_w) AS sum_w
            FROM read_parquet({p_od_sql})
            GROUP BY service_date, origin_zone, dest_zone, mode
            """,
            ["service_date", "origin_zone", "dest_zone", "mode"],
            ["n", "n_w"],
            ["sum_w"],
        ),
        "Q2_hourly_comuna": (
            f"""
            SELECT service_date, origin_comuna, dest_comuna,
                   CAST(FLOOR(time_bin / 2.0) AS INTEGER) AS hour_bin, mode,
                   COUNT(*) AS n,
                   SUM(CASE WHEN weight_val IS NOT NULL THEN weight_val ELSE 0.0 END) AS sum_w,
                   SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN duration_s ELSE 0.0 END)
                     / NULLIF(SUM(CASE WHEN duration_s IS NOT NULL AND duration_s >= 0 THEN 1 ELSE 0 END), 0) AS mean_dur_s
            FROM read_parquet({p_all_sql})
            WHERE service_date IS NOT NULL AND origin_zone IS NOT NULL
              AND NOT is_dest_missing AND time_bin BETWEEN 0 AND 47
            GROUP BY service_date, origin_comuna, dest_comuna, hour_bin, mode
            """,
            f"""
            SELECT service_date, origin_comuna, dest_comuna,
                   CAST(FLOOR(time_bin / 2.0) AS INTEGER) AS hour_bin, mode,
                   SUM(n) AS n, SUM(sum_w) AS sum_w,
                   SUM(sum_dur) / NULLIF(SUM(n_dur), 0) AS mean_dur_s
            FROM read_parquet({p_od_sql})
            GROUP BY service_date, origin_comuna, dest_comuna, hour_bin, mode
            """,
            ["service_date", "origin_comuna", "dest_comuna", "hour_bin", "mode"],
            ["n"],
            ["sum_w", "mean_dur_s"],
        ),
        "Q3_missing_dest_ua": (
            f"""
            SELECT origin_zone, time_bin, mode,
                   COUNT(*) AS n_total,
                   SUM(CASE WHEN is_dest_missing THEN 1 ELSE 0 END) AS n_unknown,
                   CAST(SUM(CASE WHEN is_dest_missing THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS u_a
            FROM read_parquet({p_all_sql})
            WHERE service_date IS NOT NULL AND origin_zone IS NOT NULL AND time_bin BETWEEN 0 AND 47
            GROUP BY origin_zone, time_bin, mode
            """,
            f"""
            SELECT origin_zone, time_bin, mode,
                   SUM(n_total) AS n_total,
                   SUM(n_unknown) AS n_unknown,
                   CAST(SUM(n_unknown) AS DOUBLE) / SUM(n_total) AS u_a
            FROM read_parquet({p_orig_sql})
            GROUP BY origin_zone, time_bin, mode
            """,
            ["origin_zone", "time_bin", "mode"],
            ["n_total", "n_unknown"],
            ["u_a"],
        ),
    }

    eq_checks = []
    h1_rows = []
    for qname, (sql_dir, sql_pre, keys, int_cols, float_cols) in h1_specs.items():
        eq = check_equivalence(con, qname, sql_dir, sql_pre, keys, int_cols, float_cols)
        eq_checks.append(eq)
        for rep in range(1, repeats + 1):
            for mode_name, sql in (("direct", sql_dir), ("preagg", sql_pre)):
                c_run = duckdb.connect()
                t0 = time.perf_counter()
                c_run.execute(f"CREATE TEMP TABLE _q AS {sql}")
                dt = time.perf_counter() - t0
                c_run.close()
                h1_rows.append({
                    "window": window_id,
                    "query": qname,
                    "rep": rep,
                    "mode": mode_name,
                    "runtime_s": dt,
                })

    con.close()

    # Guardar salidas
    build_mean = sum(build_times) / len(build_times)
    r_mean = sum(r["runtime_s"] for r in h1_rows if r["mode"] == "direct") / sum(1 for r in h1_rows if r["mode"] == "direct")
    p_mean = sum(r["runtime_s"] for r in h1_rows if r["mode"] == "preagg") / sum(1 for r in h1_rows if r["mode"] == "preagg")
    q_star = int(build_mean // (r_mean - p_mean)) + 1 if r_mean > p_mean else None

    per_query_stats = {}
    for qname in h1_specs:
        rm = sum(r["runtime_s"] for r in h1_rows if r["query"] == qname and r["mode"] == "direct") / repeats
        pm = sum(r["runtime_s"] for r in h1_rows if r["query"] == qname and r["mode"] == "preagg") / repeats
        per_query_stats[qname] = {
            "direct_mean_s": rm,
            "preagg_mean_s": pm,
            "break_even_Q": int(build_mean // (rm - pm)) + 1 if rm > pm else None,
        }

    summary = {
        "window": window_id,
        "environment": {
            "platform": platform.platform(),
            "cpu_threads": psutil.cpu_count(logical=True),
            "ram_gb": round(psutil.virtual_memory().total / 1e9, 2),
            "python": sys.version.split()[0],
            "duckdb": duckdb.__version__,
            "cache_note": "warm OS page cache, fresh DuckDB connection per timed run",
        },
        "files_gz_count": len(gz_files),
        "gz_bytes": gz_bytes,
        "parquet_unpart_bytes": p_all_bytes,
        "parquet_part_total_bytes": dir_size_bytes(p_part),
        "target_date": target_date,
        "target_date_partition_bytes": target_part_bytes,
        "h4_partition_pruning_confirmed": pruned_ok,
        "csv_gz_to_parquet_s": t_to_parquet,
        "parquet_partitioning_s": t_to_part,
        "rows_N": n_rows,
        "missing_dest_count": n_dest_miss,
        "missing_dest_pct": 100.0 * n_dest_miss / n_rows if n_rows else None,
        "ultima_con_bajada_0_count": n_ult_0,
        "missing_dest_but_ult1": n_miss_but_ult1,
        "has_dest_but_ult0": n_dest_but_ult0,
        "missing_dest_raw_breakdown": [{"raw_val": v, "count": c} for v, c in dest_missing_breakdown],
        "valid_weight_rows": n_valid_w,
        "valid_duration_rows": n_valid_dur,
        "valid_time_bin_rows": n_valid_bin,
        "date_range": [min_date, max_date],
        "distinct_dates": distinct_dates,
        "origin_zone_int_range": [min_oz, max_oz],
        "distinct_origin_zones": distinct_oz,
        "distinct_dest_zones": distinct_dz,
        "distinct_modes": distinct_modes,
        "distinct_time_bins": distinct_bins,
        "periodo_inicio_codes": period_codes,
        "duration_unit_check_tviaje2": {
            "n_checked": unit_chk[0],
            "median_tviaje2": unit_chk[1],
            "median_elapsed_s": unit_chk[2],
            "median_ratio_tviaje2_over_elapsed_s": unit_chk[3],
            "median_diff_after_overhead_s": unit_chk[4],
        },
        "daily_counts": [{"date": d, "tipodia": t, "rows": c} for d, t, c in daily_counts],
        "theoretical_cube_per_day_mode": THEORETICAL_CUBE,
        "top_occupied_day_mode": [
            {
                "date": d,
                "mode": m,
                "K_occupied": k,
                "fill_pct": 100.0 * k / THEORETICAL_CUBE,
                "sparsity_pct": 100.0 * (1.0 - k / THEORETICAL_CUBE),
            }
            for d, m, k in occ_by_mode
        ],
        "occupied_all_modes_by_day": [
            {
                "date": d,
                "K_occupied_any_mode": k,
                "fill_pct_vs_single_cube": 100.0 * k / THEORETICAL_CUBE,
            }
            for d, k in occ_all_modes
        ],
        "sparse_od_rows": sparse_od_rows,
        "sparse_origin_rows": sparse_orig_rows,
        "sparse_overhead_bytes": sparse_bytes,
        "build_B_times_s": build_times,
        "build_B_mean_s": build_mean,
        "h1_mixed_direct_mean_s": r_mean,
        "h1_mixed_preagg_mean_s": p_mean,
        "h1_mixed_break_even_Q": q_star,
        "h1_per_query": per_query_stats,
        "h1_equivalence_checks": eq_checks,
    }

    with (RESULTS_DIR / f"profiling_{window_id}.json").open("w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    with (RESULTS_DIR / f"h4_{window_id}.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(h4_rows[0].keys()))
        w.writeheader()
        w.writerows(h4_rows)

    with (RESULTS_DIR / f"h1_{window_id}.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(h1_rows[0].keys()))
        w.writeheader()
        w.writerows(h1_rows)

    # Resumen compacto en consola
    print("\n" + "-" * 72)
    print(f"RESUMEN {window_id}")
    print(f"Filas (N): {n_rows:,} | Fechas: {min_date} .. {max_date} ({distinct_dates} días)")
    print(f"Destinos faltantes: {n_dest_miss:,} ({summary['missing_dest_pct']:.2f}%) | ultimaetapaconbajada=0: {n_ult_0:,}")
    print(f"Rango zonas origen: {min_oz}..{max_oz} | Zonas distintas O/D: {distinct_oz}/{distinct_dz} | Modos: {distinct_modes}")
    print(f"Check unidades tviaje2 -> mediana tviaje2: {unit_chk[1]:.1f} | elapsed_s: {unit_chk[2]:.1f} | ratio: {unit_chk[3]:.3f} | diff tras overhead: {unit_chk[4]:.1f} s")
    print(f"Top (día, modo): {occ_by_mode[0][0]} / mode={occ_by_mode[0][1]} -> K={occ_by_mode[0][2]:,} ({100*occ_by_mode[0][2]/THEORETICAL_CUBE:.4f}% de {THEORETICAL_CUBE:,})")
    print(f"Top día (todos los modos unidos): {occ_all_modes[0][0]} -> K={occ_all_modes[0][1]:,} ({100*occ_all_modes[0][1]/THEORETICAL_CUBE:.4f}%)")
    print(f"Pesos -> .csv.gz: {gz_bytes/1e6:.2f} MB | Parquet: {p_all_bytes/1e6:.2f} MB | Partición {target_date}: {target_part_bytes/1e6:.2f} MB | Sparse: {sparse_bytes/1e6:.2f} MB")
    print(f"H4 pruning confirmado en EXPLAIN: {pruned_ok}")
    for variant in ("csv_gz_raw", "parquet_unpart", "parquet_date_part"):
        t_avg = sum(r["runtime_s"] for r in h4_rows if r["variant"] == variant) / repeats
        print(f"  H4 [{variant}]: {t_avg:.3f} s (media de {repeats})")
    print(f"H1 Build B medio: {build_mean:.3f} s | sparse_od={sparse_od_rows:,} filas | sparse_origin={sparse_orig_rows:,} filas")
    for qname, st in per_query_stats.items():
        print(f"  H1 [{qname}]: direct={st['direct_mean_s']:.3f}s | preagg={st['preagg_mean_s']:.3f}s | Q*={st['break_even_Q']}")
    print(f"H1 mezclado (r={r_mean:.3f}s, p={p_mean:.3f}s) -> Q*={q_star}")
    print(f"Equivalencia exacta e IEEE tol (<=1e-9+1e-9|b|): OK en las 3 consultas.")
    print(f"Guardado en results/profiling_{window_id}.json, h4_{window_id}.csv, h1_{window_id}.csv")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--window", choices=["2026-04", "2025-04", "both"], default="2026-04")
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()

    targets = ["2026-04", "2025-04"] if args.window == "both" else [args.window]
    for w in targets:
        run_window(w, args.repeats)


if __name__ == "__main__":
    main()