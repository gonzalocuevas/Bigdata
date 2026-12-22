import csv
import gc
import random
import time
import tracemalloc
from pathlib import Path

RESULTS_DIR = Path("results")
RESULTS_DIR.mkdir(exist_ok=True)

FLEET_SIZE = 6000
INTERVAL_S = 60
TICKS = 20            # 20 minutos simulados
DUP_RATE = 0.05       # 5% duplicados exactos (mismo event_id)
LATE_RATE = 0.05      # 5% eventos viejos tardíos (nuevo event_id, event_time pasado)
STALE_LIMIT_S = 120   # umbral propuesto en Sec. VI.C
SILENT_IDS = set(range(60))         # 1% de la flota en silencio temporal
SILENT_TICKS = {10, 11, 12, 13}     # dispara age > 120 s en ticks 12 y 13
REPEATS = 5
SEED = 42


def generate_batches(seed: int):
    rng = random.Random(seed)
    payload = "p" * 420  # ~500 bytes aproximados junto con metadatos
    batches = []
    dup_pool = []
    eid = 0

    for tick in range(TICKS):
        t_now = tick * INTERVAL_S
        batch = []

        # Eventos frescos del tick
        for vid in range(FLEET_SIZE):
            if tick in SILENT_TICKS and vid in SILENT_IDS:
                continue
            eid += 1
            batch.append((eid, vid, t_now, 1, t_now, payload))

        dup_pool.extend(batch[:500])

        # Inyectar duplicados exactos
        n_dup = int(FLEET_SIZE * DUP_RATE)
        batch.extend(rng.choices(dup_pool, k=n_dup))

        # Inyectar eventos tardíos con event_time anterior
        if tick > 0:
            n_late = int(FLEET_SIZE * LATE_RATE)
            active_vids = [v for v in range(FLEET_SIZE) if not (tick in SILENT_TICKS and v in SILENT_IDS)]
            for _ in range(n_late):
                eid += 1
                vid = rng.choice(active_vids)
                lag = rng.choice([60, 120, 180])
                t_old = max(0, t_now - lag)
                batch.append((eid, vid, t_old, 1, t_now, payload))

        rng.shuffle(batch)
        batches.append((tick, t_now, batch))

    return batches


def run_full_rebuild(batches, track_mem: bool = False):
    all_events = []
    metrics = []
    checkpoints = {} if not track_mem else None

    if track_mem:
        gc.collect()
        tracemalloc.start()

    for tick, t_now, batch in batches:
        t_wall0 = time.perf_counter()
        t_cpu0 = time.process_time()

        all_events.extend(batch)
        seen = set()
        state = {}
        dup_ignored = 0
        late_ignored = 0

        for eid, vid, t_ev, rev, _t_ing, payload in all_events:
            if eid in seen:
                dup_ignored += 1
                continue
            seen.add(eid)
            cur = state.get(vid)
            if cur is None or (t_ev, rev, eid) > (cur[0], cur[1], cur[2]):
                state[vid] = (t_ev, rev, eid, payload)
            else:
                late_ignored += 1

        cpu_s = time.process_time() - t_cpu0
        wall_s = time.perf_counter() - t_wall0
        stale = sum(1 for v in state.values() if (t_now - v[0]) > STALE_LIMIT_S)

        cur_b, peak_b = tracemalloc.get_traced_memory() if track_mem else (0, 0)
        if not track_mem:
            checkpoints[tick] = (dict(state), dup_ignored, late_ignored, stale)

        metrics.append((tick, cpu_s, wall_s, cur_b, peak_b, len(batch), dup_ignored, late_ignored, stale))

    if track_mem:
        tracemalloc.stop()

    return metrics, checkpoints


def run_incremental(batches, track_mem: bool = False):
    seen = set()
    state = {}
    dup_ignored = 0
    late_ignored = 0
    metrics = []
    checkpoints = {} if not track_mem else None

    if track_mem:
        gc.collect()
        tracemalloc.start()

    for tick, t_now, batch in batches:
        t_wall0 = time.perf_counter()
        t_cpu0 = time.process_time()

        for eid, vid, t_ev, rev, _t_ing, payload in batch:
            if eid in seen:
                dup_ignored += 1
                continue
            seen.add(eid)
            cur = state.get(vid)
            if cur is None or (t_ev, rev, eid) > (cur[0], cur[1], cur[2]):
                state[vid] = (t_ev, rev, eid, payload)
            else:
                late_ignored += 1

        cpu_s = time.process_time() - t_cpu0
        wall_s = time.perf_counter() - t_wall0
        stale = sum(1 for v in state.values() if (t_now - v[0]) > STALE_LIMIT_S)

        cur_b, peak_b = tracemalloc.get_traced_memory() if track_mem else (0, 0)
        if not track_mem:
            checkpoints[tick] = (dict(state), dup_ignored, late_ignored, stale)

        metrics.append((tick, cpu_s, wall_s, cur_b, peak_b, len(batch), dup_ignored, late_ignored, stale))

    if track_mem:
        tracemalloc.stop()

    return metrics, checkpoints


def main():
    batches = generate_batches(SEED)
    timing_rows = []

    print(f"Ejecutando H2 ({TICKS} ticks x {FLEET_SIZE} buses, {REPEATS} repeticiones sin tracemalloc)...")
    for rep in range(1, REPEATS + 1):
        m_full, cp_full = run_full_rebuild(batches, track_mem=False)
        m_inc, cp_inc = run_incremental(batches, track_mem=False)

        for tick in range(TICKS):
            assert cp_full[tick] == cp_inc[tick], f"Discrepancia en tick {tick}!"

        for mode_name, metrics in (("full_rebuild", m_full), ("incremental", m_inc)):
            for tick, cpu_s, wall_s, _cb, _pb, batch_n, dup_ign, late_ign, stale in metrics:
                timing_rows.append({
                    "rep": rep,
                    "mode": mode_name,
                    "tick": tick,
                    "cpu_s": cpu_s,
                    "pub_delay_s": wall_s,
                    "batch_size": batch_n,
                    "dup_ignored_cum": dup_ign,
                    "late_ignored_cum": late_ign,
                    "stale_vehicles": stale,
                })

    print("Ejecutando pasada separada de memoria (con tracemalloc)...")
    mem_full, _ = run_full_rebuild(batches, track_mem=True)
    mem_inc, _ = run_incremental(batches, track_mem=True)

    mem_rows = []
    for mode_name, metrics in (("full_rebuild", mem_full), ("incremental", mem_inc)):
        for tick, _cpu, _wall, cur_b, peak_b, _bn, _di, _li, _st in metrics:
            mem_rows.append({
                "mode": mode_name,
                "tick": tick,
                "current_mb": cur_b / 1e6,
                "peak_mb": peak_b / 1e6,
            })

    out_time = RESULTS_DIR / "h2_timings.csv"
    with out_time.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(timing_rows[0].keys()))
        w.writeheader()
        w.writerows(timing_rows)

    out_mem = RESULTS_DIR / "h2_memory.csv"
    with out_mem.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(mem_rows[0].keys()))
        w.writeheader()
        w.writerows(mem_rows)

    # Resumen en consola
    t_last = TICKS - 1
    avg = lambda rows, m, k: sum(r[k] for r in rows if r["mode"] == m and r["tick"] == t_last) / REPEATS
    tot_cpu_full = sum(r["cpu_s"] for r in timing_rows if r["mode"] == "full_rebuild") / REPEATS
    tot_cpu_inc = sum(r["cpu_s"] for r in timing_rows if r["mode"] == "incremental") / REPEATS
    stale_t12 = next(r["stale_vehicles"] for r in timing_rows if r["mode"] == "incremental" and r["tick"] == 12)
    stale_t14 = next(r["stale_vehicles"] for r in timing_rows if r["mode"] == "incremental" and r["tick"] == 14)
    dup_last = next(r["dup_ignored_cum"] for r in timing_rows if r["mode"] == "incremental" and r["tick"] == t_last)
    late_last = next(r["late_ignored_cum"] for r in timing_rows if r["mode"] == "incremental" and r["tick"] == t_last)
    mem_full_last = next(r for r in mem_rows if r["mode"] == "full_rebuild" and r["tick"] == t_last)
    mem_inc_last = next(r for r in mem_rows if r["mode"] == "incremental" and r["tick"] == t_last)

    print("\n" + "-" * 72)
    print(f"RESUMEN H2 (equivalencia exacta OK en los {TICKS} ticks x {REPEATS} reps)")
    print(f"CPU acumulado (20 ticks) | Full: {tot_cpu_full:.3f} s | Incremental: {tot_cpu_inc:.3f} s ({tot_cpu_full / tot_cpu_inc:.1f}x)")
    print(f"Tick {t_last} CPU medio       | Full: {avg(timing_rows, 'full_rebuild', 'cpu_s')*1000:.2f} ms | Incremental: {avg(timing_rows, 'incremental', 'cpu_s')*1000:.2f} ms")
    print(f"Tick {t_last} pub delay medio | Full: {avg(timing_rows, 'full_rebuild', 'pub_delay_s')*1000:.2f} ms | Incremental: {avg(timing_rows, 'incremental', 'pub_delay_s')*1000:.2f} ms")
    print(f"Memoria tick {t_last} (cur / peak) | Full: {mem_full_last['current_mb']:.2f} / {mem_full_last['peak_mb']:.2f} MB | Incremental: {mem_inc_last['current_mb']:.2f} / {mem_inc_last['peak_mb']:.2f} MB")
    print(f"Duplicados ignorados: {dup_last:,} | Tardíos descartados: {late_last:,}")
    print(f"Vehículos obsoletos (>120 s) -> tick 12: {stale_t12} | tick 14 (recuperado): {stale_t14}")
    print(f"Guardado en {out_time} y {out_mem}")


if __name__ == "__main__":
    main()