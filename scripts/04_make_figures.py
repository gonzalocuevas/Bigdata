import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

RESULTS_DIR = Path("results")
OUT_FIG = Path("figures")
OUT_FIG.mkdir(exist_ok=True)

# Estilo limpio para columna IEEE (3.5 in)
plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 7.5,
    "axes.titlesize": 8.0,
    "axes.labelsize": 7.5,
    "xtick.labelsize": 6.8,
    "ytick.labelsize": 6.8,
    "legend.fontsize": 6.8,
    "axes.linewidth": 0.7,
    "grid.linewidth": 0.5,
})

C_BLUE = "#1f5a8a"
C_ORANGE = "#d96b27"
C_TEAL = "#2a9d8f"
C_SLATE = "#6c7a89"


def require_file(path: Path) -> Path:
    if not path.exists():
        raise FileNotFoundError(f"Falta el archivo requerido: {path}")
    return path


def save_both(fig: plt.Figure, stem: str):
    fig.savefig(OUT_FIG / f"{stem}.pdf")
    fig.savefig(OUT_FIG / f"{stem}.png", dpi=300)
    plt.close(fig)


def fmt_sec_short(val: float) -> str:
    if val >= 1.0:
        return f"{val:.1f}s"
    return f"{val * 1000:.0f}ms"


def make_h1_breakeven(profiles: dict):
    fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.05), sharey=True)
    qs = np.arange(0, 61)

    for ax, win, title in zip(axes, ("2025-04", "2026-04"), ("(a) 2025-04", "(b) 2026-04")):
        p = profiles[win]
        B = p["build_B_mean_s"]
        r = p["h1_mixed_direct_mean_s"]
        pr = p["h1_mixed_preagg_mean_s"]
        q_star = p["h1_mixed_break_even_Q"]

        ax.plot(qs, qs * r, color=C_BLUE, lw=1.6, label="Direct queries")
        ax.plot(qs, B + qs * pr, color=C_ORANGE, ls="--", lw=1.6, label="Build + sparse preagg.")
        if q_star is not None and q_star <= qs[-1]:
            y_q = B + q_star * pr
            ax.axvline(q_star, color="gray", ls=":", lw=0.9)
            ax.scatter([q_star], [y_q], color="black", s=14, zorder=5)
            ax.annotate(
                f"Q*={q_star}",
                xy=(q_star, y_q),
                xytext=(max(3, q_star - 16), y_q + 14),
                fontsize=6.5,
                arrowprops=dict(arrowstyle="->", lw=0.6, color="black"),
            )
        ax.set_title(title, pad=4)
        ax.set_xlabel("Compatible queries (Q)")
        ax.set_xlim(0, 60)
        ax.set_ylim(0, 52)
        ax.set_xticks([0, 20, 40, 60])
        ax.grid(True, alpha=0.25)

    axes[0].set_ylabel("Cumulative time (s)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.52, 1.0), ncol=2, frameon=False)
    fig.subplots_adjust(top=0.79, bottom=0.21, left=0.13, right=0.98, wspace=0.12)
    save_both(fig, "fig_h1_breakeven")


def make_h1_per_query(profiles: dict, h1_dfs: dict):
    order = ["Q1_daily_od", "Q2_hourly_comuna", "Q3_missing_dest_ua"]
    xlabels = ["Q1\nDaily OD", "Q2\nHrly com.", "Q3\nMiss. $u_a$"]
    x = np.arange(len(order))
    w = 0.36

    fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.15), sharey=True)
    for ax, win, title in zip(axes, ("2025-04", "2026-04"), ("(a) 2025-04", "(b) 2026-04")):
        df = h1_dfs[win]
        g = df.groupby(["query", "mode"])["runtime_s"].agg(["mean", "std"])

        d_mean = [g.loc[(q, "direct"), "mean"] for q in order]
        d_std = [g.loc[(q, "direct"), "std"] for q in order]
        p_mean = [g.loc[(q, "preagg"), "mean"] for q in order]
        p_std = [g.loc[(q, "preagg"), "std"] for q in order]

        ax.bar(x - w / 2, d_mean, width=w, yerr=d_std, capsize=1.8, color=C_BLUE, label="Direct", error_kw=dict(lw=0.6))
        ax.bar(x + w / 2, p_mean, width=w, yerr=p_std, capsize=1.8, color=C_ORANGE, label="Sparse preagg.", error_kw=dict(lw=0.6))

        for i, q in enumerate(order):
            q_star = profiles[win]["h1_per_query"][q]["break_even_Q"]
            top = max(d_mean[i] + d_std[i], p_mean[i] + p_std[i])
            if q_star is not None:
                ax.text(x[i], top + 0.04, f"Q*={q_star}", ha="center", va="bottom", fontsize=5.8)

        ax.set_xticks(x)
        ax.set_xticklabels(xlabels, fontsize=6.4)
        ax.set_title(title, pad=4)
        ax.set_ylim(0, 1.38)
        ax.grid(axis="y", alpha=0.25)

    axes[0].set_ylabel("Query runtime (s)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.52, 1.0), ncol=2, frameon=False)
    fig.subplots_adjust(top=0.80, bottom=0.22, left=0.14, right=0.98, wspace=0.10)
    save_both(fig, "fig_h1_per_query")


def make_h4_storage_scan(h4_dfs: dict):
    order = ["csv_gz_raw", "parquet_unpart", "parquet_date_part"]
    labels = ["CSV.GZ\nraw", "Parquet\nunpart.", "Parquet\ndate part."]
    x = np.arange(len(order))
    w = 0.36

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(3.5, 2.25))
    y_min_log = 0.004

    for offset, win, color in ((-w / 2, "2025-04", C_SLATE), (w / 2, "2026-04", C_TEAL)):
        df = h4_dfs[win]
        g = df.groupby("variant").agg(
            t_mean=("runtime_s", "mean"),
            t_std=("runtime_s", "std"),
            mb=("artifact_bytes", lambda s: s.iloc[0] / 1e6),
        ).loc[order]

        means = g["t_mean"].values
        stds = g["t_std"].fillna(0.0).values
        low_err = np.minimum(stds, np.maximum(0.0, means - y_min_log * 1.15))

        ax1.bar(
            x + offset, means, width=w, yerr=[low_err, stds], capsize=1.6,
            color=color, label=win, error_kw=dict(lw=0.6),
        )
        for xi, m, s in zip(x + offset, means, stds):
            ax1.text(xi, (m + s) * 1.22, fmt_sec_short(m), ha="center", va="bottom", fontsize=5.1, rotation=90)

        ax2.bar(x + offset, g["mb"].values, width=w, color=color, label=win)
        for xi, mb in zip(x + offset, g["mb"].values):
            ax2.text(xi, mb + 45, f"{mb:.0f}", ha="center", va="bottom", fontsize=5.2, rotation=90)

    ax1.set_yscale("log")
    ax1.set_ylim(y_min_log, 220)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=6.2)
    ax1.set_ylabel("1-day query time (s, log)")
    ax1.set_title("(a) Runtime", pad=4)
    ax1.grid(axis="y", which="major", alpha=0.25)

    ax2.set_ylim(0, 2750)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=6.2)
    ax2.set_ylabel("File footprint (MB)")
    ax2.set_title("(b) Target artifact size", pad=4)
    ax2.grid(axis="y", alpha=0.25)

    handles, labels_leg = ax1.get_legend_handles_labels()
    fig.legend(handles, labels_leg, loc="upper center", bbox_to_anchor=(0.52, 1.0), ncol=2, frameon=False)
    fig.subplots_adjust(top=0.80, bottom=0.22, left=0.14, right=0.98, wspace=0.38)
    save_both(fig, "fig_h4_storage_scan")


def make_h2_incremental(h2_df: pd.DataFrame):
    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(3.5, 2.55), sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1.0]},
    )

    ax1.axvspan(10, 13, color="#cfd8e3", alpha=0.45, label="60-bus outage")
    ax2.axvspan(10, 13, color="#cfd8e3", alpha=0.45)

    for mode, label, color, ls in (
        ("full_rebuild", "Full rebuild", C_BLUE, "-"),
        ("incremental", "Incremental", C_ORANGE, "--"),
    ):
        g = h2_df[h2_df["mode"] == mode].groupby("tick")["pub_delay_s"].agg(["mean", "std"])
        mean_ms = g["mean"] * 1000.0
        std_ms = g["std"].fillna(0.0) * 1000.0
        ax1.plot(g.index, mean_ms, ls=ls, color=color, lw=1.6, label=label)
        ax1.fill_between(g.index, mean_ms - std_ms, mean_ms + std_ms, color=color, alpha=0.16)

    ax1.set_ylabel("Publication delay (ms)")
    ax1.set_ylim(0, max(60.0, h2_df["pub_delay_s"].max() * 1000.0 * 1.12))
    ax1.grid(True, alpha=0.25)
    ax1.legend(loc="upper left", frameon=False, fontsize=6.4)

    stale = h2_df[h2_df["mode"] == "incremental"].groupby("tick")["stale_vehicles"].first()
    ax2.plot(stale.index, stale.values, color=C_TEAL, lw=1.4, marker="o", ms=2.4)
    ax2.set_ylabel("Stale (>120 s)")
    ax2.set_xlabel("Simulated minute (tick)")
    ax2.set_xticks(range(0, 20, 2))
    ax2.set_ylim(-5, 78)
    ax2.set_yticks([0, 30, 60])
    ax2.grid(True, alpha=0.25)

    fig.subplots_adjust(top=0.96, bottom=0.16, left=0.15, right=0.97, hspace=0.16)
    save_both(fig, "fig_h2_incremental")


def print_summary_for_latex(profiles: dict, h1_dfs: dict, h4_dfs: dict, h2_df: pd.DataFrame, h2_mem: pd.DataFrame):
    print("\n" + "=" * 72)
    print("VALORES EXACTOS (MEDIA ± STD) PARA TABLAS LATEX (PASO 5)")
    print("=" * 72)

    for win in ("2025-04", "2026-04"):
        p = profiles[win]
        b_arr = np.array(p["build_B_times_s"])
        print(f"\n--- {win} ---")
        print(f"  Build B: {b_arr.mean():.3f} ± {b_arr.std(ddof=1):.3f} s | Sparse: {p['sparse_overhead_bytes']/1e6:.2f} MB")
        print(f"  H4 (target={p['target_date']}):")
        for v in ("csv_gz_raw", "parquet_unpart", "parquet_date_part"):
            sub = h4_dfs[win][h4_dfs[win]["variant"] == v]
            mb = sub["artifact_bytes"].iloc[0] / 1e6
            print(f"    {v:18s}: {sub['runtime_s'].mean():.3f} ± {sub['runtime_s'].std(ddof=1):.3f} s | {mb:.2f} MB")
        print("  H1:")
        for q in ("Q1_daily_od", "Q2_hourly_comuna", "Q3_missing_dest_ua"):
            sd = h1_dfs[win][(h1_dfs[win]["query"] == q) & (h1_dfs[win]["mode"] == "direct")]["runtime_s"]
            sp = h1_dfs[win][(h1_dfs[win]["query"] == q) & (h1_dfs[win]["mode"] == "preagg")]["runtime_s"]
            qs = p["h1_per_query"][q]["break_even_Q"]
            print(f"    {q:18s}: dir={sd.mean():.3f}±{sd.std(ddof=1):.3f}s | pre={sp.mean():.3f}±{sp.std(ddof=1):.3f}s | Q*={qs}")
        print(f"    MIXED             : r={p['h1_mixed_direct_mean_s']:.3f}s | p={p['h1_mixed_preagg_mean_s']:.3f}s | Q*={p['h1_mixed_break_even_Q']}")

    print("\n--- H2 (6,000 buses/min, 20 ticks, 5 reps) ---")
    for mode in ("full_rebuild", "incremental"):
        sub = h2_df[h2_df["mode"] == mode]
        t19 = sub[sub["tick"] == 19]
        cum_cpu = sub.groupby("rep")["cpu_s"].sum()
        mem19 = h2_mem[(h2_mem["mode"] == mode) & (h2_mem["tick"] == 19)].iloc[0]
        print(
            f"  {mode:13s}: cum_cpu={cum_cpu.mean():.3f}±{cum_cpu.std(ddof=1):.3f}s | "
            f"t19_pub={t19['pub_delay_s'].mean()*1000:.2f}±{t19['pub_delay_s'].std(ddof=1)*1000:.2f}ms | "
            f"t19_mem={mem19['current_mb']:.2f}/{mem19['peak_mb']:.2f} MB"
        )


def main():
    profiles = {}
    h1_dfs = {}
    h4_dfs = {}
    for win in ("2025-04", "2026-04"):
        with require_file(RESULTS_DIR / f"profiling_{win}.json").open(encoding="utf-8") as f:
            profiles[win] = json.load(f)
        h1_dfs[win] = pd.read_csv(require_file(RESULTS_DIR / f"h1_{win}.csv"))
        h4_dfs[win] = pd.read_csv(require_file(RESULTS_DIR / f"h4_{win}.csv"))

    h2_df = pd.read_csv(require_file(RESULTS_DIR / "h2_timings.csv"))
    h2_mem = pd.read_csv(require_file(RESULTS_DIR / "h2_memory.csv"))

    make_h1_breakeven(profiles)
    make_h1_per_query(profiles, h1_dfs)
    make_h4_storage_scan(h4_dfs)
    make_h2_incremental(h2_df)

    print_summary_for_latex(profiles, h1_dfs, h4_dfs, h2_df, h2_mem)
    print("\nOK — 4 figuras (.pdf y .png) generadas en figures/")


if __name__ == "__main__":
    main()