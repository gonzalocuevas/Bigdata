from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

RESULTS_DIR = Path("results")
OUT_FIG = Path("figures")

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 7.5,
    "axes.titlesize": 8.0,
    "axes.labelsize": 7.5,
    "xtick.labelsize": 6.6,
    "ytick.labelsize": 6.6,
    "legend.fontsize": 6.8,
    "axes.linewidth": 0.7,
    "grid.linewidth": 0.5,
})

C_SLATE = "#6c7a89"
C_TEAL = "#2a9d8f"

def fmt_sec_short(val: float) -> str:
    return f"{val:.1f}s" if val >= 1.0 else f"{val * 1000:.0f}ms"

h4_dfs = {w: pd.read_csv(RESULTS_DIR / f"h4_{w}.csv") for w in ("2025-04", "2026-04")}
order = ["csv_gz_raw", "parquet_unpart", "parquet_date_part"]
labels = ["CSV.GZ\nraw", "Parquet\nunpart.", "Parquet\ndate part."]
x = np.arange(len(order))
w = 0.36
y_min_log = 0.004

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(3.5, 2.3))

for offset, win, color in ((-w / 2, "2025-04", C_SLATE), (w / 2, "2026-04", C_TEAL)):
    g = h4_dfs[win].groupby("variant").agg(
        t_mean=("runtime_s", "mean"),
        t_std=("runtime_s", "std"),
        mb=("artifact_bytes", lambda s: s.iloc[0] / 1e6),
    ).loc[order]

    means = g["t_mean"].values
    stds = g["t_std"].fillna(0.0).values
    low_err = np.minimum(stds, np.maximum(0.0, means - y_min_log * 1.15))

    ax1.bar(x + offset, means, width=w, yerr=[low_err, stds], capsize=1.6,
            color=color, label=win, error_kw=dict(lw=0.6))
    for xi, m, s in zip(x + offset, means, stds):
        ax1.text(xi, (m + s) * 1.25, fmt_sec_short(m), ha="center", va="bottom",
                 fontsize=5.2, rotation=90)

    ax2.bar(x + offset, g["mb"].values, width=w, color=color, label=win)
    for xi, mb in zip(x + offset, g["mb"].values):
        ax2.text(xi, mb + 70, f"{mb:.0f}", ha="center", va="bottom",
                 fontsize=5.2, rotation=90)

ax1.set_yscale("log")
ax1.set_ylim(y_min_log, 600)
ax1.set_xticks(x)
ax1.set_xticklabels(labels, fontsize=6.0)
ax1.set_ylabel("1-day query time (s, log)")
ax1.set_title("(a) Runtime", pad=4)
ax1.grid(axis="y", which="major", alpha=0.25)

ax2.set_ylim(0, 3150)
ax2.set_xticks(x)
ax2.set_xticklabels(labels, fontsize=6.0)
ax2.set_ylabel("Size (MB)", labelpad=3)
ax2.set_title("(b) Target artifact size", pad=4)
ax2.grid(axis="y", alpha=0.25)

handles, labels_leg = ax1.get_legend_handles_labels()
fig.legend(handles, labels_leg, loc="upper center", bbox_to_anchor=(0.52, 1.0), ncol=2, frameon=False)
fig.subplots_adjust(top=0.79, bottom=0.22, left=0.15, right=0.985, wspace=0.52)

fig.savefig(OUT_FIG / "fig_h4_storage_scan.pdf")
fig.savefig(OUT_FIG / "fig_h4_storage_scan.png", dpi=300)
plt.close(fig)
print("OK — fig_h4_storage_scan regenerada.")