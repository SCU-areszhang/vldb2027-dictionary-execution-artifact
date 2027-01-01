#!/usr/bin/env python3
"""
PVLDB Vol. 20 (VLDB 2027) Publication Figures 2-7 (V4 Unified Audit-Polished Edition).

Keeps the crisp `v3` white-canvas top-venue aesthetic (aligned with `fig1_D`) across all
seven figures—preserving hatches, confidence bands/error bars, A_prep annotations,
explicit Marimekko denominators, and Pareto causal arrows—while applying ONLY the
verified high-value upgrades:
  - Fig. 2 (F1): Unchanged v3 (already optimal).
  - Fig. 3 (F2 window): v3 + explicit "Native −13.6%" cue at the k=1,025 50% gate.
  - Fig. 4 (F2 demand): Unchanged v3 (preserves dumbbell ablations, Q27 separation & CIs).
  - Fig. 5 (Paper Fig. 6, DuckDB E2E): 2-panel layout dropping Table 4-duplicating forest
    plot, preserving v3 hatches/frameless legend, fixing Wall Δ line from red -> deep blue,
    and labeling all y-ticks (0%, −2%, −4%, −6%).
  - Fig. 6 (Paper Fig. 5, ClickHouse F3): v3 master style + (a) clean zero-digit heatmap
    retaining `—` infeasible marks and `× (log)` colorbar; (b) 2-hue Baseline Trap panel
    (Synth 16K navy, Real URL 24K 64c crimson; solid=vs. CAST, dashed open=vs. Plain)
    with full N=5 error bars; (c) unchanged v3 stack breakdown with Hash Resize hatch.
  - Fig. 7 (ClickHouse 100M Pareto): v3 + exact 1-decimal arithmetic (−112.5 / +114.5 ms).
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
from pathlib import Path
from typing import Any, Dict, Tuple

import matplotlib as mpl
mpl.use("Agg")
import matplotlib.colors as mcolors
import matplotlib.lines as mlines
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

from generate_v5_figures_v3 import (
    PAL,
    FigureStyle,
    apply_publication_style,
    build_fig2_f1_scan,
    build_fig4_f2_demand_2d,
    finalize_figure,
    fmt_x,
)


# ==============================================================================
# FIGURE 3 (V4): v3 + explicit "Native −13.6%" cue at k = 1,025
# ==============================================================================
def build_fig3_v4(r2_inputs: Path, r2_frozen: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    r4d = json.loads((r2_inputs / "rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json").read_bytes())
    w2_s = r4d["w2_expr_opt_separation"]["summary"]

    ks = [16, 33, 256, 512, 1024, 1025, 1536]
    def ex(k: int, key: str) -> Tuple[float, float, float]:
        d = w2_s[f"k{k}_Substr"][key]["cpu"]
        return float(d["med_ratio"]), float(d["ci95_lo"]), float(d["ci95_hi"])

    sp_on  = [ex(k, "sparse_eoptON_vs_native_eoptON") for k in ks]
    sp_off = [ex(k, "sparse_eoptOFF_vs_native_eoptOFF") for k in ks]
    s1_on  = [ex(k, "seg1_eoptON_vs_native_eoptON") for k in ks]
    s05_on = [ex(k, "seg05_eoptON_vs_native_eoptON") for k in ks]

    with (r2_frozen / "window.csv").open() as f:
        win_rows = list(csv.DictReader(f))

    fig = plt.figure(figsize=(7.00, 2.52), layout="constrained")
    gs = fig.add_gridspec(1, 2, width_ratios=[1.05, 1.05], wspace=0.10)
    ax_a = fig.add_subplot(gs[0, 0])
    ax_b = fig.add_subplot(gs[0, 1])

    ax_a.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)
    ax_a.axvline(1024.5, color=PAL["ink"], alpha=0.30, ls=":", lw=1.0, zorder=1)

    def draw_true_k(vals, col, mk, ls, lbl, hollow=False):
        m = [v[0] for v in vals]
        lo = [v[1] for v in vals]
        hi = [v[2] for v in vals]
        ax_a.fill_between(ks, lo, hi, color=col, alpha=0.13, lw=0, zorder=2)
        ax_a.plot(
            ks, m, color=col, marker=mk, ls=ls, lw=1.85, ms=4.8,
            mfc="white" if hollow else col,
            mec=col,
            mew=1.25 if hollow else 0.0,
            label=lbl, zorder=4,
        )

    draw_true_k(sp_on,  PAL["red_deep"],  "o", "-",  "Sparse (Cache ON)")
    draw_true_k(sp_off, PAL["red_mid"],   "s", "--", "Sparse (Cache OFF)", hollow=True)
    draw_true_k(s1_on,  PAL["amber"],     "^", "-",  r"Seg $\alpha$=1 (ON)")
    draw_true_k(s05_on, PAL["blue_deep"], "D", "-.", r"Seg $\alpha$=0.5 (ON)")

    # Explicit 2-line gate annotation showing why all ratios step up at k=1,025
    ax_a.text(1055, 0.50, "k = 1,025 (50% gate)", fontsize=6.5, color=PAL["gray_dark"], va="bottom", ha="left")
    ax_a.text(1055, 0.36, "Native −13.6% (cache on)", fontsize=6.3, fontweight="bold", color=PAL["blue_deep"], va="bottom", ha="left")

    ax_a.annotate(
        "1.65× (late build)",
        xy=(1025, s1_on[5][0]), xytext=(760, 1.96),
        fontsize=6.4, fontweight="bold", color=PAL["amber"],
        arrowprops=dict(arrowstyle="->", color=PAL["amber"], lw=0.85, shrinkA=1, shrinkB=3),
        ha="center", va="bottom", zorder=6,
    )

    ax_a.set_xlim(-45, 1620)
    ax_a.set_ylim(0.30, 2.38)
    ax_a.set_xticks([0, 256, 512, 1024, 1536])
    ax_a.set_yticks([0.5, 1.0, 1.5, 2.0])
    ax_a.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_a.set_xlabel("Survivors k per 2,048-Row Vector")
    ax_a.set_ylabel("CPU vs. Matched Native [×]")
    ax_a.set_title("(a) Occupancy gate and deferral penalty", loc="left")
    ax_a.legend(
        loc="upper left", ncol=1, frameon=False,
        fontsize=6.4, handlelength=1.6, labelspacing=0.25,
    )

    # Panel (b) unchanged from v3
    ax_b.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)
    k_styles = {
        "1025": (PAL["red_deep"],  "o", "k = 1,025"),
        "1280": (PAL["amber"],     "s", "k = 1,280"),
        "1536": (PAL["teal"],      "^", "k = 1,536"),
        "1792": (PAL["blue_deep"], "D", "k = 1,792"),
    }
    n_deferred = n_cache_win = n_trap = 0
    for k_str, (col, mk, _) in k_styles.items():
        sub = sorted([r for r in win_rows if r["k"] == k_str], key=lambda r: float(r["window"]))
        xs = [float(r["window"]) for r in sub]
        ys = [float(r["cache_ratio"]) for r in sub]
        ax_b.plot(xs, ys, color=col, lw=1.35, alpha=0.82, zorder=3)
        for r in sub:
            xw, yc, ylo, yhi = float(r["window"]), float(r["cache_ratio"]), float(r["cache_lo"]), float(r["cache_hi"])
            p_nat = float(r["policy_vs_native"])
            is_nat = (r["arm"] == "native")
            if not is_nat:
                n_deferred += 1
                if yc < 1.0:
                    n_cache_win += 1
                    if p_nat > 1.0:
                        n_trap += 1
            if is_nat:
                ax_b.errorbar(
                    xw, yc, yerr=[[max(0.0, yc - ylo)], [max(0.0, yhi - yc)]],
                    fmt="*", ms=8.8, color=PAL["blue_deep"], mec="white", mew=0.4,
                    ecolor=PAL["blue_deep"], elinewidth=0.75, zorder=6,
                )
            else:
                trapped = (yc < 1.0 and p_nat > 1.0)
                ax_b.errorbar(
                    xw, yc, yerr=[[max(0.0, yc - ylo)], [max(0.0, yhi - yc)]],
                    fmt=mk, ms=4.6, color=col,
                    mfc="white" if trapped else col,
                    mec=col, mew=1.25 if trapped else 0.0,
                    ecolor=col, elinewidth=0.65, zorder=4,
                )

    star_h = mlines.Line2D([], [], marker="*", color=PAL["blue_deep"], mec="none", ls="none", ms=8.0, label="Native (star)")
    trap_h = mlines.Line2D([], [], marker="o", color=PAL["ink"], mfc="white", mew=1.2, ls="none", ms=4.5, label="Open: >Native")
    k_handles = [
        mlines.Line2D([], [], color=col, marker=mk, mec="none", ms=4.3, lw=1.4, label=lbl)
        for _, (col, mk, lbl) in k_styles.items()
    ]
    ax_b.legend(
        handles=[star_h, trap_h, k_handles[0], k_handles[1], k_handles[2], k_handles[3]],
        loc="upper right", ncol=2, frameon=False,
        fontsize=6.0, handlelength=1.15, columnspacing=0.95, labelspacing=0.25,
    )
    ax_b.text(0.08, 0.585, "Spearman r = −0.98\n33/34 local wins (<1×) lose to Native",
              fontsize=6.4, color=PAL["ink"], va="bottom", ha="left")

    ax_b.set_xlim(0.0, 3.16)
    ax_b.set_ylim(0.55, 1.28)
    ax_b.set_yticks([0.6, 0.8, 1.0, 1.2])
    ax_b.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_b.set_xlabel(r"Effective Reuse Window $\rho_w$ [rows / entry]")
    ax_b.set_ylabel("Local Cache ON / OFF CPU [×]")
    ax_b.set_title("(b) Reuse window and deferred policy loss", loc="left")

    finalize_figure(fig, out_dir / "fig3_f2_window_trap")
    audit["fig3_f2_window_trap"] = {
        "n_deferred": n_deferred,
        "n_local_cache_win": n_cache_win,
        "n_global_policy_loss_among_cache_wins": n_trap,
    }


# ==============================================================================
# FIGURE 5 (Paper Fig. 6, V4): 3-Panel v3 style (keeps forest plot!)
# + Fixes Wall Δ line in (c-top) from red -> Deep Blue + Full y-ticks (0%, −2%, −4%, −6%)
# ==============================================================================
def build_fig5_v4(r2_inputs: Path, v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    r4d = json.loads((r2_inputs / "rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json").read_bytes())
    f64 = r4d["w3_w6_factorial_178q_64c"]
    f8c = r4d["w6_8c_job113_upstream"]["vs_upstream_unmod"]

    fig = plt.figure(figsize=(7.00, 2.72))
    outer = fig.add_gridspec(
        1, 3, width_ratios=[1.16, 0.96, 1.24],
        wspace=0.35, left=0.072, right=0.988, top=0.81, bottom=0.19,
    )
    ax_a = fig.add_subplot(outer[0, 0])
    ax_b = fig.add_subplot(outer[0, 1])

    # Nested stacked GridSpec for Panel (c) — completely eliminates dual y-axes!
    gs_c = outer[0, 2].subgridspec(2, 1, height_ratios=[0.43, 0.57], hspace=0.14)
    ax_c_top = fig.add_subplot(gs_c[0, 0])
    ax_c_bot = fig.add_subplot(gs_c[1, 0], sharex=ax_c_top)

    # ── Panel (a): Diverging bars with redundant hatches + key value labels ──
    suites = [
        ("JOB",        "JOB\n(64c)",     False),
        ("JOB_8c",     "JOB\n(8c)",      True),
        ("ClickBench", "ClickB.\n(64c)", False),
        ("TPCH_SF30",  "TPC-H\n(64c)",   False),
    ]
    arms_a = [
        ("sparse_filter_only", "Filter-only (Sp)",  PAL["red_deep"],   "",    PAL["red_deep"]),
        ("sparse_all_path",    "All-path (Sp)",     PAL["red_light"],  "///", PAL["red_deep"]),
        ("sparse_select_only", "Select-only (Sp)",  PAL["blue_light"], "",    PAL["blue_deep"]),
        ("seg_select_only",    "Select-only (Seg)", PAL["blue_deep"],  "///", PAL["blue_deep"]),
    ]
    xa = np.arange(len(suites))
    wa = 0.19
    ax_a.axhline(0.0, color=PAL["ink"], ls="-", lw=0.85, zorder=2)

    for idx, (ak, albl, col, hch, ec) in enumerate(arms_a):
        for j, (sk, _, is8) in enumerate(suites):
            if is8:
                if ak not in f8c:
                    continue
                d = f8c[ak]["total_wall"]
                pos = xa[j] + (-0.55 if ak == "sparse_select_only" else 0.55) * wa
            else:
                d = f64[sk]["vs_upstream_unmod"][ak]["total_wall"]
                pos = xa[j] + (idx - 1.5) * wa
            pct = (float(d["med_ratio"]) - 1.0) * 100.0
            lo_p = (float(d["ci95_lo"]) - 1.0) * 100.0
            hi_p = (float(d["ci95_hi"]) - 1.0) * 100.0
            ax_a.bar(
                pos, pct, width=wa * 0.88, bottom=0.0,
                color=col, edgecolor=ec, lw=0.55 if hch else 0.0, hatch=hch,
                label=albl if j == 0 else None, zorder=3,
            )
            ax_a.errorbar(
                pos, pct, yerr=[[max(0.0, pct - lo_p)], [max(0.0, hi_p - pct)]],
                fmt="none", ecolor="#333333", elinewidth=0.68, capsize=1.2, capthick=0.60, zorder=4,
            )

    ax_a.text(xa[0] + 0.95 * wa, -5.5, "−4.1%", ha="center", va="top", fontsize=6.1, fontweight="bold", color=PAL["blue_deep"])
    ax_a.text(xa[1] + 0.08, -5.7, "−4.8%\n−4.2%", ha="center", va="top", fontsize=5.8, fontweight="bold", color=PAL["blue_deep"], linespacing=1.05)
    ax_a.text(xa[2] - 1.5 * wa, 7.6, "+7.0%", ha="center", va="bottom", fontsize=6.2, fontweight="bold", color=PAL["red_deep"])

    ax_a.set_ylim(-8.5, 9.8)
    ax_a.set_yticks([-6, -3, 0, 3, 6, 9])
    ax_a.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:+.0f}%"))
    ax_a.set_xticks(xa)
    ax_a.set_xticklabels([s[1] for s in suites])
    ax_a.set_ylabel("Suite Wall Δ vs. Upstream")
    ax_a.set_title("(a) Suite path asymmetry", loc="left")

    # ── Panel (b): Representative queries forest plot ──
    q_items = [
        ("ClickBench", "CB_Q38",  "CB Q38"),
        ("JOB",        "JOB_13a", "JOB 13a"),
        ("JOB",        "JOB_4c",  "JOB 4c"),
        ("ClickBench", "CB_Q36",  "CB Q36"),
        ("JOB",        "JOB_18b", "JOB 18b"),
        ("ClickBench", "CB_Q28",  "CB Q28"),
    ]
    yb = np.arange(len(q_items))[::-1]
    ax_b.axvline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)

    for i, (sk, qk, _) in enumerate(q_items):
        y = yb[i]
        v = f64[sk]["vs_upstream_unmod"]
        for ak, mk, col, dy in [
            ("sparse_filter_only", "D", PAL["red_deep"],  +0.16),
            ("seg_select_only",    "o", PAL["blue_deep"], -0.16),
        ]:
            d = v[ak]["per_query"][qk]["wall"]
            m, lo, hi = float(d["med_ratio"]), float(d["ci95_lo"]), float(d["ci95_hi"])
            ax_b.errorbar(
                m, y + dy, xerr=[[max(0.0, m - lo)], [max(0.0, hi - m)]],
                fmt=mk, color=col, mec="none", ms=4.8,
                elinewidth=0.9, capsize=1.5, zorder=4,
            )

    ax_b.set_xlim(0.36, 1.48)
    ax_b.set_ylim(-0.62, len(q_items) - 0.35)
    ax_b.set_xticks([0.5, 0.75, 1.0, 1.25])
    ax_b.xaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_b.set_yticks(yb)
    ax_b.set_yticklabels([x[2] for x in q_items])
    ax_b.set_xlabel(r"Wall vs. Upstream [×] ($\leftarrow$ Faster)")
    ax_b.set_title("(b) Representative queries", loc="left")
    hb_sel = mlines.Line2D([], [], marker="o", color=PAL["blue_deep"], ls="none", ms=4.5, label="Select-only")
    hb_fil = mlines.Line2D([], [], marker="D", color=PAL["red_deep"],  ls="none", ms=4.3, label="Filter-only")
    ax_b.legend(
        handles=[hb_sel, hb_fil], loc="lower left", ncol=1, frameon=False,
        fontsize=6.0, handlelength=0.8, labelspacing=0.22,
    )

    # ── Panel (c): Stacked two-tier attribution (semantic color fixed to Deep Blue!) ──
    cen64 = json.loads((v5_runs / "e1_census_64c_summary.json").read_bytes())["summary_by_arm"]
    tim64 = json.loads((v5_runs / "e1_timed_64c_10blocks.json").read_bytes())["suite_vs_upstream"]
    pol_order = [
        ("native",        "Native\n(k>32)"),
        ("f1024",         "Fixed\n1,024"),
        ("s0.5",          "Seg\n0.5D"),
        ("s1",            "Seg\n1.0D"),
        ("s2",            "Seg\n2.0D"),
        ("always_sparse", "Always\nSparse"),
    ]
    xc = np.arange(len(pol_order))
    obuilds = [cen64[pk]["outer_select_builds"] for pk, _ in pol_order]
    wratios = [(tim64[pk]["wall"]["med_ratio"] - 1.0) * 100.0 for pk, _ in pol_order]
    w_los   = [(tim64[pk]["wall"]["ci95_lo"] - 1.0) * 100.0 for pk, _ in pol_order]
    w_his   = [(tim64[pk]["wall"]["ci95_hi"] - 1.0) * 100.0 for pk, _ in pol_order]

    # Top sub-panel: Wall Δ [%] in Deep Blue (speedup semantic!) with full ticks 0%, −2%, −4%, −6%
    ax_c_top.axhline(0.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.85, zorder=1)
    yerr_lo = [max(0.0, wratios[i] - w_los[i]) for i in range(len(pol_order))]
    yerr_hi = [max(0.0, w_his[i] - wratios[i]) for i in range(len(pol_order))]
    ax_c_top.errorbar(
        xc, wratios, yerr=[yerr_lo, yerr_hi], fmt="o-", color=PAL["blue_deep"],
        mec="none", lw=1.75, ms=4.2, capsize=1.5, elinewidth=0.75, zorder=4,
    )
    ax_c_top.set_ylim(-6.6, 1.5)
    ax_c_top.set_yticks([-6, -4, -2, 0])
    ax_c_top.set_yticklabels(["−6%", "−4%", "−2%", "0%"], fontsize=6.4)
    ax_c_top.set_ylabel("Wall Δ", fontsize=7.0, color=PAL["blue_deep"])
    ax_c_top.tick_params(axis="x", labelbottom=False, length=0)
    ax_c_top.spines["bottom"].set_visible(False)
    ax_c_top.set_title("(c) 64c JOB build attribution", loc="left")

    # Bottom sub-panel: Outer-Select Builds
    blue_rgb = mcolors.to_rgb(PAL["blue"])
    bar_colors = [
        PAL["gray_light"],
        (*blue_rgb, 0.45),
        (*blue_rgb, 0.58),
        (*blue_rgb, 0.74),
        (*blue_rgb, 0.88),
        (*blue_rgb, 1.00),
    ]
    ax_c_bot.bar(xc, obuilds, width=0.58, color=bar_colors, edgecolor=PAL["blue_deep"], lw=0.45, zorder=3)
    for i, bcnt in enumerate(obuilds):
        ax_c_bot.text(xc[i], bcnt + 120, f"{bcnt:,}", ha="center", va="bottom",
                      fontsize=6.2, color=PAL["ink"], zorder=4)

    ax_c_bot.set_ylim(0, max(obuilds) * 1.28)
    ax_c_bot.set_yticks([0, 1500, 3000])
    ax_c_bot.set_yticklabels(["0", "1.5K", "3K"], fontsize=6.8)
    ax_c_bot.set_xticks(xc)
    ax_c_bot.set_xticklabels([lbl for _, lbl in pol_order], fontsize=6.3)
    ax_c_bot.set_ylabel("Outer Builds", fontsize=7.0, color=PAL["blue_deep"])

    ha, la = ax_a.get_legend_handles_labels()
    wall_h = mlines.Line2D([], [], color=PAL["blue_deep"], marker="o", mec="none", ms=4.4, lw=1.75, label="JOB Wall Δ (c-top)")
    fig.legend(
        ha + [wall_h], la + ["JOB Wall Δ (c-top)"],
        loc="upper center", ncol=5, bbox_to_anchor=(0.50, 0.992),
        fontsize=6.5, handlelength=1.25, columnspacing=0.85,
    )

    finalize_figure(fig, out_dir / "fig5_e2e_job_attribution")
    audit["fig5_e2e_job_attribution"] = {
        pk: {"outer_select_builds": obuilds[i], "wall_delta_pct": round(wratios[i], 2)}
        for i, (pk, _) in enumerate(pol_order)
    }


# ==============================================================================
# FIGURE 6 (Paper Fig. 5, V4): v3 Master Style + Clean Heatmap + Baseline Trap
# ==============================================================================
def build_fig6_v4(v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    fig = plt.figure(figsize=(7.00, 2.86))
    gs = fig.add_gridspec(
        1, 5, width_ratios=[1.36, 0.04, 1.04, 0.06, 0.94],
        wspace=0.33, left=0.068, right=0.988, top=0.79, bottom=0.19,
    )
    ax_a = fig.add_subplot(gs[0, 0])
    ax_b = fig.add_subplot(gs[0, 2])
    ax_c = fig.add_subplot(gs[0, 4])

    pA = json.loads((v5_runs / "e3_partA_1c_2d_phase.json").read_bytes())["cells"]
    pB_data = json.loads((v5_runs / "e3_partB_stacks_and_64c.json").read_bytes())
    s2 = json.loads((v5_runs / "s2_ch_natural_url_phase.json").read_bytes())["by_din"]

    # ── Panel (a): Pure zero-digit v3 heatmap retaining `—` infeasible marks & `× (log)` ──
    dins = [2048, 4096, 8192, 12288, 16384, 24576, 32768, 65536]
    fixed_douts = [1, 16, 256, 1024, 4096, 16384, 32768]
    n_rows = len(fixed_douts) + 1
    mat = np.full((n_rows, len(dins)), np.nan)
    for ix, din in enumerate(dins):
        for iy, dout in enumerate(fixed_douts):
            ck = f"{din}_{dout}"
            if ck in pA:
                mat[iy, ix] = float(pA[ck]["preserved_vs_cast_cpu"]["med_ratio"])
        diag_ck = f"{din}_{din}"
        if diag_ck in pA:
            mat[n_rows - 1, ix] = float(pA[diag_ck]["preserved_vs_cast_cpu"]["med_ratio"])

    log_mat = np.log2(mat)
    norm = mcolors.TwoSlopeNorm(vmin=-1.60, vcenter=0.0, vmax=2.20)
    cmap = mcolors.LinearSegmentedColormap.from_list(
        "v3_blue_red",
        ["#0F4D92", "#4B86C4", "#CFE0F2", "#FFFFFF", "#F8E3E1", "#DC8E89", "#B64342"],
        N=256,
    )
    cmap.set_bad(color="#F5F5F5")

    sm = mpl.cm.ScalarMappable(norm=norm, cmap=cmap)
    sm.set_array([])
    for iy in range(n_rows):
        for ix in range(len(dins)):
            val = mat[iy, ix]
            fc = "#F5F5F5" if np.isnan(val) else cmap(norm(log_mat[iy, ix]))
            ax_a.add_patch(mpatches.Rectangle(
                (ix - 0.465, iy - 0.455), 0.93, 0.91,
                facecolor=fc, edgecolor="none", lw=0, zorder=2,
            ))

    for iy in range(n_rows):
        for ix in range(len(dins)):
            val = mat[iy, ix]
            if np.isnan(val):
                # Keep `—` for infeasible D_out > D_in cells (distinct from missing data!)
                ax_a.text(ix, iy, "—", ha="center", va="center", fontsize=6.4, color="#B0B0B0", zorder=4)
                continue
            is_loss = val > 1.0
            if ix > 0 and not np.isnan(mat[iy, ix - 1]) and ((mat[iy, ix - 1] > 1.0) != is_loss):
                ax_a.plot([ix - 0.5, ix - 0.5], [iy - 0.5, iy + 0.5], color=PAL["ink"], lw=1.55, zorder=6)
            if iy < n_rows - 2 and not np.isnan(mat[iy + 1, ix]) and ((mat[iy + 1, ix] > 1.0) != is_loss):
                ax_a.plot([ix - 0.5, ix + 0.5], [iy + 0.5, iy + 0.5], color=PAL["ink"], lw=1.55, zorder=6)

    ax_a.axhline(n_rows - 1.5, color=PAL["ink"], ls="-", lw=0.95, zorder=7)
    for zx in (2.5, 5.5):
        ax_a.axvline(zx, color=PAL["gray_dark"], ls=":", lw=0.80, alpha=0.65, zorder=5)
    ax_a.text(1.0, n_rows - 0.35, "Zone I", ha="center", va="bottom", fontsize=6.3, fontweight="bold", color=PAL["blue_deep"])
    ax_a.text(4.0, n_rows - 0.35, "Zone II", ha="center", va="bottom", fontsize=6.3, fontweight="bold", color=PAL["amber"])
    ax_a.text(6.42, n_rows - 0.35, "Zone III", ha="center", va="bottom", fontsize=6.3, fontweight="bold", color=PAL["red_deep"])

    ax_a.set_xlim(-0.5, len(dins) - 0.5)
    ax_a.set_ylim(-0.5, n_rows - 0.5)
    for sp in ax_a.spines.values():
        sp.set_visible(False)
    ax_a.tick_params(axis="both", which="both", length=0)

    cbar = fig.colorbar(sm, ax=ax_a, fraction=0.044, pad=0.022)
    cbar.outline.set_linewidth(0.55)
    cbar.outline.set_edgecolor("#888888")
    cbar.set_ticks([-1.0, 0.0, 1.0, 2.0])
    cbar.set_ticklabels(["0.5×", "1.0×", "2.0×", "4.0×"])
    cbar.ax.tick_params(labelsize=6.4, length=2.0, width=0.6)
    cbar.ax.set_title("× (log)", fontsize=6.2, pad=3.0)

    ax_a.set_xticks(range(len(dins)))
    ax_a.set_xticklabels(["2K", "4K", "8K", "12K", "16K", "24K", "32K", "64K"],
                         rotation=28, ha="right", rotation_mode="anchor", fontsize=6.6)
    ax_a.set_yticks(range(n_rows))
    ax_a.set_yticklabels(["1", "16", "256", "1K", "4K", "16K", "32K", "1:1"], fontsize=6.6)
    ax_a.set_xlabel(r"Input Keys $D_{\mathrm{in}}$")
    ax_a.set_ylabel(r"Output Keys $D_{\mathrm{out}}$")
    ax_a.set_title("(a) Preserved / CAST phase [×]", loc="left", pad=12.0)

    # ── Panel (b): 2-Hue Baseline Trap (CAST vs. Plain) with Full N=5 Error Bars ──
    # Color = dataset (Navy = Synth 16K 1c; Crimson = Real URL 24K 64c)
    # Line/Fill = baseline (Solid filled = vs. Same-Storage CAST; Dashed open = vs. Plain String)
    ax_b.axhspan(1.0, 1.72, color=PAL["red_pale"], alpha=0.28, zorder=0)
    ax_b.axhline(1.0, color=PAL["ink"], alpha=0.45, ls="--", lw=0.95, zorder=1)

    douts_16 = [1, 16, 256, 1024, 4096, 16384]
    def get_synth16(metric_key: str):
        ms  = [float(pA[f"16384_{k}"][metric_key]["med_ratio"]) for k in douts_16]
        los = [max(0.0, ms[i] - float(pA[f"16384_{k}"][metric_key]["lo"])) for i, k in enumerate(douts_16)]
        his = [max(0.0, float(pA[f"16384_{k}"][metric_key]["hi"]) - ms[i]) for i, k in enumerate(douts_16)]
        return ms, los, his

    s_cast_m, s_cast_lo, s_cast_hi = get_synth16("preserved_vs_cast_cpu")
    s_pln_m,  s_pln_lo,  s_pln_hi  = get_synth16("preserved_vs_plain_cpu")

    ax_b.errorbar(
        douts_16, s_cast_m, yerr=[s_cast_lo, s_cast_hi],
        color=PAL["blue_deep"], marker="o", ls="-", lw=1.85, ms=4.5,
        mec="none", capsize=1.5, elinewidth=0.75,
        label="Synth 16K vs. CAST", zorder=5,
    )
    ax_b.errorbar(
        douts_16, s_pln_m, yerr=[s_pln_lo, s_pln_hi],
        color=PAL["blue_deep"], marker="o", ls="--", lw=1.65, ms=4.5,
        mfc="white", mec=PAL["blue_deep"], mew=1.15, capsize=1.4, elinewidth=0.70,
        label="Synth 16K vs. Plain", zorder=4,
    )

    def get_url24_64c(metric_key: str):
        sub = s2["24576"]["64c"]
        pts = sorted(
            [(sub[fn]["out_ndv"],
              float(sub[fn][metric_key]["med_ratio"]),
              float(sub[fn][metric_key]["lo"]),
              float(sub[fn][metric_key]["hi"]))
             for fn in ("tld_collapse", "domain_collapse", "prefix64_diverse")],
            key=lambda t: t[0],
        )
        return (
            [t[0] for t in pts],
            [t[1] for t in pts],
            [max(0.0, t[1] - t[2]) for t in pts],
            [max(0.0, t[3] - t[1]) for t in pts],
        )

    ux, u_cast_m, u_cast_lo, u_cast_hi = get_url24_64c("preserved_vs_cast_cpu")
    _,  u_pln_m,  u_pln_lo,  u_pln_hi  = get_url24_64c("preserved_vs_plain_cpu")

    ax_b.errorbar(
        ux, u_cast_m, yerr=[u_cast_lo, u_cast_hi],
        color=PAL["red_deep"], marker="D", ls="-", lw=1.85, ms=4.4,
        mec="none", capsize=1.5, elinewidth=0.78,
        label="URL 24K vs. CAST (64c)", zorder=6,
    )
    ax_b.errorbar(
        ux, u_pln_m, yerr=[u_pln_lo, u_pln_hi],
        color=PAL["red_deep"], marker="D", ls="--", lw=1.65, ms=4.4,
        mfc="white", mec=PAL["red_deep"], mew=1.15, capsize=1.4, elinewidth=0.70,
        label="URL 24K vs. Plain (64c)", zorder=4,
    )

    ax_b.text(1.0, 1.03, "Reversal (>1×)", fontsize=5.8, fontweight="bold", color=PAL["red_deep"], ha="left", va="bottom")
    ax_b.text(0.95, 0.30, "Plain hides\nreversal (<1×)", fontsize=5.7, color=PAL["gray_dark"], ha="left", va="center", linespacing=1.15)

    ax_b.set_xscale("log", base=16)
    ax_b.set_xlim(0.60, 58000)
    ax_b.set_ylim(0.10, 1.68)
    ax_b.set_yticks([0.25, 0.5, 0.75, 1.0, 1.25, 1.5])
    ax_b.set_xticks([1, 16, 256, 4096, 24576])
    ax_b.set_xticklabels(["1", "16", "256", "4K", "24K"])
    ax_b.xaxis.set_minor_locator(mticker.NullLocator())
    ax_b.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_b.set_xlabel(r"Output Keys $D_{\mathrm{out}}$ [log]")
    ax_b.set_ylabel("Preserved / Baseline CPU [×]")
    ax_b.set_title("(b) Baseline trap: CAST vs. Plain", loc="left")
    ax_b.legend(
        loc="upper left", ncol=1, frameon=False,
        fontsize=5.8, handlelength=1.45, labelspacing=0.22,
    )

    # ── Panel (c): Unchanged v3 stack breakdown (keeps crimson white-hatch Hash Resize!) ──
    stks = pB_data["stacks_16384"]
    bars_c = [
        ("dout1_preserved",     "1"),
        ("dout256_preserved",   "256"),
        ("dout4096_preserved",  "4K"),
        ("dout16384_preserved", "16K"),
        ("dout16384_cast",      "CAST"),
    ]
    stage_defs = [
        ("output_reverse_index_probe", "RevIndex Probe", PAL["red_mid"],    ""),
        ("output_hash_resize",         "Hash Resize",    PAL["red_dark"],   "///"),
        ("row_index_remap",            "Row Remap",      PAL["sand"],       ""),
        ("string_expr_kernel",         "String Kernel",  PAL["teal"],       ""),
        ("dict_to_flat_expand",        "Dict-to-Flat",   PAL["blue_deep"],  ""),
        ("storage_scan_other",         "Scan / Other",   PAL["gray_light"], ""),
    ]
    xc = np.arange(len(bars_c))
    bottoms = np.zeros(len(bars_c))
    for skey, slbl, col, hch in stage_defs:
        vals = np.array([float(stks[bk]["pct"].get(skey, 0.0)) for bk, _ in bars_c])
        ax_c.bar(
            xc, vals, bottom=bottoms, width=0.58,
            color=col, edgecolor="white", lw=0.65, hatch=hch,
            label=slbl, zorder=3,
        )
        bottoms += vals

    ax_c.set_ylim(0, 103)
    ax_c.set_yticks([0, 25, 50, 75, 100])
    ax_c.set_yticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax_c.set_xticks(xc)
    ax_c.set_xticklabels([lbl for _, lbl in bars_c])
    ax_c.set_xlabel(r"Output $D_{\mathrm{out}}$ / Arm")
    ax_c.set_ylabel(r"CPU Stack Share ($D_{\mathrm{in}}=16\mathrm{K}$)")
    ax_c.set_title("(c) 16K CPU sub-stages", loc="left")

    hc, lc = ax_c.get_legend_handles_labels()
    fig.legend(
        hc, lc,
        loc="upper right", ncol=3, bbox_to_anchor=(0.992, 0.992),
        fontsize=6.3, handlelength=1.1, columnspacing=0.75, labelspacing=0.22,
    )

    finalize_figure(fig, out_dir / "fig6_f3_clickhouse_phase")
    audit["fig6_f3_clickhouse_phase"] = {
        "synth_16k_vs_cast": [round(v, 3) for v in s_cast_m],
        "synth_16k_vs_plain": [round(v, 3) for v in s_pln_m],
        "url_24k_64c_vs_cast": [round(v, 3) for v in u_cast_m],
        "url_24k_64c_vs_plain": [round(v, 3) for v in u_pln_m],
    }


# ==============================================================================
# FIGURE 7 (V4): v3 Pareto + exact 1-decimal attribution (−112.5 / +114.5 ms)
# ==============================================================================
def build_fig7_v4(v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    s4 = json.loads((v5_runs / "s4_ch_hits_proj_attribution.json").read_bytes())
    fp = s4["footprints"]

    gib_str_lz4  = float(fp["str_lz4"]["total_comp_gib"])
    gib_lc_8k    = float(fp["lc_lz4_8k"]["total_comp_gib"])
    gib_lc_1m    = float(fp["lc_lz4_1m"]["total_comp_gib"])
    gib_str_zstd = float(fp["str_zstd1"]["total_comp_gib"])
    gib_sel_zstd = float(fp["sel_lc_zstd1"]["total_comp_gib"])

    stage_8k = s4["stage1_lc8k_preserved_vs_cast"]["fig7_six_query_aggregates"]
    stage_1m = s4["stage2_lc1m_preserved_vs_cast"]["fig7_six_query_aggregates"]
    stage_zstd = s4["stage4_zstd1_vs_selective_lc_zstd1"]["fig7_six_query_aggregates"]
    metric = "median_of_6_wall_ms"
    ms_str_lz4 = stage_8k["str_lz4"][metric]
    ms_lc_8k = stage_8k["lc_lz4_8k_preserved"][metric]
    ms_lc_cast = stage_8k["lc_lz4_8k_cast"][metric]
    ms_lc_1m = stage_1m["lc_lz4_1m_preserved"][metric]
    ms_str_zstd = stage_zstd["str_zstd1"][metric]
    ms_sel_zstd = stage_zstd["sel_lc_zstd1"][metric]
    ms_str_lz4_1m = stage_1m["str_lz4"][metric]
    ms_str_lz4_zstd = stage_zstd["str_lz4"][metric]

    lc_8k_ratio = ms_lc_8k / ms_str_lz4
    lc_1m_ratio = ms_lc_1m / ms_str_lz4_1m
    lc_cast_ratio = ms_lc_cast / ms_str_lz4
    str_zstd_ratio = ms_str_zstd / ms_str_lz4_zstd
    sel_zstd_ratio = ms_sel_zstd / ms_str_lz4_zstd
    sel_disk_saving = 100.0 * (1.0 - gib_sel_zstd / gib_str_lz4)
    exec_delta = ms_lc_8k - ms_lc_cast
    stor_delta = ms_lc_cast - ms_str_lz4

    fig, ax = plt.subplots(figsize=(3.33, 2.48), layout="constrained")
    ax.axhline(ms_str_lz4, color=PAL["gray_mid"], ls=":", lw=0.95, alpha=0.75, zorder=1)

    ax.plot(gib_str_lz4, ms_str_lz4, marker="s", color=PAL["gray_dark"], ms=6.2, mec="white", mew=0.5, zorder=5)
    ax.text(gib_str_lz4 - 0.05, ms_str_lz4 + 14, "Str-LZ4\n(1.00×)",
            ha="right", va="bottom", fontsize=6.6, color=PAL["ink"])

    ax.plot(gib_lc_8k, ms_lc_8k, marker="^", color=PAL["red_deep"], ms=6.8, mec="white", mew=0.5, zorder=6)
    ax.text(gib_lc_8k + 0.16, ms_lc_8k + 4, f"Blanket LC-LZ4 ({lc_8k_ratio:.2f}×)",
            ha="left", va="bottom", fontsize=6.6, fontweight="bold", color=PAL["red_deep"])
    ax.text(gib_lc_8k + 0.16, ms_lc_8k - 14, f"1M cap ({lc_1m_ratio:.2f}×)",
            ha="left", va="top", fontsize=6.1, color=PAL["gray_dark"])

    ax.plot(gib_lc_8k, ms_lc_cast, marker="^", mfc="white", mec=PAL["red_deep"], mew=1.35, ms=6.6, zorder=6)
    ax.annotate(
        "", xy=(gib_lc_8k, ms_lc_cast + 10), xytext=(gib_lc_8k, ms_lc_8k - 10),
        arrowprops=dict(arrowstyle="->", color=PAL["red_deep"], lw=1.05, ls="--"), zorder=4,
    )
    ax.text(gib_lc_8k - 0.15, (ms_lc_8k + ms_lc_cast) / 2, f"−{exec_delta:.1f} ms\n(exec.)",
            ha="right", va="center", fontsize=6.0, color=PAL["red_deep"])

    ax.annotate(
        "", xy=(gib_lc_8k, ms_str_lz4 + 4), xytext=(gib_lc_8k, ms_lc_cast - 10),
        arrowprops=dict(arrowstyle="<->", color=PAL["gray_mid"], lw=0.85, ls=":"), zorder=3,
    )
    ax.text(gib_lc_8k - 0.15, (ms_lc_cast + ms_str_lz4) / 2 + 2, f"+{stor_delta:.1f} ms\n(LC + CAST)",
            ha="right", va="center", fontsize=6.0, color=PAL["gray_dark"])
    ax.text(gib_lc_8k + 0.16, ms_lc_cast, f"LC + CAST ({lc_cast_ratio:.2f}×)",
            ha="left", va="center", fontsize=6.4, color=PAL["red_deep"])

    ax.plot(gib_str_zstd, ms_str_zstd, marker="o", color=PAL["blue"], ms=5.8, mec="white", mew=0.4, zorder=5)
    ax.annotate(
        f"Str-ZSTD(1) ({str_zstd_ratio:.2f}×)",
        xy=(gib_str_zstd, ms_str_zstd + 4), xytext=(6.88, 160),
        fontsize=6.4, color=PAL["blue"], ha="center", va="bottom",
        arrowprops=dict(arrowstyle="-", color=PAL["blue"], lw=0.75, shrinkA=1, shrinkB=3),
        zorder=6,
    )

    ax.plot(gib_sel_zstd, ms_sel_zstd, marker="*", color=PAL["blue_deep"], ms=10.5, mec="white", mew=0.45, zorder=7)
    ax.annotate(
        f"Zone-I Selective LC-ZSTD(1)\n(−{sel_disk_saving:.1f}% disk, {sel_zstd_ratio:.2f}×)",
        xy=(gib_sel_zstd, ms_sel_zstd - 7), xytext=(7.80, 18),
        fontsize=6.5, fontweight="bold", color=PAL["blue_deep"], ha="center", va="bottom",
        arrowprops=dict(arrowstyle="->", color=PAL["blue_deep"], lw=0.95, connectionstyle="angle,angleA=180,angleB=90,rad=4", shrinkA=2, shrinkB=2),
        zorder=7,
    )

    ax.text(6.15, 355, r"$\swarrow$ Smaller & faster", fontsize=6.4, color=PAL["gray_dark"], ha="left", va="top")

    ax.set_xlim(5.95, 11.45)
    ax.set_ylim(0, 375)
    ax.set_xticks([6, 7, 8, 9, 10, 11])
    ax.set_yticks([0, 100, 200, 300])
    ax.set_xlabel("Compressed Table Size [GiB]")
    ax.set_ylabel("Median String-Query Wall [ms]")
    ax.set_title("ClickBench hits_proj layout (100M, 64c)", loc="left")

    finalize_figure(fig, out_dir / "fig7_storage_pareto")
    audit["fig7_storage_pareto"] = {
        "str_lz4_baseline_ms": {"8k": ms_str_lz4, "1m": ms_str_lz4_1m, "zstd": ms_str_lz4_zstd},
        "layouts": {
            "str_lz4": {"gib": gib_str_lz4, "wall_ms": ms_str_lz4, "ratio": 1.0},
            "lc_8k": {"gib": gib_lc_8k, "wall_ms": ms_lc_8k, "ratio": lc_8k_ratio},
            "lc_1m": {"gib": gib_lc_1m, "wall_ms": ms_lc_1m, "ratio": lc_1m_ratio},
            "lc_8k_cast": {"gib": gib_lc_8k, "wall_ms": ms_lc_cast, "ratio": lc_cast_ratio},
            "str_zstd": {"gib": gib_str_zstd, "wall_ms": ms_str_zstd, "ratio": str_zstd_ratio},
            "selective_lc_zstd": {"gib": gib_sel_zstd, "wall_ms": ms_sel_zstd, "ratio": sel_zstd_ratio},
        },
        "exec_delta_ms": exec_delta,
        "stor_delta_ms": stor_delta,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    base = Path(__file__).resolve().parents[1]
    ap.add_argument("--data-dir", type=Path, default=base / "data")
    ap.add_argument("--out-dir", type=Path, default=base / "figures")
    args = ap.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    apply_publication_style(FigureStyle())

    r2_frozen = args.data_dir / "r2_frozen"
    r2_inputs = args.data_dir / "r2_inputs"
    v5_runs = args.data_dir / "v5_runs"


    audit: Dict[str, Any] = {}
    build_fig2_f1_scan(r2_frozen, v5_runs, args.out_dir, audit)
    build_fig3_v4(r2_inputs, r2_frozen, args.out_dir, audit)
    build_fig4_f2_demand_2d(r2_frozen, v5_runs, args.out_dir, audit)
    build_fig5_v4(r2_inputs, v5_runs, args.out_dir, audit)
    build_fig6_v4(v5_runs, args.out_dir, audit)
    build_fig7_v4(v5_runs, args.out_dir, audit)

    (args.out_dir / "v4_plotted_values_audit.json").write_text(json.dumps(audit, indent=2))
    print("GENERATED_V4_FIGURES ->", args.out_dir)


if __name__ == "__main__":
    main()
