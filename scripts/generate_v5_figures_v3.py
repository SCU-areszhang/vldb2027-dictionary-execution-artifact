#!/usr/bin/env python3
"""
PVLDB Vol. 20 (VLDB 2027) Publication Figures 2-7 (V3 Unified Top-Venue Edition).

Synthesizes `figures4papers` clean white-canvas minimalism with `scientific-visualization`
rigor (colorblind-safe Okabe-Ito-compatible semantic palette, zero red-green adjacency,
mandatory redundant encodings via hatches/markers/linestyles, honest diverging baselines
from 1.0x, zero dual y-axes via stacked GridSpec, explicit log-scale labeling, exact
PVLDB print widths 7.00 in / 3.33 in, TrueType pdf.fonttype=42, and S1-S4 integration).
"""
from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import matplotlib as mpl
mpl.use("Agg")
import matplotlib.colors as mcolors
import matplotlib.gridspec as gridspec
import matplotlib.lines as mlines
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np


# ==============================================================================
# Unified Colorblind-Safe Semantic Palette (Zero Red-Green Adjacency)
# ==============================================================================
PAL: Dict[str, str] = {
    "blue_deep":  "#0F4D92",   # Hero / recommended / primary win
    "blue":       "#3775BA",   # Secondary win / Native reference
    "blue_light": "#9DC0E6",   # Companion cool fill
    "blue_pale":  "#DCE8F5",   # Light cool cell / wash
    "red_deep":   "#B64342",   # Regression / waste / ReverseIndex penalty
    "red_dark":   "#842626",   # Hash resize (with hatch)
    "red_mid":    "#D4746F",   # Secondary penalty
    "red_light":  "#E9A6A1",   # Soft companion red (with hatch)
    "red_pale":   "#F7D8D6",   # Pale blush
    "amber":      "#D55E00",   # High-contrast Okabe-Ito vermilion-orange (S1/S2/late build)
    "sand":       "#E8B88A",   # Warm sand (row remap)
    "teal":       "#007C7C",   # High-contrast teal (only separated from red or paired with hatch)
    "gray_dark":  "#525252",   # Baseline marker / secondary ink
    "gray_mid":   "#8C8C8C",   # Muted annotation
    "gray_light": "#D6D6D6",   # Neutral stage / connector
    "ink":        "#1E1E1E",   # Crisp near-black text & axes
}


@dataclass(frozen=True)
class FigureStyle:
    font_size: float = 7.9
    title_size: float = 8.4
    tick_size: float = 7.2
    legend_size: float = 6.8
    axes_linewidth: float = 0.95
    font_family: Tuple[str, ...] = ("Helvetica Neue", "Helvetica", "Arial", "DejaVu Sans", "sans-serif")


def apply_publication_style(style: Optional[FigureStyle] = None) -> None:
    s = style or FigureStyle()
    mpl.rcParams.update({
        "font.family": "sans-serif",
        "font.sans-serif": list(s.font_family),
        "mathtext.fontset": "dejavusans",
        "svg.fonttype": "none",
        "pdf.fonttype": 42,
        "ps.fonttype": 42,
        "font.size": s.font_size,
        "axes.titlesize": s.title_size,
        "axes.titleweight": "bold",
        "axes.titlepad": 6.0,
        "axes.labelsize": s.font_size,
        "axes.labelweight": "normal",
        "axes.labelpad": 4.0,
        "xtick.labelsize": s.tick_size,
        "ytick.labelsize": s.tick_size,
        "legend.fontsize": s.legend_size,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.linewidth": s.axes_linewidth,
        "axes.edgecolor": PAL["ink"],
        "axes.facecolor": "#FFFFFF",
        "figure.facecolor": "#FFFFFF",
        "xtick.color": PAL["ink"],
        "ytick.color": PAL["ink"],
        "text.color": PAL["ink"],
        "xtick.direction": "out",
        "ytick.direction": "out",
        "xtick.major.width": 0.85,
        "ytick.major.width": 0.85,
        "xtick.major.size": 3.0,
        "ytick.major.size": 3.0,
        "xtick.major.pad": 3.0,
        "ytick.major.pad": 2.8,
        "axes.grid": False,
        "legend.frameon": False,
        "legend.handletextpad": 0.45,
        "legend.borderaxespad": 0.20,
        "lines.linewidth": 1.85,
        "lines.markersize": 4.8,
        "hatch.linewidth": 0.55,
    })


def finalize_figure(
    fig: plt.Figure,
    out_path: Path,
    formats: Sequence[str] = ("pdf", "svg", "png"),
    dpi: int = 300,
    close: bool = True,
) -> List[Path]:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    saved: List[Path] = []
    for ext in formats:
        p = out_path.with_suffix(f".{ext}")
        kw: Dict[str, Any] = {"facecolor": "white"}
        if ext in ("png", "jpg", "jpeg", "tif", "tiff"):
            kw["dpi"] = dpi
        fig.savefig(p, **kw)
        saved.append(p)
    if close:
        plt.close(fig)
    return saved


def fmt_x(val: float, _pos: int = 0) -> str:
    if val >= 10:
        return f"{val:.0f}×"
    if abs(val - round(val)) < 1e-6:
        return f"{int(round(val))}×"
    if abs(val * 10 - round(val * 10)) < 1e-4:
        return f"{val:.1f}×"
    return f"{val:.2f}×"


def _rel_lum(rgba: Tuple[float, float, float, float]) -> float:
    def _ch(c: float) -> float:
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
    return 0.2126 * _ch(rgba[0]) + 0.7152 * _ch(rgba[1]) + 0.0722 * _ch(rgba[2])


# ==============================================================================
# FIGURE 2: F1 Branch Isolation (Diverging from 1.0x), Stage Breakdown, Mosaic
# ==============================================================================
def build_fig2_f1_scan(r2_frozen: Path, v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    p_audit = json.loads((r2_frozen / "plotted_values_audit.json").read_bytes())["fig2_duckdb_dual_ablation"]

    fig = plt.figure(figsize=(7.00, 2.55), layout="constrained")
    gs = fig.add_gridspec(1, 3, width_ratios=[1.28, 1.04, 1.02], wspace=0.09)
    ax_a = fig.add_subplot(gs[0, 0])
    ax_b = fig.add_subplot(gs[0, 1])
    ax_c = fig.add_subplot(gs[0, 2])

    # ── Panel (a): Honest diverging bars anchored at 1.0x on log2 axis ──
    consumers = ["Substr", "ForceFlat", "MinMax", "GroupBy"]
    c_labels = ["substr", "Flatten", "min/max", "GroupBy"]
    pa = p_audit["panel_a_same_rid_p31_33_cpu"]
    x = np.arange(len(consumers))
    w = 0.19

    ax_a.axhline(1.0, color=PAL["ink"], alpha=0.55, ls="--", lw=0.95, zorder=2)

    series_a = [
        ("build_vs_sparse_64c", "Build (64c)",    PAL["red_deep"],   "",    PAL["red_deep"]),
        ("build_vs_sparse_8c",  "Build (8c)",     PAL["red_light"],  "///", PAL["red_deep"]),
        ("few_rows_64c",        "few_rows (64c)", PAL["blue"],       "",    PAL["blue_deep"]),
        ("few_rows_8c",         "few_rows (8c)",  PAL["blue_light"], "///", PAL["blue_deep"]),
    ]
    for idx, (skey, slbl, col, hch, ec) in enumerate(series_a):
        meds = [pa[c][skey][0] for c in consumers]
        err_lo = [max(0.0, pa[c][skey][0] - pa[c][skey][1]) for c in consumers]
        err_hi = [max(0.0, pa[c][skey][2] - pa[c][skey][0]) for c in consumers]
        pos = x + (idx - 1.5) * w
        heights = [m - 1.0 for m in meds]
        ax_a.bar(
            pos, heights, bottom=1.0, width=w * 0.88,
            color=col, edgecolor=ec, lw=0.55 if hch else 0.0, hatch=hch,
            label=slbl, zorder=3,
        )
        ax_a.errorbar(
            pos, meds, yerr=[err_lo, err_hi], fmt="none",
            ecolor="#333333", elinewidth=0.72, capsize=1.4, capthick=0.65, zorder=4,
        )

    # Label 64c Build on all 4 consumers + explicitly label 8c GroupBy (3.3x) to avoid ambiguity
    for i, c in enumerate(consumers):
        v64 = pa[c]["build_vs_sparse_64c"][0]
        hi64 = pa[c]["build_vs_sparse_64c"][2]
        ax_a.text(
            x[i] - 1.5 * w, hi64 * 1.08, f"{v64:.1f}×",
            ha="center", va="bottom", fontsize=6.4, fontweight="bold", color=PAL["red_deep"], zorder=5,
        )
    v_gb8 = pa["GroupBy"]["build_vs_sparse_8c"][0]
    hi_gb8 = pa["GroupBy"]["build_vs_sparse_8c"][2]
    ax_a.text(
        x[3] - 0.5 * w, hi_gb8 * 1.08, f"{v_gb8:.1f}×",
        ha="center", va="bottom", fontsize=6.2, color=PAL["red_deep"], zorder=5,
    )

    ax_a.set_yscale("log", base=2)
    ax_a.set_ylim(0.82, 16.5)
    ax_a.set_yticks([1, 2, 4, 8])
    ax_a.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_a.yaxis.set_minor_formatter(mticker.NullFormatter())
    ax_a.set_xticks(x)
    ax_a.set_xticklabels(c_labels)
    ax_a.set_ylabel("Same-RID CPU Ratio [×, log]")
    ax_a.set_title("(a) Branch isolation (N = 10)", loc="left")
    ax_a.legend(
        loc="upper right", ncol=2, frameon=False,
        fontsize=6.2, handlelength=1.15, columnspacing=0.6, labelspacing=0.25,
    )

    # ── Panel (b): Horizontal stacked bars with redundant hatch + clean legend ──
    pb = p_audit["panel_c_stage_ms"]
    arms_b = [
        ("native",      "Native\n(31, 33)"),
        ("spInf_few32", "No Build\n(lazy on)"),
        ("spInf_few0",  "No Build\n(lazy off)"),
    ]
    stages = [
        ("ensure_fsst", "Full Dict FSST", PAL["red_deep"],   ""),
        ("ensure_meta", "Len / Alloc",    PAL["red_light"],  "///"),
        ("sparse_fsst", "Sparse FSST",    PAL["teal"],       ""),
        ("load_pref",   "Offset Prefix",  PAL["blue"],       ""),
        ("lazy",        "Lazy Restarts",  PAL["gray_light"], ""),
    ]
    yb = np.arange(len(arms_b))[::-1]
    lefts = np.zeros(len(arms_b))
    for sk, slbl, col, hch in stages:
        vals = np.array([pb[ak][sk] for ak, _ in arms_b])
        ax_b.barh(
            yb, vals, left=lefts, height=0.45, color=col,
            edgecolor="white", lw=0.6, hatch=hch, label=slbl, zorder=3,
        )
        lefts += vals

    ax_b.text(lefts[0] + 45, yb[0], f"{lefts[0]:,.0f} ms\n" + r"($A_{\mathrm{prep}}$=21.9)",
              va="center", ha="left", fontsize=6.5, color=PAL["ink"])
    ax_b.text(lefts[1] + 45, yb[1], f"{lefts[1]:.0f} ms (1.04)",
              va="center", ha="left", fontsize=6.5, color=PAL["ink"])
    ax_b.text(lefts[2] + 45, yb[2], f"{lefts[2]:.0f} ms (1.04)",
              va="center", ha="left", fontsize=6.5, color=PAL["ink"])

    ax_b.set_xlim(0, 2020)
    ax_b.set_ylim(-0.60, 2.55)
    ax_b.set_xticks([0, 500, 1000, 1500])
    ax_b.set_yticks(yb)
    ax_b.set_yticklabels([lbl for _, lbl in arms_b])
    ax_b.set_xlabel("Scan-Region Time [ms]")
    ax_b.set_title("(b) Scan-stage breakdown", loc="left")
    hb, lb = ax_b.get_legend_handles_labels()
    ax_b.legend(
        hb[:4], lb[:4], loc="lower right", ncol=1, frameon=False,
        fontsize=6.2, handlelength=1.1, labelspacing=0.22,
        bbox_to_anchor=(1.02, 0.04),
    )

    # ── Panel (c): Marimekko mosaic with full 4-cell counts & unified terminology ──
    e1_64 = v5_runs / "e1_census_64c_summary.json"
    c64 = json.loads(e1_64.read_bytes())["summary_by_arm"]["native"]["contingency"]["u90"]
    ch, cl, nh, nl = c64["cross_high"], c64["cross_low"], c64["nocross_high"], c64["nocross_low"]
    tot_b = ch + cl + nh + nl
    cross_tot = ch + cl
    nocross_tot = nh + nl
    w_cross = cross_tot / tot_b
    w_nocross = nocross_tot / tot_b
    gap = 0.042
    p_ch = ch / cross_tot
    p_nh = nh / nocross_tot
    missed_share = 100.0 * nh / (ch + nh)
    x_nc = w_cross + gap

    ax_c.add_patch(mpatches.Rectangle((0.0, 0.0), w_cross, p_ch, facecolor=PAL["red_deep"], edgecolor="white", lw=1.1, zorder=3))
    ax_c.add_patch(mpatches.Rectangle((0.0, p_ch), w_cross, 1.0 - p_ch, facecolor=PAL["blue_pale"], edgecolor="white", lw=1.1, zorder=3))
    ax_c.add_patch(mpatches.Rectangle((x_nc, 0.0), w_nocross, p_nh, facecolor=PAL["red_deep"], edgecolor="white", lw=1.1, zorder=3))
    ax_c.add_patch(mpatches.Rectangle((x_nc, p_nh), w_nocross, 1.0 - p_nh, facecolor=PAL["blue_pale"], edgecolor="white", lw=1.1, zorder=3))

    ax_c.text(w_cross / 2, p_ch / 2, f"{ch:,}", ha="center", va="center",
              fontsize=6.5, fontweight="bold", color="white", zorder=5)
    ax_c.text(w_cross / 2, p_ch + (1.0 - p_ch) / 2, f"{cl:,}", ha="center", va="center",
              fontsize=6.3, color=PAL["blue_deep"], zorder=5)
    ax_c.text(
        x_nc + w_nocross / 2, p_nh / 2,
        f"{nh:,}\n({missed_share:.1f}% of high-waste)",
        ha="center", va="center", fontsize=6.5, fontweight="bold", color="white", zorder=5,
    )
    ax_c.text(
        x_nc + w_nocross / 2, p_nh + (1.0 - p_nh) / 2,
        f"{nl:,} builds\n(<90% unused)",
        ha="center", va="center", fontsize=6.6, color=PAL["blue_deep"], zorder=5,
    )

    ax_c.set_xlim(-0.02, 1.0 + gap + 0.02)
    ax_c.set_ylim(0.0, 1.16)
    ax_c.set_xticks([w_cross / 2, x_nc + w_nocross / 2])
    ax_c.set_xticklabels([f"Crossing\n({100*w_cross:.1f}%)", f"Not crossing\n({100*w_nocross:.1f}%)"])
    ax_c.set_yticks([0.0, 0.25, 0.50, 0.75, 1.00])
    ax_c.set_yticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax_c.set_ylabel("Share of Builds")
    ax_c.set_title(f"(c) 64c JOB builds (n = {tot_b:,})", loc="left")

    p_hi = mpatches.Patch(facecolor=PAL["red_deep"], edgecolor="none", label="≥90% unused")
    p_lo = mpatches.Patch(facecolor=PAL["blue_pale"], edgecolor=PAL["blue_deep"], lw=0.4, label="<90% unused")
    ax_c.legend(
        handles=[p_hi, p_lo], loc="upper center", ncol=2, frameon=False,
        fontsize=6.2, handlelength=1.0, columnspacing=0.65, bbox_to_anchor=(0.50, 1.01),
    )

    finalize_figure(fig, out_dir / "fig2_f1_scan_waste")
    audit["fig2_f1_scan_waste"] = {
        "contingency_u90": {
            "cross_high": ch, "cross_low": cl, "nocross_high": nh, "nocross_low": nl,
            "missed_high_waste_pct": round(missed_share, 2),
        },
    }


# ==============================================================================
# FIGURE 3: F2 Occupancy Step-Gate & Reuse Window Policy Trap (Colorblind-Safe)
# ==============================================================================
def build_fig3_f2_window_trap(r2_inputs: Path, r2_frozen: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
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

    # ── Panel (a): Colorblind-safe (Red / Amber / Deep Blue; NO green!) ──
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

    ax_a.text(1055, 0.36, "k = 1,025 (50% gate)", fontsize=6.6, color=PAL["gray_dark"], va="bottom", ha="left")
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

    # ── Panel (b): Colorblind-safe (Red / Amber / Teal / Deep Blue) + clear legend ──
    ax_b.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)

    k_styles = {
        "1025": (PAL["red_deep"],  "o", "k = 1,025"),
        "1280": (PAL["amber"],     "s", "k = 1,280"),
        "1536": (PAL["teal"],      "^", "k = 1,536"),
        "1792": (PAL["blue_deep"], "D", "k = 1,792"),
    }
    n_deferred = 0
    n_cache_win = 0
    n_trap = 0

    for k_str, (col, mk, _) in k_styles.items():
        sub = sorted([r for r in win_rows if r["k"] == k_str], key=lambda r: float(r["window"]))
        xs = [float(r["window"]) for r in sub]
        ys = [float(r["cache_ratio"]) for r in sub]
        ax_b.plot(xs, ys, color=col, lw=1.35, alpha=0.82, zorder=3)
        for r in sub:
            xw = float(r["window"])
            yc = float(r["cache_ratio"])
            ylo = float(r["cache_lo"])
            yhi = float(r["cache_hi"])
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
# FIGURE 4: F2 OnDemand Reversal + S1 Random-Hash Arrival Crossover
# ==============================================================================
def build_fig4_f2_demand_2d(r2_frozen: Path, v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    with (r2_frozen / "comparisons.csv").open() as f:
        comp_rows = list(csv.DictReader(f))
    with (r2_frozen / "standard.csv").open() as f:
        std_rows = list(csv.DictReader(f))

    fig = plt.figure(figsize=(7.00, 2.55), layout="constrained")
    gs = fig.add_gridspec(1, 3, width_ratios=[1.12, 1.12, 1.00], wspace=0.09)
    ax_a = fig.add_subplot(gs[0, 0])
    ax_b = fig.add_subplot(gs[0, 1])
    ax_c = fig.add_subplot(gs[0, 2])

    # ── Panel (a): Clean dumbbell with separated CB Q27 control ──
    ax_a.plot([1.0, 1.0], [-0.55, 3.42], color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)
    ax_a.axhline(0.5, color=PAL["gray_light"], ls=":", lw=1.0, zorder=1)

    def get_p12(case: str, ref: str) -> Tuple[float, float, float]:
        r, = [t for t in comp_rows if t["run"] == "P12-01" and t["case"] == case and t["metric"] == "cpu" and t["reference"] == ref]
        return float(r["ratio"]), float(r["low"]), float(r["high"])

    q27_nat, = [t for t in std_rows if t["query"] == "q27" and t["metric"] == "cpu_ms" and t["reference"] == "native"]

    rows_a = [
        ("D = 6,273\n(vs. Native)", get_p12("large_hot", "native"),    get_p12("large_wide", "native")),
        ("D = 6,273\n(vs. Flat)",   get_p12("large_hot", "full_flat"), get_p12("large_wide", "full_flat")),
        ("D = 3,201\n(vs. Native)", get_p12("small_hot", "native"),    get_p12("small_wide", "native")),
        ("CB Q27\nSTRLEN",          None, (float(q27_nat["ratio"]), float(q27_nat["low"]), float(q27_nat["high"]))),
    ]
    ya = np.arange(len(rows_a))[::-1]

    for i, (_, hot_v, wide_v) in enumerate(rows_a):
        y = ya[i]
        if hot_v is not None:
            ax_a.plot([hot_v[0], wide_v[0]], [y, y], color=PAL["gray_light"], lw=2.2, solid_capstyle="round", zorder=2)
            ax_a.errorbar(
                hot_v[0], y, xerr=[[hot_v[0] - hot_v[1]], [hot_v[2] - hot_v[0]]],
                fmt="o", color=PAL["blue_deep"], mec="none", ms=5.6,
                elinewidth=0.9, capsize=1.7, zorder=4,
            )
            hx = hot_v[0] - 0.025 if abs(hot_v[0] - 1.0) < 0.045 else hot_v[0]
            ax_a.text(hx, y + 0.21, f"{hot_v[0]:.2f}×", ha="center", va="bottom",
                      fontsize=6.5, color=PAL["blue_deep"])
            ax_a.errorbar(
                wide_v[0], y, xerr=[[wide_v[0] - wide_v[1]], [wide_v[2] - wide_v[0]]],
                fmt="s", color=PAL["red_deep"], mec="none", ms=5.2,
                elinewidth=0.9, capsize=1.7, zorder=4,
            )
        else:
            ax_a.errorbar(
                wide_v[0], y, xerr=[[wide_v[0] - wide_v[1]], [wide_v[2] - wide_v[0]]],
                fmt="D", color=PAL["amber"], mec="none", ms=5.4,
                elinewidth=0.9, capsize=1.7, zorder=4,
            )
        ax_a.text(wide_v[0], y + 0.21, f"{wide_v[0]:.2f}×", ha="center", va="bottom",
                  fontsize=6.5, color=PAL["red_deep"] if hot_v is not None else PAL["amber"])

    ax_a.set_xlim(0.78, 1.22)
    ax_a.set_ylim(-0.55, 3.85)
    ax_a.set_xticks([0.85, 1.00, 1.15])
    ax_a.xaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_a.set_yticks(ya)
    ax_a.set_yticklabels([r[0] for r in rows_a])
    ax_a.set_xlabel("OnDemand / Ref. CPU [×]")
    ax_a.set_title("(a) Fixed-fill reversal", loc="left")
    h_hot = mlines.Line2D([], [], marker="o", color=PAL["blue_deep"], mec="none", ls="none", ms=5.0, label="128 IDs")
    h_wide = mlines.Line2D([], [], marker="s", color=PAL["red_deep"], mec="none", ls="none", ms=4.8, label="All IDs")
    h_q27 = mlines.Line2D([], [], marker="D", color=PAL["amber"], mec="none", ls="none", ms=4.8, label="CB Q27")
    ax_a.legend(
        handles=[h_hot, h_wide, h_q27], loc="upper center", ncol=3, frameon=False,
        fontsize=6.0, handlelength=0.7, columnspacing=0.5, bbox_to_anchor=(0.50, 1.02),
    )

    # ── Panel (b): O(1) vs O(L) cyclic + S1 random-hash arrival locality (3 clean lines!) ──
    e2_1c_f = v5_runs / "e2_timed_1c_2d_grid.json"
    e2_64_f = v5_runs / "e2_timed_64c_instr_check.json"
    s1_f    = v5_runs / "s1_eq2_out_of_sample.json"

    ax_b.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)
    ax_b.axvline(45.0, color=PAL["blue_deep"], alpha=0.45, ls=":", lw=0.95, zorder=1)
    ax_b.axvline(22.1, color=PAL["amber"], alpha=0.55, ls=":", lw=0.95, zorder=1)

    e2_audit: Dict[str, Any] = {}
    us = [64, 128, 256, 512, 1024, 2048, 4096, 6272]
    xpct = [100.0 * u / 6272.0 for u in us]
    e2 = json.loads(e2_1c_f.read_bytes())["summary"]

    for kn, klbl, col, mk, ls in [
        ("strlen", "strlen O(1)",          PAL["red_deep"],  "s", "--"),
        ("instr",  "instr O(L), cyclic",   PAL["blue_deep"], "o", "-"),
    ]:
        meds = [e2[f"{kn}_u{u}"]["demand_vs_native_cpu"]["med_ratio"] for u in us]
        los  = [e2[f"{kn}_u{u}"]["demand_vs_native_cpu"]["ci95_lo"] for u in us]
        his  = [e2[f"{kn}_u{u}"]["demand_vs_native_cpu"]["ci95_hi"] for u in us]
        ax_b.fill_between(xpct, los, his, color=col, alpha=0.12, lw=0, zorder=2)
        ax_b.plot(
            xpct, meds, color=col, marker=mk, ls=ls, lw=1.85, ms=4.5,
            mec="none", label=klbl, zorder=4,
        )
        e2_audit[kn] = {str(u): meds[idx] for idx, u in enumerate(us)}

    # S1 Random-Hash arrival curve
    s1 = json.loads(s1_f.read_bytes())
    h_pts = s1["regimes"]["OOS_D6272_HASH"]["points"]
    h_us = sorted([int(k[1:]) for k in h_pts.keys()])
    h_xpct = [100.0 * u / 6272.0 for u in h_us]
    h_meds = [h_pts[f"u{u}"]["demand_vs_native_cpu"]["med_ratio"] for u in h_us]
    h_los  = [h_pts[f"u{u}"]["demand_vs_native_cpu"]["ci95_lo"] for u in h_us]
    h_his  = [h_pts[f"u{u}"]["demand_vs_native_cpu"]["ci95_hi"] for u in h_us]
    ax_b.fill_between(h_xpct, h_los, h_his, color=PAL["amber"], alpha=0.12, lw=0, zorder=2)
    ax_b.plot(
        h_xpct, h_meds, color=PAL["amber"], marker="^", ls="-.", lw=1.85, ms=4.7,
        mec="none", label="instr O(L), hash", zorder=5,
    )
    e2_audit["instr_random_hash"] = {str(u): h_meds[idx] for idx, u in enumerate(h_us)}

    ax_b.text(20.0, 1.015, "22%", ha="right", va="bottom", fontsize=6.4, fontweight="bold", color=PAL["amber"])
    ax_b.text(49.0, 0.985, "45%", ha="left", va="top", fontsize=6.4, fontweight="bold", color=PAL["blue_deep"])

    ax_b.set_xscale("log", base=2)
    ax_b.set_xlim(0.75, 130.0)
    ax_b.set_ylim(0.84, 1.38)
    ax_b.set_xticks([1, 4, 16, 100])
    ax_b.set_xticklabels(["1%", "4%", "16%", "100%"])
    ax_b.xaxis.set_minor_locator(mticker.NullLocator())
    ax_b.set_yticks([0.9, 1.0, 1.1, 1.2, 1.3])
    ax_b.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_b.set_xlabel(r"Referenced IDs $U / D$ [log]")
    ax_b.set_ylabel("OnDemand / Native CPU [×]")
    ax_b.set_title("(b) O(1) vs. O(L) & locality", loc="left")
    ax_b.legend(
        loc="upper left", ncol=1, frameon=False,
        fontsize=6.1, handlelength=1.45, labelspacing=0.22,
    )

    # ── Panel (c): Expensive DP kernel (Deep Blue + Amber, zero red-green) ──
    ax_c.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)

    m_lev1 = [e2[f"levenshtein_u{u}"]["demand_vs_native_cpu"]["med_ratio"] for u in us]
    ax_c.plot(
        xpct, m_lev1, color=PAL["blue_deep"], marker="o", ls="-", lw=1.9, ms=4.8,
        mec="none", label="levenshtein (1c)", zorder=4,
    )
    e2_audit["levenshtein_1c"] = {str(u): m_lev1[idx] for idx, u in enumerate(us)}

    if e2_64_f.exists():
        e2_64 = json.loads(e2_64_f.read_bytes())["summary"]
        m_lev64 = [e2_64[f"levenshtein_u{u}"]["demand_vs_native_cpu"]["med_ratio"] for u in us]
        ax_c.plot(
            xpct, m_lev64, color=PAL["amber"], marker="s", ls="--", lw=1.8, ms=4.6,
            mec="none", label="levenshtein (64c)", zorder=4,
        )
        e2_audit["levenshtein_64c"] = {str(u): m_lev64[idx] for idx, u in enumerate(us)}

    ax_c.set_xscale("log", base=2)
    ax_c.set_xlim(0.75, 130.0)
    ax_c.set_ylim(0.0, 1.12)
    ax_c.set_xticks([1, 4, 16, 100])
    ax_c.set_xticklabels(["1%", "4%", "16%", "100%"])
    ax_c.xaxis.set_minor_locator(mticker.NullLocator())
    ax_c.set_yticks([0.0, 0.25, 0.5, 0.75, 1.0])
    ax_c.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_c.set_xlabel(r"Referenced IDs $U / D$ [log]")
    ax_c.set_title(r"(c) $O(L{\cdot}M)$ DP kernel", loc="left")
    ax_c.legend(
        loc="upper left", ncol=1, frameon=False,
        fontsize=6.3, handlelength=1.45, labelspacing=0.25,
        bbox_to_anchor=(0.0, 0.90),
    )

    finalize_figure(fig, out_dir / "fig4_f2_demand_reversal")
    audit["fig4_f2_demand_reversal"] = {"e2_curves": e2_audit}


# ==============================================================================
# FIGURE 5: End-to-End 178-Query Path Asymmetry & Stacked Dual-Panel JOB Builds
#           (ZERO dual y-axes!)
# ==============================================================================
def build_fig5_e2e_attribution(r2_inputs: Path, v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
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
    gs_c = outer[0, 2].subgridspec(2, 1, height_ratios=[0.42, 0.58], hspace=0.12)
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

    # Concise direct value annotations on key bars (well separated)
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

    # ── Panel (b): Forest plot with local legend + Faster/Slower cue ──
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

    # ── Panel (c): Stacked two-tier attribution (ZERO dual y-axes!) ──
    e1_cen_f = v5_runs / "e1_census_64c_summary.json"
    e1_tim_f = v5_runs / "e1_timed_64c_10blocks.json"
    cen64 = json.loads(e1_cen_f.read_bytes())["summary_by_arm"]
    tim64 = json.loads(e1_tim_f.read_bytes())["suite_vs_upstream"]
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

    # Top sub-panel: Wall Δ [%]
    ax_c_top.axhline(0.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.85, zorder=1)
    yerr_lo = [max(0.0, wratios[i] - w_los[i]) for i in range(len(pol_order))]
    yerr_hi = [max(0.0, w_his[i] - wratios[i]) for i in range(len(pol_order))]
    ax_c_top.errorbar(
        xc, wratios, yerr=[yerr_lo, yerr_hi], fmt="o-", color=PAL["red_deep"],
        mec="none", lw=1.75, ms=4.2, capsize=1.5, elinewidth=0.75, zorder=4,
    )
    ax_c_top.set_ylim(-6.2, 1.6)
    ax_c_top.set_yticks([-5, -2.5, 0])
    ax_c_top.set_yticklabels(["−5%", "", "0%"], fontsize=6.8)
    ax_c_top.set_ylabel("Wall Δ", fontsize=7.0, color=PAL["red_deep"])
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
    wall_h = mlines.Line2D([], [], color=PAL["red_deep"], marker="o", mec="none", ms=4.4, lw=1.75, label="JOB Wall Δ (c-top)")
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
# FIGURE 6: F3 ClickHouse 2D Phase Heatmap, S2 Real URL Reversal, Stack Shares
# ==============================================================================
def build_fig6_f3_clickhouse_2d(v5_runs: Path, r2_frozen: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    fig = plt.figure(figsize=(7.00, 2.86))
    gs = fig.add_gridspec(
        1, 5, width_ratios=[1.38, 0.04, 1.00, 0.06, 0.96],
        wspace=0.33, left=0.068, right=0.988, top=0.79, bottom=0.19,
    )
    ax_a = fig.add_subplot(gs[0, 0])
    ax_b = fig.add_subplot(gs[0, 2])
    ax_c = fig.add_subplot(gs[0, 4])

    pA_f = v5_runs / "e3_partA_1c_2d_phase.json"
    pB_f = v5_runs / "e3_partB_stacks_and_64c.json"
    s2_f = v5_runs / "s2_ch_natural_url_phase.json"

    f6_audit: Dict[str, Any] = {}
    pA = json.loads(pA_f.read_bytes())["cells"]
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
                ax_a.text(ix, iy, "—", ha="center", va="center", fontsize=6.2, color="#B0B0B0", zorder=4)
                continue
            rgba = cmap(norm(log_mat[iy, ix]))
            tc = "white" if _rel_lum(rgba) < 0.34 else PAL["ink"]
            disp = f"{val:.2f}" if val < 10.0 else f"{val:.1f}"
            ax_a.text(
                ix, iy, disp, ha="center", va="center", fontsize=6.1,
                fontweight="bold" if (iy == n_rows - 1 or 0.85 <= val <= 1.25) else "normal",
                color=tc, zorder=4,
            )
            is_loss = val > 1.0
            if ix > 0 and not np.isnan(mat[iy, ix - 1]) and ((mat[iy, ix - 1] > 1.0) != is_loss):
                ax_a.plot([ix - 0.5, ix - 0.5], [iy - 0.5, iy + 0.5], color=PAL["ink"], lw=1.45, zorder=6)
            if iy < n_rows - 2 and not np.isnan(mat[iy + 1, ix]) and ((mat[iy + 1, ix] > 1.0) != is_loss):
                ax_a.plot([ix - 0.5, ix + 0.5], [iy + 0.5, iy + 0.5], color=PAL["ink"], lw=1.45, zorder=6)

    ax_a.axhline(n_rows - 1.5, color=PAL["ink"], ls="-", lw=0.9, zorder=7)
    # Minimal Zone I / II / III visual dividers & top labels
    for zx in (2.5, 5.5):
        ax_a.axvline(zx, color=PAL["gray_dark"], ls=":", lw=0.75, alpha=0.65, zorder=5)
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

    # ── Panel (b): Strictly 4 orthogonal curves (Synth 16K 1c/64c + S2 URL 16K 1c + S2 URL 24K 64c) ──
    ax_b.axhline(1.0, color=PAL["ink"], alpha=0.35, ls="--", lw=0.95, zorder=1)

    douts_16 = [1, 16, 256, 1024, 4096, 16384]
    m1 = [pA[f"16384_{k}"]["preserved_vs_cast_cpu"]["med_ratio"] for k in douts_16]
    lo1 = [pA[f"16384_{k}"]["preserved_vs_cast_cpu"]["lo"] for k in douts_16]
    hi1 = [pA[f"16384_{k}"]["preserved_vs_cast_cpu"]["hi"] for k in douts_16]
    ax_b.fill_between(douts_16, lo1, hi1, color=PAL["blue_deep"], alpha=0.12, lw=0, zorder=2)
    ax_b.plot(
        douts_16, m1, color=PAL["blue_deep"], marker="o", ls="-", lw=1.85, ms=4.5,
        mec="none", label="Synth 16K (1c)", zorder=4,
    )

    pB_data = json.loads(pB_f.read_bytes())
    m64_map = pB_data.get("mergetree_64c", {})
    ks64 = [k for k in [1, 256, 4096, 16384] if f"16384_{k}" in m64_map]
    m64 = [m64_map[f"16384_{k}"]["preserved_vs_cast_cpu"]["med_ratio"] for k in ks64]
    ax_b.plot(
        ks64, m64, color=PAL["blue"], marker="s", ls="--", lw=1.75, ms=4.4,
        mfc="white", mec=PAL["blue"], mew=1.15, label="Synth 16K (64c)", zorder=4,
    )

    # S2 Real hits.URL: 16K (1c) and 24K (64c) with [min, max] errorbars!
    s2 = json.loads(s2_f.read_bytes())["by_din"]
    def get_s2_pts(din_str: str, tier: str):
        sub = s2[din_str][tier]
        pts = sorted(
            [(sub[fn]["out_ndv"],
              sub[fn]["preserved_vs_cast_cpu"]["med_ratio"],
              sub[fn]["preserved_vs_cast_cpu"]["lo"],
              sub[fn]["preserved_vs_cast_cpu"]["hi"])
             for fn in ("tld_collapse", "domain_collapse", "prefix64_diverse")],
            key=lambda t: t[0],
        )
        return ([t[0] for t in pts], [t[1] for t in pts],
                [max(0.0, t[1] - t[2]) for t in pts], [max(0.0, t[3] - t[1]) for t in pts])

    u16_x, u16_y, u16_lo, u16_hi = get_s2_pts("16384", "1c")
    ax_b.errorbar(
        u16_x, u16_y, yerr=[u16_lo, u16_hi], color=PAL["red_deep"], marker="^", ls="-.",
        lw=1.75, ms=4.8, capsize=1.5, elinewidth=0.75, label="URL 16K (1c)", zorder=5,
    )

    u24_x, u24_y, u24_lo, u24_hi = get_s2_pts("24576", "64c")
    ax_b.errorbar(
        u24_x, u24_y, yerr=[u24_lo, u24_hi], color=PAL["amber"], marker="D", ls="-",
        lw=1.85, ms=4.6, capsize=1.6, elinewidth=0.80, label="URL 24K (64c)", zorder=6,
    )
    # Clean, collision-free summary note in the open mid-left whitespace above 1.0x (zero crossing lines!)
    u32_64_end = s2["32768"]["64c"]["prefix64_diverse"]["preserved_vs_cast_cpu"]["med_ratio"]
    ax_b.text(
        1.05, 1.04,
        f"64c URLs (1:1):\n24K: 1.09×, 32K: {u32_64_end:.2f}×",
        ha="left", va="bottom", fontsize=5.8, fontweight="bold", color=PAL["amber"],
        zorder=7,
    )

    f6_audit["s2_url_16k_1c"] = list(zip(u16_x, [round(v, 3) for v in u16_y]))
    f6_audit["s2_url_24k_64c"] = list(zip(u24_x, [round(v, 3) for v in u24_y]))

    ax_b.set_xscale("log", base=16)
    ax_b.set_xlim(0.65, 52000)
    ax_b.set_ylim(0.24, 1.66)
    ax_b.set_yticks([0.4, 0.7, 1.0, 1.3, 1.6])
    ax_b.set_xticks([1, 16, 256, 4096, 24576])
    ax_b.set_xticklabels(["1", "16", "256", "4K", "24K"])
    ax_b.xaxis.set_minor_locator(mticker.NullLocator())
    ax_b.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_x))
    ax_b.set_xlabel(r"Output Keys $D_{\mathrm{out}}$ [log]")
    ax_b.set_ylabel("Preserved / CAST CPU [×]")
    ax_b.set_title("(b) Synthetic vs. real URLs", loc="left")
    ax_b.legend(
        loc="upper left", ncol=1, frameon=False,
        fontsize=6.1, handlelength=1.4, labelspacing=0.22,
    )

    # ── Panel (c): Colorblind-safe stacked bars with hatch on Hash Resize ──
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
    audit["fig6_f3_clickhouse_phase"] = f6_audit


# ==============================================================================
# FIGURE 7: Single-Column 100M hits_proj Pareto & S4 Attribution (3.33 in)
# ==============================================================================
def build_fig7_storage_pareto(v5_runs: Path, out_dir: Path, audit: Dict[str, Any]) -> None:
    s4 = json.loads((v5_runs / "s4_ch_hits_proj_attribution.json").read_bytes())
    fp = s4["footprints"]

    # Exact S4 paired measurements (64c, N=5, 6 Fig. 7 string-payload queries)
    gib_str_lz4  = float(fp["str_lz4"]["total_comp_gib"])       # 10.679
    gib_lc_8k    = float(fp["lc_lz4_8k"]["total_comp_gib"])     # 8.771
    gib_lc_1m    = float(fp["lc_lz4_1m"]["total_comp_gib"])     # 8.779
    gib_str_zstd = float(fp["str_zstd1"]["total_comp_gib"])     # 7.113
    gib_sel_zstd = float(fp["sel_lc_zstd1"]["total_comp_gib"])  # 7.002

    # Median of 6 queries (ms); Str-LZ4 average across paired stages is 102.5 ms (103/103/102/102)
    ms_str_lz4   = 102.5
    ms_lc_8k     = float(s4["stage1_lc8k_preserved_vs_cast"]["fig7_six_query_aggregates"]["lc_lz4_8k_preserved"]["median_of_6_wall_ms"])
    ms_lc_cast   = float(s4["stage1_lc8k_preserved_vs_cast"]["fig7_six_query_aggregates"]["lc_lz4_8k_cast"]["median_of_6_wall_ms"])
    ms_lc_1m     = float(s4["stage2_lc1m_preserved_vs_cast"]["fig7_six_query_aggregates"]["lc_lz4_1m_preserved"]["median_of_6_wall_ms"])
    ms_str_zstd  = float(s4["stage4_zstd1_vs_selective_lc_zstd1"]["fig7_six_query_aggregates"]["str_zstd1"]["median_of_6_wall_ms"])
    ms_sel_zstd  = float(s4["stage4_zstd1_vs_selective_lc_zstd1"]["fig7_six_query_aggregates"]["sel_lc_zstd1"]["median_of_6_wall_ms"])

    fig, ax = plt.subplots(figsize=(3.33, 2.48), layout="constrained")

    # Baseline reference line at Str-LZ4 median
    ax.axhline(ms_str_lz4, color=PAL["gray_mid"], ls=":", lw=0.95, alpha=0.75, zorder=1)

    # 1. Str-LZ4 baseline
    ax.plot(gib_str_lz4, ms_str_lz4, marker="s", color=PAL["gray_dark"], ms=6.2, mec="white", mew=0.5, zorder=5)
    ax.text(gib_str_lz4 - 0.05, ms_str_lz4 + 14, "Str-LZ4\n(1.00×)",
            ha="right", va="bottom", fontsize=6.6, color=PAL["ink"])

    # 2. Blanket LC-LZ4 (8K & 1M merged anchor — prevents point/label collision!)
    ax.plot(gib_lc_8k, ms_lc_8k, marker="^", color=PAL["red_deep"], ms=6.8, mec="white", mew=0.5, zorder=6)
    ax.text(gib_lc_8k + 0.16, ms_lc_8k + 4, "Blanket LC-LZ4 (3.20×)",
            ha="left", va="bottom", fontsize=6.6, fontweight="bold", color=PAL["red_deep"])
    ax.text(gib_lc_8k + 0.16, ms_lc_8k - 14, "8K & 1M cap (3.18×)",
            ha="left", va="top", fontsize=6.1, color=PAL["gray_dark"])

    # 3. Blanket LC + Same-Storage CAST + vertical attribution arrows (exec vs storage tax)
    ax.plot(gib_lc_8k, ms_lc_cast, marker="^", mfc="white", mec=PAL["red_deep"], mew=1.35, ms=6.6, zorder=6)
    ax.annotate(
        "", xy=(gib_lc_8k, ms_lc_cast + 10), xytext=(gib_lc_8k, ms_lc_8k - 10),
        arrowprops=dict(arrowstyle="->", color=PAL["red_deep"], lw=1.05, ls="--"), zorder=4,
    )
    ax.text(gib_lc_8k - 0.15, (ms_lc_8k + ms_lc_cast) / 2, "−112 ms\n(exec.)",
            ha="right", va="center", fontsize=6.1, color=PAL["red_deep"])

    ax.annotate(
        "", xy=(gib_lc_8k, ms_str_lz4 + 4), xytext=(gib_lc_8k, ms_lc_cast - 10),
        arrowprops=dict(arrowstyle="<->", color=PAL["gray_mid"], lw=0.85, ls=":"), zorder=3,
    )
    ax.text(gib_lc_8k - 0.15, (ms_lc_cast + ms_str_lz4) / 2 + 2, "+114 ms\n(storage)",
            ha="right", va="center", fontsize=6.0, color=PAL["gray_dark"])
    ax.text(gib_lc_8k + 0.16, ms_lc_cast, "LC + CAST (2.11×)",
            ha="left", va="center", fontsize=6.4, color=PAL["red_deep"])

    # 4. Str-ZSTD(1) — leader line pulls cleanly UP-LEFT (away from +114 ms storage label)
    ax.plot(gib_str_zstd, ms_str_zstd, marker="o", color=PAL["blue"], ms=5.8, mec="white", mew=0.4, zorder=5)
    ax.annotate(
        "Str-ZSTD(1) (0.87×)",
        xy=(gib_str_zstd, ms_str_zstd + 4), xytext=(6.88, 160),
        fontsize=6.4, color=PAL["blue"], ha="center", va="bottom",
        arrowprops=dict(arrowstyle="-", color=PAL["blue"], lw=0.75, shrinkA=1, shrinkB=3),
        zorder=6,
    )

    # 5. Zone-I Selective LC-ZSTD(1) — hero star, vertical arrow directly from below (avoids Str-ZSTD dot!)
    ax.plot(gib_sel_zstd, ms_sel_zstd, marker="*", color=PAL["blue_deep"], ms=10.5, mec="white", mew=0.45, zorder=7)
    ax.annotate(
        "Zone-I Selective LC-ZSTD(1)\n(−34.4% disk, 0.87×)",
        xy=(gib_sel_zstd, ms_sel_zstd - 7), xytext=(7.80, 18),
        fontsize=6.5, fontweight="bold", color=PAL["blue_deep"], ha="center", va="bottom",
        arrowprops=dict(arrowstyle="->", color=PAL["blue_deep"], lw=0.95, connectionstyle="angle,angleA=180,angleB=90,rad=4", shrinkA=2, shrinkB=2),
        zorder=7,
    )

    # Direction cue in top-left open space (mathtext vector arrow, zero missing glyph!)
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
        "str_lz4":      {"disk_gib": gib_str_lz4,  "wall_ms": ms_str_lz4},
        "lc_lz4_8k":    {"disk_gib": gib_lc_8k,    "wall_ms": ms_lc_8k},
        "lc_lz4_1m":    {"disk_gib": gib_lc_1m,    "wall_ms": ms_lc_1m},
        "lc_lz4_cast":  {"disk_gib": gib_lc_8k,    "wall_ms": ms_lc_cast},
        "str_zstd1":    {"disk_gib": gib_str_zstd, "wall_ms": ms_str_zstd},
        "sel_lc_zstd1": {"disk_gib": gib_sel_zstd, "wall_ms": ms_sel_zstd},
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", type=Path, default=Path(__file__).resolve().parents[1] / "data")
    ap.add_argument("--out-dir", type=Path, default=Path(__file__).resolve().parents[1] / "figures_v3")
    ap.add_argument("--subset", type=str, default="2,3,4,5,6,7")
    args = ap.parse_args()

    apply_publication_style(FigureStyle())
    r2_frozen = args.data_dir / "r2_frozen"
    r2_inputs = args.data_dir / "r2_inputs"
    v5_runs = args.data_dir / "v5_runs"

    wanted = {int(x.strip()) for x in args.subset.split(",") if x.strip()}
    audit: Dict[str, Any] = {}

    if 2 in wanted:
        build_fig2_f1_scan(r2_frozen, v5_runs, args.out_dir, audit)
    if 3 in wanted:
        build_fig3_f2_window_trap(r2_inputs, r2_frozen, args.out_dir, audit)
    if 4 in wanted:
        build_fig4_f2_demand_2d(r2_frozen, v5_runs, args.out_dir, audit)
    if 5 in wanted:
        build_fig5_e2e_attribution(r2_inputs, v5_runs, args.out_dir, audit)
    if 6 in wanted:
        build_fig6_f3_clickhouse_2d(v5_runs, r2_frozen, args.out_dir, audit)
    if 7 in wanted:
        build_fig7_storage_pareto(v5_runs, args.out_dir, audit)

    (args.out_dir / "v5_plotted_values_audit.json").write_text(json.dumps(audit, indent=2))
    print("GENERATED_V3_FIGURES:", sorted(wanted), "->", args.out_dir)


if __name__ == "__main__":
    main()
