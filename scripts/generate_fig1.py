#!/usr/bin/env python3
"""Generate the three-stage DuckDB and ClickHouse lifecycle in paper Figure 1."""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
W = 1240
H = 514


def m(sym: str) -> str:
    return f'<tspan class="math">{sym}</tspan>'


def sub(txt: str, italic: bool = False) -> str:
    cls = "math-sub" if italic else "sub"
    return f'<tspan class="{cls}" dy="3.0">{txt}</tspan><tspan dy="-3.0">&#8203;</tspan>'


def build_svg() -> str:
    BLUE_DEEP = "#0F4D92"
    BLUE = "#3775BA"
    BLUE_LIGHT = "#A5C6E8"
    BLUE_PALE = "#E8F1FA"
    RED_DEEP = "#B64342"
    RED_LIGHT = "#E9A6A1"
    RED_PALE = "#FBEAE9"
    AMBER = "#D55E00"
    AMBER_PALE = "#FFF3E6"
    SLATE_BG = "#F1F5F9"
    SLATE_BORDER = "#94A3B8"
    INK = "#1E293B"
    MUTED = "#475569"

    # Panel 1 sparse vector cells (10 crisp 14x14 cells, indices 2 and 8 active)
    sparse_cells = []
    for i in range(10):
        cx = 228 + i * 14
        fill = BLUE if i in (2, 8) else BLUE_PALE
        sparse_cells.append(
            f'<rect x="{cx}" y="227" width="14" height="14" fill="{fill}" stroke="{BLUE_DEEP}" stroke-width="1.05"/>'
        )
    sparse_cells_svg = "\n      ".join(sparse_cells)

    # Panel 1 EnsureDictionary 4x3 table icon (15x12 cells)
    dict_cells = []
    for r in range(3):
        for c in range(4):
            cx = 268 + c * 15
            cy = 344 + r * 12
            fill = RED_LIGHT if r == 0 else (RED_PALE if c == 0 else "#FFFFFF")
            dict_cells.append(
                f'<rect x="{cx}" y="{cy}" width="15" height="12" fill="{fill}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
            )
    dict_cells_svg = "\n      ".join(dict_cells)

    # Panel 2 Eager 13 cells (all filled red-light, 15.2x13)
    eager_cells = []
    for i in range(13):
        cx = 562 + i * 15.2
        eager_cells.append(
            f'<rect x="{cx:.1f}" y="281" width="15.2" height="13" fill="{RED_LIGHT}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
        )
    eager_cells_svg = "\n      ".join(eager_cells)

    # Panel 2 OnDemand 13 cells (sparse active vivid amber, 15.2x12.5)
    demand_cells = []
    for i in range(13):
        cx = 562 + i * 15.2
        fill = AMBER if i in (1, 4, 8, 11) else AMBER_PALE
        demand_cells.append(
            f'<rect x="{cx:.1f}" y="351" width="15.2" height="12.5" fill="{fill}" stroke="{AMBER}" stroke-width="1.0"/>'
        )
    demand_cells_svg = "\n      ".join(demand_cells)

    # Panel 3 ReverseIndex 4x3 hash table icon (14x11.5 cells)
    rev_cells = []
    for r in range(3):
        for c in range(4):
            cx = 1094 + c * 14.5
            cy = 327 + r * 11.5
            if r == 0:
                fill = RED_LIGHT
            elif (r == 1 and c in (0, 2)) or (r == 2 and c == 1):
                fill = RED_PALE
            else:
                fill = "#FFFFFF"
            rev_cells.append(
                f'<rect x="{cx:.1f}" y="{cy:.1f}" width="14.5" height="11.5" fill="{fill}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
            )
    rev_cells_svg = "\n      ".join(rev_cells)

    # Panel 3 Same-Storage CAST 1D packed variable-length flat ColumnString segments
    cast_widths = [18, 13, 21, 12, 17, 13, 20, 12, 18, 14, 14]  # sum = 172px (x=1026..1198)
    cast_cells = []
    cur_x = 1026
    for idx, cw in enumerate(cast_widths):
        cfill = "#FCD9B6" if idx % 2 == 0 else AMBER_PALE
        cast_cells.append(
            f'<rect x="{cur_x}" y="440" width="{cw}" height="14" fill="{cfill}" stroke="{AMBER}" stroke-width="1.0"/>'
        )
        cur_x += cw
    cast_cells_svg = "\n      ".join(cast_cells)

    svg = f'''<?xml version="1.0" encoding="UTF-8"?>
<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}">
  <defs>
    <style>
      .sans {{ font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; }}
      .sans-muted {{ font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; fill: {MUTED}; }}
      .math {{ font-family: "STIXGeneral", "Times New Roman", Georgia, serif; font-style: italic; }}
      .math-sub {{ font-family: "STIXGeneral", "Times New Roman", Georgia, serif; font-style: italic; font-size: 76%; }}
      .sub {{ font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; font-style: normal; font-size: 74%; }}
      .bold {{ font-weight: 700; }}
      .semi {{ font-weight: 600; }}
      .ink {{ fill: {INK}; }}
      .c-navy {{ fill: {BLUE_DEEP}; }}
      .c-red {{ fill: {RED_DEEP}; }}
      .c-amber {{ fill: {AMBER}; }}
      .c-muted {{ fill: {MUTED}; }}
      .panel-title {{ font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; font-weight: 700; font-size: 15.2px; }}
    </style>

    <marker id="arr-slate" viewBox="0 0 10 10" refX="8.2" refY="5" markerWidth="6.2" markerHeight="6.2" orient="auto-start-reverse">
      <path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="{MUTED}"/>
    </marker>
    <marker id="arr-blue" viewBox="0 0 10 10" refX="8.2" refY="5" markerWidth="6.2" markerHeight="6.2" orient="auto-start-reverse">
      <path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="{BLUE_DEEP}"/>
    </marker>
    <marker id="arr-red" viewBox="0 0 10 10" refX="8.2" refY="5" markerWidth="6.2" markerHeight="6.2" orient="auto-start-reverse">
      <path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="{RED_DEEP}"/>
    </marker>
    <marker id="arr-amber" viewBox="0 0 10 10" refX="8.2" refY="5" markerWidth="6.2" markerHeight="6.2" orient="auto-start-reverse">
      <path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="{AMBER}"/>
    </marker>
  </defs>

  <rect x="0" y="0" width="{W}" height="{H}" fill="#FFFFFF"/>

  <g fill="{INK}">
  <!-- ====================================================================== -->
  <!-- ROW 1: UNIFIED 3-STAGE LIFECYCLE & COST-MODEL HEADER (EQ. 1 ALIGNED)   -->
  <!-- ====================================================================== -->
  <g id="layer-stage-bar">
    <rect x="14" y="10" width="1212" height="68" rx="10" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1.4"/>

    <!-- S1 -->
    <circle cx="42" cy="33" r="11" fill="{BLUE_DEEP}"/>
    <text x="42" y="37.5" text-anchor="middle" class="sans bold" fill="#FFFFFF" font-size="12.5">1</text>
    <text x="61" y="38" class="sans bold ink" font-size="15.2">S1: Scan Preparation</text>
    <text x="61" y="60" class="sans c-muted" font-size="13.2">Dict build: {m("D")} {m("c")}{sub("d", italic=True)} &#160;vs.&#160; sparse decode: {m("R")} {m("c")}{sub("d", italic=True)}</text>

    <!-- Continuous Pipeline Arrow S1 -> S2 -->
    <line x1="382" y1="44" x2="424" y2="44" stroke="{BLUE_DEEP}" stroke-width="2.0" marker-end="url(#arr-blue)"/>

    <!-- S2 -->
    <circle cx="448" cy="33" r="11" fill="{BLUE_DEEP}"/>
    <text x="448" y="37.5" text-anchor="middle" class="sans bold" fill="#FFFFFF" font-size="12.5">2</text>
    <text x="467" y="38" class="sans bold ink" font-size="15.2">S2: Operator Reuse</text>
    <text x="467" y="60" class="sans c-muted" font-size="13.2">Eval + tracking: {m("E")} {m("c")}{sub("e", italic=True)} + {m("C")}{sub("track")} &#160;({m("C")}{sub("track")} &#8776; {m("R")} {m("c")}{sub("track")})</text>

    <!-- Continuous Pipeline Arrow S2 -> S3 -->
    <line x1="794" y1="44" x2="836" y2="44" stroke="{BLUE_DEEP}" stroke-width="2.0" marker-end="url(#arr-blue)"/>

    <!-- S3 -->
    <circle cx="860" cy="33" r="11" fill="{BLUE_DEEP}"/>
    <text x="860" y="37.5" text-anchor="middle" class="sans bold" fill="#FFFFFF" font-size="12.5">3</text>
    <text x="879" y="38" class="sans bold ink" font-size="15.2">S3: Output Reconstruction</text>
    <text x="879" y="60" class="sans c-muted" font-size="13.2">Rebuild: {m("C")}{sub("out")} &#8776; {m("D")}{sub("in")} {m("c")}{sub("p", italic=True)} + {m("D")}{sub("out")} {m("c")}{sub("a", italic=True)} + {m("R")} {m("c")}{sub("m", italic=True)} &#160;(or 0)</text>
  </g>

  <!-- ====================================================================== -->
  <!-- ROW 2: THREE EQUAL-WIDTH STAGE PANELS (BOTH ENGINES AT EVERY STAGE)    -->
  <!-- ====================================================================== -->

  <!-- PANEL 1: STAGE S1 (x=14..398, w=384) -->
  <g id="layer-panel1-s1">
    <rect x="14" y="90" width="384" height="414" rx="12" fill="#F8FBFE" stroke="#B6CFE8" stroke-width="1.45"/>
    <text x="28" y="116" class="panel-title c-navy">DuckDB at S1: Adaptive Scan Gate</text>

    <!-- Floating 3D DICT_FSST Segment Icon -->
    <g id="icon-dict-segment" transform="translate(36, 232)">
      <polygon points="46,0 54,5 54,53 46,58" fill="#CFDFF0" stroke="{MUTED}" stroke-width="1.2" stroke-linejoin="round"/>
      <rect x="0" y="0" width="46" height="58" rx="2.5" fill="{BLUE_PALE}" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="0" y1="11.6" x2="46" y2="11.6" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="23.2" x2="46" y2="23.2" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="34.8" x2="46" y2="34.8" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="46.4" x2="46" y2="46.4" stroke="#64748B" stroke-width="1"/>
      <rect x="6" y="4" width="24" height="3.8" rx="1" fill="{BLUE_LIGHT}"/>
      <rect x="6" y="15.5" width="32" height="3.8" rx="1" fill="{BLUE}"/>
      <rect x="6" y="27" width="18" height="3.8" rx="1" fill="{BLUE_LIGHT}"/>
      <rect x="6" y="38.5" width="28" height="3.8" rx="1" fill="{BLUE}"/>
      <rect x="6" y="50" width="22" height="3.8" rx="1" fill="{BLUE_LIGHT}"/>
    </g>

    <text x="63" y="312" text-anchor="middle" class="sans bold" font-size="12.8">DICT_FSST</text>
    <text x="63" y="328" text-anchor="middle" class="sans bold" font-size="12.8">Segment</text>
    <text x="63" y="345" text-anchor="middle" class="sans-muted" font-size="11.2">{m("D")} entries,</text>
    <text x="63" y="360" text-anchor="middle" class="sans-muted" font-size="11.2">{m("v")} &#8804; 2,048</text>

    <!-- Two Scan-Site Entry Arrows -->
    <text x="122" y="236" text-anchor="middle" class="sans" font-size="11.0">Pushed</text>
    <text x="122" y="249" text-anchor="middle" class="sans" font-size="11.0">Filter</text>
    <line x1="96" y1="256" x2="148" y2="256" stroke="{MUTED}" stroke-width="1.6" marker-end="url(#arr-slate)"/>

    <line x1="96" y1="276" x2="148" y2="276" stroke="{MUTED}" stroke-width="1.6" marker-end="url(#arr-slate)"/>
    <text x="122" y="293" text-anchor="middle" class="sans" font-size="11.0">Selection</text>

    <!-- S1 Slim Vertical Native Gate Valve -->
    <text x="137" y="168" text-anchor="middle" class="sans bold" font-size="11.5">Native Gate:</text>
    <text x="137" y="184" text-anchor="middle" class="sans" font-size="11.8">{m("k")} &gt; &#8970;{m("v")}/64&#8971;</text>
    <text x="137" y="199" text-anchor="middle" class="sans-muted" font-size="11.0">(32 rows)</text>
    <rect x="153" y="223" width="13" height="84" rx="4" fill="#FDE4C8" stroke="{AMBER}" stroke-width="1.4"/>

    <!-- Split Curves -->
    <path d="M 166 265 C 183 265, 183 218, 202 218 L 210 218" fill="none" stroke="{BLUE_DEEP}" stroke-width="1.9" marker-end="url(#arr-blue)"/>
    <text x="191" y="205" text-anchor="middle" class="sans c-navy semi" font-size="11.0">{m("k")} &#8804; 32</text>

    <path d="M 166 265 C 183 265, 183 340, 202 340 L 210 340" fill="none" stroke="{RED_DEEP}" stroke-width="1.9" marker-end="url(#arr-red)"/>
    <text x="191" y="360" text-anchor="middle" class="sans c-red semi" font-size="11.0">{m("k")} &gt; 32</text>

    <!-- Sparse Flat Path Card -->
    <rect x="214" y="170" width="172" height="96" rx="9" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.6"/>
    <text x="226" y="191" class="sans bold" font-size="13.0">Sparse Flat Path</text>
    <text x="226" y="209" class="sans-muted" font-size="11.3">Row path: {m("R")}({m("c")}{sub("d", italic=True)} + {m("c")}{sub("e", italic=True)})</text>
    <g id="sparse-bar">
      {sparse_cells_svg}
    </g>
    <text x="226" y="256" class="sans-muted" font-size="10.6">Skips S2 caches &#8594; flat vector</text>

    <!-- EnsureDictionary() Card -->
    <rect x="214" y="288" width="172" height="106" rx="9" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.6"/>
    <text x="226" y="310" class="sans bold" font-size="13.0">EnsureDictionary()</text>
    <text x="226" y="328" class="sans-muted" font-size="11.2">Full build: {m("D")} {m("c")}{sub("d", italic=True)} (irreversible)</text>
    <g id="ensure-dict-grid">
      {dict_cells_svg}
    </g>

    <!-- Probe badge for cumulative row budget Seg(alpha) -->
    <rect x="28" y="404" width="358" height="26" rx="6" fill="{AMBER_PALE}" fill-opacity="0.6" stroke="{AMBER}" stroke-width="1.25" stroke-dasharray="4,2.5"/>
    <text x="207" y="421" text-anchor="middle" class="sans c-amber semi" font-size="11.2">S1 Deferral Probes: Select-only / Filter-only &#183; Row Budget Seg({m("&#945;")})</text>

    <!-- ClickHouse complementary S1 strip -->
    <rect x="28" y="438" width="358" height="54" rx="8" fill="{SLATE_BG}" stroke="{SLATE_BORDER}" stroke-width="1.25"/>
    <text x="40" y="457" class="sans bold ink" font-size="11.8">ClickHouse at S1 (LowCardinality):</text>
    <text x="40" y="476" class="sans-muted" font-size="11.1">Loads block's {m("D")}{sub("in")}-key dict stream statically (no sparse gate)</text>
  </g>

  <!-- PANEL 2: STAGE S2 (x=428..812, w=384) -->
  <g id="layer-panel2-s2">
    <rect x="428" y="90" width="384" height="414" rx="12" fill="#F8FBFE" stroke="#B6CFE8" stroke-width="1.45"/>
    <text x="442" y="116" class="panel-title c-navy">DuckDB at S2: Cache Gates &amp; Window</text>

    <!-- Filter Cache Card -->
    <rect x="442" y="130" width="356" height="48" rx="9" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.45"/>
    <g id="icon-funnel" transform="translate(454, 140)">
      <ellipse cx="12" cy="3.5" rx="11" ry="3.0" fill="#E2E8F0" stroke="{MUTED}" stroke-width="1.2"/>
      <path d="M 1 3.5 L 9.5 15 L 9.5 25 L 14.5 22.8 L 14.5 15 L 23 3.5" fill="#EEF2F6" stroke="{MUTED}" stroke-width="1.2" stroke-linejoin="round"/>
      <ellipse cx="12" cy="3.5" rx="11" ry="3.0" fill="#DCE4EE" stroke="{MUTED}" stroke-width="1.2"/>
    </g>
    <text x="488" y="150" class="sans bold" font-size="12.8">Filter Cache <tspan class="sans-muted" font-size="11.0" font-weight="400">(native)</tspan></text>
    <text x="488" y="168" class="sans-muted" font-size="11.1">Segment-wide predicate reuse (fed by pushed filters)</text>

    <!-- Expression Execution Card -->
    <rect x="442" y="185" width="356" height="191" rx="9" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1.35"/>

    <!-- Native Gate: Fill > 50% -->
    <text x="480" y="236" text-anchor="middle" class="sans bold" font-size="11.3">Native Gate:</text>
    <text x="480" y="252" text-anchor="middle" class="sans" font-size="11.6">Fill &gt; 50%</text>
    <text x="480" y="267" text-anchor="middle" class="sans-muted" font-size="10.8">({m("k")} &gt; 1,024)</text>
    <rect x="518" y="212" width="12" height="72" rx="4" fill="#FDE4C8" stroke="{AMBER}" stroke-width="1.4"/>

    <!-- Branch No (<= 50%) -> Unmemoized (E = R) -->
    <path d="M 530 230 C 542 230, 542 214, 550 214 L 554 214" fill="none" stroke="{BLUE_DEEP}" stroke-width="1.65" marker-end="url(#arr-blue)"/>
    <text x="542" y="207" text-anchor="middle" class="sans c-navy semi" font-size="10.2">No</text>

    <rect x="557" y="200" width="232" height="27" rx="6" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.25"/>
    <text x="565" y="218" class="sans" font-size="11.2"><tspan class="bold">Unmemoized</tspan> <tspan class="sans-muted">&#183; row-wise </tspan>{m("E")} = {m("R")}</text>

    <!-- Branch Yes (> 50%) -> Eager (native, E = D) -->
    <line x1="530" y1="266" x2="554" y2="266" stroke="{RED_DEEP}" stroke-width="1.7" marker-end="url(#arr-red)"/>
    <text x="542" y="259" text-anchor="middle" class="sans c-red semi" font-size="10.2">Yes</text>

    <rect x="557" y="253" width="232" height="48" rx="6" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.35"/>
    <text x="564" y="271" class="sans" font-size="11.3"><tspan class="bold">Eager (native)</tspan> &#183; {m("E")} = {m("D")}; cost {m("D")} {m("c")}{sub("e", italic=True)}</text>
    <g id="eager-bar">
      {eager_cells_svg}
    </g>

    <!-- Vertical Dashed Replacement Connector: OnDemand replaces Eager -->
    <line x1="620" y1="301" x2="620" y2="314" stroke="{AMBER}" stroke-width="1.6" stroke-dasharray="3,2" marker-end="url(#arr-amber)"/>
    <text x="629" y="311" class="sans semi c-amber" font-size="10.2">probe replaces Eager</text>

    <!-- Dashed Diagnostic Probe Card: OnDemand -->
    <rect x="557" y="316" width="232" height="54" rx="6" fill="{AMBER_PALE}" fill-opacity="0.55" stroke="{AMBER}" stroke-width="1.35" stroke-dasharray="5,3"/>
    <text x="564" y="330" class="sans bold c-amber" font-size="11.0">OnDemand (probe) &#183; <tspan class="ink" font-weight="400">{m("E")} = {m("U")}</tspan></text>
    <text x="564" y="343.5" class="sans-muted" font-size="10.4">Cost: {m("U")} {m("c")}{sub("e", italic=True)} + {m("R")} {m("c")}{sub("track")}</text>
    <g id="demand-bar">
      {demand_cells_svg}
    </g>

    <!-- Effective Reuse Window Bar -->
    <text x="620" y="394" text-anchor="middle" class="sans" font-size="12.0">
      <tspan class="bold">Post-Build Reuse Window </tspan>{m("&#961;")}{sub("w", italic=True)} = ({m("m")} &#8722; {m("b")}){m("k")} / {m("D")}
    </text>
    <rect x="442" y="401" width="136" height="14" fill="#FCD9B6" stroke="{AMBER}" stroke-width="1.15"/>
    <rect x="578" y="401" width="220" height="14" fill="{BLUE_LIGHT}" stroke="{BLUE_DEEP}" stroke-width="1.15"/>
    <text x="510" y="429" text-anchor="middle" class="sans-muted" font-size="10.8">Pre-build {m("b")} (spent)</text>
    <text x="688" y="429" text-anchor="middle" class="sans-muted" font-size="10.8">Remaining ({m("m")} &#8722; {m("b")}) vectors</text>

    <!-- ClickHouse complementary S2 strip -->
    <rect x="442" y="438" width="356" height="54" rx="8" fill="{SLATE_BG}" stroke="{SLATE_BORDER}" stroke-width="1.25"/>
    <text x="454" y="457" class="sans bold ink" font-size="11.8">ClickHouse at S2:</text>
    <text x="454" y="476" class="sans-muted" font-size="11.1">No fill gate; evaluates all {m("D")}{sub("in")} block keys eagerly ({m("E")} = {m("D")}{sub("in")})</text>
  </g>

  <!-- CONNECTOR PIPES: S1 -> S2 (DuckDB dict pipe & ClickHouse block stream pipe) -->
  <g id="layer-s1-to-s2-pipes">
    <path d="M 386 341 L 408 341 Q 413 341 413 335 L 413 159 Q 413 154 418 154 L 438 154"
          fill="none" stroke="{MUTED}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
    <path d="M 413 254 Q 413 249 418 249 L 438 249"
          fill="none" stroke="{MUTED}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
    <line x1="386" y1="465" x2="438" y2="465" stroke="{SLATE_BORDER}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
  </g>

  <!-- PANEL 3: STAGE S3 (x=842..1226, w=384) -->
  <g id="layer-panel3-s3">
    <rect x="842" y="90" width="384" height="414" rx="12" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1.45"/>

    <!-- DuckDB complementary S3 card at top (connected directly from S2!) -->
    <rect x="856" y="106" width="356" height="66" rx="9" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.45"/>
    <text x="868" y="127" class="sans bold c-navy" font-size="12.8">DuckDB at S3: Zero-Rebuild Output ({m("C")}{sub("out")} = 0)</text>
    <text x="868" y="145" class="sans-muted" font-size="11.1">Eager wraps output with input SelectionVector in {m("O")}(1);</text>
    <text x="868" y="161" class="sans-muted" font-size="11.1">Sparse &amp; OnDemand emit flat vectors directly</text>

    <!-- Divider inside S3 between DuckDB (C_out=0) and ClickHouse (C_out>0 vs CAST) -->
    <line x1="856" y1="184" x2="1212" y2="184" stroke="#CBD5E1" stroke-width="1.2" stroke-dasharray="4,3"/>
    <text x="856" y="206" class="panel-title ink">ClickHouse at S3: Rebuild vs. CAST</text>

    <!-- Floating 3-Tier MergeTree Block Icon -->
    <g id="icon-mergetree-block" transform="translate(866, 316)">
      <rect x="0" y="0" width="52" height="14" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="7" x2="26" y2="7" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="38" cy="7" r="2" fill="#64748B"/>
      <circle cx="45" cy="7" r="2" fill="#64748B"/>

      <rect x="0" y="18" width="52" height="14" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="25" x2="26" y2="25" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="38" cy="25" r="2" fill="#64748B"/>
      <circle cx="45" cy="25" r="2" fill="#64748B"/>

      <rect x="0" y="36" width="52" height="14" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="43" x2="26" y2="43" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="38" cy="43" r="2" fill="#64748B"/>
      <circle cx="45" cy="43" r="2" fill="#64748B"/>
    </g>

    <text x="892" y="387" text-anchor="middle" class="sans bold" font-size="12.5">MergeTree</text>
    <text x="892" y="403" text-anchor="middle" class="sans bold" font-size="12.5">Block</text>
    <text x="892" y="419" text-anchor="middle" class="sans-muted" font-size="11.0">65K rows &#183; {m("D")}{sub("in")}</text>

    <!-- Static vs Control Bar -->
    <line x1="922" y1="341" x2="950" y2="341" stroke="{MUTED}" stroke-width="1.65" marker-end="url(#arr-slate)"/>
    <text x="959" y="252" text-anchor="middle" class="sans bold" font-size="11.2">Static</text>
    <text x="959" y="266" text-anchor="middle" class="sans-muted" font-size="10.6">vs. CAST</text>
    <rect x="952" y="280" width="14" height="106" rx="4" fill="#E2E8F0" stroke="#64748B" stroke-width="1.3"/>

    <!-- Native Preserved vs Control CAST curves -->
    <path d="M 966 341 C 984 341, 984 296, 1004 296 L 1012 296" fill="none" stroke="{RED_DEEP}" stroke-width="1.9" marker-end="url(#arr-red)"/>
    <text x="994" y="284" text-anchor="middle" class="sans c-red semi" font-size="10.4">Native</text>

    <path d="M 966 341 C 984 341, 984 432, 1004 432 L 1012 432" fill="none" stroke="{AMBER}" stroke-width="1.9" stroke-dasharray="5,3" marker-end="url(#arr-amber)"/>
    <text x="986" y="454" text-anchor="middle" class="sans c-amber semi" font-size="10.4">Control</text>

    <!-- Preserved + ReverseIndex Card -->
    <rect x="1016" y="250" width="196" height="122" rx="9" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.6"/>
    <text x="1026" y="271" class="sans bold" font-size="12.5">Preserved + ReverseIndex</text>
    <text x="1026" y="288" class="sans-muted" font-size="10.8">Probes {m("D")}{sub("in")} + growth {m("D")}{sub("out")} + remap {m("R")}</text>
    <text x="1026" y="306" class="sans ink" font-size="10.8">{m("C")}{sub("out")} &#8776; {m("D")}{sub("in")} {m("c")}{sub("p", italic=True)} + {m("D")}{sub("out")} {m("c")}{sub("a", italic=True)} + {m("R")} {m("c")}{sub("m", italic=True)}</text>
    <g id="revindex-grid">
      {rev_cells_svg}
    </g>

    <!-- Same-Storage CAST Card -->
    <rect x="1016" y="390" width="196" height="102" rx="9" fill="#FFFFFF" stroke="{AMBER}" stroke-width="1.6" stroke-dasharray="5,3"/>
    <text x="1026" y="411" class="sans bold c-amber" font-size="12.6">Same-Storage CAST</text>
    <text x="1026" y="428" class="sans-muted" font-size="10.9">Eval {m("R")} rows directly, {m("C")}{sub("out")} = 0</text>
    <g id="cast-flat-columnstring">
      {cast_cells_svg}
    </g>
    <text x="1026" y="473" class="sans-muted" font-size="10.3">Flat ColumnString ({m("R")} rows, no rebuild)</text>
  </g>

  <!-- CONNECTOR PIPES: S2 -> S3 (DuckDB S2 -> DuckDB S3, ClickHouse S2 -> ClickHouse S3) -->
  <g id="layer-s2-to-s3-pipes">
    <path d="M 798 275 L 822 275 Q 827 275 827 269 L 827 144 Q 827 139 832 139 L 852 139"
          fill="none" stroke="{BLUE_DEEP}" stroke-width="1.75" marker-end="url(#arr-blue)"/>
    <path d="M 798 465 L 822 465 Q 827 465 827 459 L 827 346 Q 827 341 832 341 L 860 341"
          fill="none" stroke="{SLATE_BORDER}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
  </g>
  </g>
</svg>
'''
    return svg


def main() -> None:
    import argparse, shutil, subprocess
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", type=Path, default=ROOT / "figures")
    args = ap.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    svg_text = build_svg()
    svg_path = args.out_dir / "fig1_pipeline_mismatch.svg"
    pdf_path = args.out_dir / "fig1_pipeline_mismatch.pdf"
    png_path = args.out_dir / "fig1_pipeline_mismatch.png"
    svg_path.write_text(svg_text, encoding="utf-8")
    if shutil.which("rsvg-convert"):
        subprocess.run(["rsvg-convert", "-f", "pdf", "-o", str(pdf_path), str(svg_path)], check=True)
        subprocess.run(["rsvg-convert", "-f", "png", "-w", "2600", "-o", str(png_path), str(svg_path)], check=True)
        print(f"Rendered fig1_pipeline_mismatch via rsvg-convert -> {args.out_dir}")
    elif pdf_path.exists():
        print(f"Wrote {svg_path.name}; retained existing {pdf_path.name}")
    else:
        print(f"Wrote {svg_path.name} (install rsvg-convert to also rasterize PDF/PNG)")


if __name__ == "__main__":
    main()
