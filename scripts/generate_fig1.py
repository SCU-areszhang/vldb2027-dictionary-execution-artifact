#!/usr/bin/env python3
"""
Generate Variant D of Figure 1: preserves the exact publication visual craft of
`figures_v3/fig1_pipeline_mismatch.svg` (pure white cards on soft tinted panels,
3 equal 398px columns on 1300px canvas, floating 3D Segment/Funnel/MergeTree icons,
slim vertical threshold gate valves, large crisp 15px micro-cells, and unified
Row 1 + Row 2 numbered cost-accounting strip), while removing Row 4 empirical
result cards and incorporating all Prof. Ouyang structural & notational fixes:
  1. Exact Eq. (1)-(4) dimensional/notational alignment (zero middot ambiguity).
  2. Explicit Fill <= 50% -> Unmemoized (E = R) branch and vertical dashed
     "replaces Eager" connector from Eager into OnDemand.
  3. Explicit Sparse Flat exit (flat output; skips dict caches) and filter-site
     pipe label into Filter Cache.
  4. Strict 4-item legend strip matching every card/gate visual style 1-to-1.
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
W = 1300
H = 540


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
    INK = "#1E293B"
    MUTED = "#475569"

    # Panel 1 sparse vector cells (10 crisp 14x15 cells, indices 2 and 8 active)
    sparse_cells = []
    for i in range(10):
        cx = 242 + i * 14
        fill = BLUE if i in (2, 8) else BLUE_PALE
        sparse_cells.append(
            f'<rect x="{cx}" y="264" width="14" height="15" fill="{fill}" stroke="{BLUE_DEEP}" stroke-width="1.05"/>'
        )
    sparse_cells_svg = "\n      ".join(sparse_cells)

    # Panel 1 EnsureDictionary 4x3 table icon (15x13 cells)
    dict_cells = []
    for r in range(3):
        for c in range(4):
            cx = 282 + c * 15
            cy = 390 + r * 13
            fill = RED_LIGHT if r == 0 else (RED_PALE if c == 0 else "#FFFFFF")
            dict_cells.append(
                f'<rect x="{cx}" y="{cy}" width="15" height="13" fill="{fill}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
            )
    dict_cells_svg = "\n      ".join(dict_cells)

    # Panel 2 Eager 14 cells (all filled red-light, 15.2x14)
    eager_cells = []
    for i in range(14):
        cx = 592 + i * 15.2
        eager_cells.append(
            f'<rect x="{cx:.1f}" y="324" width="15.2" height="14" fill="{RED_LIGHT}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
        )
    eager_cells_svg = "\n      ".join(eager_cells)

    # Panel 2 OnDemand 14 cells (sparse active vivid amber, 15.2x14)
    demand_cells = []
    for i in range(14):
        cx = 592 + i * 15.2
        fill = AMBER if i in (1, 4, 8, 12) else AMBER_PALE
        demand_cells.append(
            f'<rect x="{cx:.1f}" y="394" width="15.2" height="14" fill="{fill}" stroke="{AMBER}" stroke-width="1.0"/>'
        )
    demand_cells_svg = "\n      ".join(demand_cells)

    # Panel 3 ReverseIndex 4x3 hash table icon (15x13 cells)
    rev_cells = []
    for r in range(3):
        for c in range(4):
            cx = 1142 + c * 15
            cy = 276 + r * 13
            if r == 0:
                fill = RED_LIGHT
            elif (r == 1 and c in (0, 2)) or (r == 2 and c == 1):
                fill = RED_PALE
            else:
                fill = "#FFFFFF"
            rev_cells.append(
                f'<rect x="{cx}" y="{cy}" width="15" height="13" fill="{fill}" stroke="{RED_DEEP}" stroke-width="1.0"/>'
            )
    rev_cells_svg = "\n      ".join(rev_cells)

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
      .panel-title {{ font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; font-weight: 700; font-size: 16.2px; }}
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
  <!-- ROW 1: DUAL-ENGINE SCOPE HEADERS                                       -->
  <!-- ====================================================================== -->
  <g id="layer-engine-headers">
    <rect x="16" y="12" width="828" height="56" rx="10" fill="{BLUE_PALE}" stroke="{BLUE_DEEP}" stroke-width="1.5"/>
    <text x="430" y="36" text-anchor="middle" class="sans bold c-navy" font-size="18.2">DuckDB &#183; DICT_FSST</text>
    <text x="430" y="56" text-anchor="middle" class="sans c-muted" font-size="13.5">Runtime Gates (Native) &amp; Diagnostic Probes (Row Budget, OnDemand)</text>

    <rect x="886" y="12" width="398" height="56" rx="10" fill="#F1F5F9" stroke="#64748B" stroke-width="1.5"/>
    <text x="1085" y="36" text-anchor="middle" class="sans bold ink" font-size="18.2">ClickHouse &#183; LowCardinality(String)</text>
    <text x="1085" y="56" text-anchor="middle" class="sans c-muted" font-size="13.5">Static Type-Preserving Execution vs. Same-Storage CAST</text>

    <line x1="865" y1="14" x2="865" y2="66" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="5,4"/>
  </g>

  <!-- ====================================================================== -->
  <!-- ROW 2: UNIFIED STAGE & COST-ACCOUNTING BAR (EQ. 1 - 4 ALIGNED)         -->
  <!-- ====================================================================== -->
  <g id="layer-stage-bar">
    <rect x="16" y="80" width="1268" height="62" rx="10" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1.35"/>

    <!-- Stage 1 -->
    <circle cx="48" cy="101" r="10.2" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.4"/>
    <text x="48" y="105.5" text-anchor="middle" class="sans bold c-navy" font-size="12.2">1</text>
    <text x="66" y="106" class="sans bold" font-size="15.2">Scan Preparation (F1)</text>
    <text x="66" y="128" class="sans" font-size="13.8">Build cost: {m("D")} {m("c")}{sub("d", italic=True)}</text>

    <line x1="398" y1="111" x2="434" y2="111" stroke="{MUTED}" stroke-width="1.7" marker-end="url(#arr-slate)"/>

    <!-- Stage 2 -->
    <circle cx="468" cy="101" r="10.2" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.4"/>
    <text x="468" y="105.5" text-anchor="middle" class="sans bold c-navy" font-size="12.2">2</text>
    <text x="486" y="106" class="sans bold" font-size="15.2">Consumer Reuse (F2)</text>
    <text x="486" y="128" class="sans" font-size="13.8">Eval + tracking: {m("E")} {m("c")}{sub("e", italic=True)} + {m("R")} {m("c")}{sub("track")}</text>

    <line x1="865" y1="92" x2="865" y2="130" stroke="#94A3B8" stroke-width="1.4" stroke-dasharray="5,4"/>

    <!-- Stage 3 -->
    <circle cx="912" cy="101" r="10.2" fill="#FFFFFF" stroke="{INK}" stroke-width="1.4"/>
    <text x="912" y="105.5" text-anchor="middle" class="sans bold ink" font-size="12.2">3</text>
    <text x="930" y="106" class="sans bold" font-size="15.2">Output Reconstruction (F3)</text>
    <text x="930" y="128" class="sans" font-size="13.8">Rebuild: {m("D")}{sub("in")} {m("c")}{sub("p", italic=True)} + {m("D")}{sub("out")} {m("c")}{sub("a", italic=True)} + {m("R")} {m("c")}{sub("m", italic=True)}</text>
  </g>

  <line x1="865" y1="158" x2="865" y2="490" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="5,4"/>

  <!-- ====================================================================== -->
  <!-- ROW 3: THREE EQUAL-WIDTH (398px) MECHANISM PANELS                      -->
  <!-- ====================================================================== -->

  <!-- PANEL 1: DUCKDB COMPRESSED SCAN PATH (F1) -->
  <g id="layer-panel1-scan">
    <rect x="16" y="156" width="398" height="342" rx="12" fill="#F8FBFE" stroke="#B6CFE8" stroke-width="1.45"/>
    <text x="34" y="185" class="panel-title c-navy">Compressed Scan Path (Coupling 1)</text>

    <!-- Floating 3D DICT_FSST Segment Icon -->
    <g id="icon-dict-segment" transform="translate(46, 272)">
      <polygon points="48,0 56,5 56,55 48,60" fill="#CFDFF0" stroke="{MUTED}" stroke-width="1.2" stroke-linejoin="round"/>
      <rect x="0" y="0" width="48" height="60" rx="2.5" fill="{BLUE_PALE}" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="0" y1="12" x2="48" y2="12" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="24" x2="48" y2="24" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="36" x2="48" y2="36" stroke="#64748B" stroke-width="1"/>
      <line x1="0" y1="48" x2="48" y2="48" stroke="#64748B" stroke-width="1"/>
      <rect x="6" y="4" width="26" height="4" rx="1" fill="{BLUE_LIGHT}"/>
      <rect x="6" y="16" width="34" height="4" rx="1" fill="{BLUE}"/>
      <rect x="6" y="28" width="20" height="4" rx="1" fill="{BLUE_LIGHT}"/>
      <rect x="6" y="40" width="30" height="4" rx="1" fill="{BLUE}"/>
      <rect x="6" y="52" width="24" height="4" rx="1" fill="{BLUE_LIGHT}"/>
    </g>

    <text x="74" y="354" text-anchor="middle" class="sans bold" font-size="13.5">DICT_FSST</text>
    <text x="74" y="371" text-anchor="middle" class="sans bold" font-size="13.5">Segment</text>
    <text x="74" y="389" text-anchor="middle" class="sans-muted" font-size="11.2">{m("D")}-entry FSST dict,</text>
    <text x="74" y="404" text-anchor="middle" class="sans-muted" font-size="11.2">{m("v")} = 2,048 rows</text>

    <!-- Two Scan-Site Entry Arrows -->
    <text x="134" y="274" text-anchor="middle" class="sans" font-size="11.0">Pushed</text>
    <text x="134" y="287" text-anchor="middle" class="sans" font-size="11.0">Filter</text>
    <line x1="108" y1="295" x2="162" y2="295" stroke="{MUTED}" stroke-width="1.6" marker-end="url(#arr-slate)"/>

    <line x1="108" y1="315" x2="162" y2="315" stroke="{MUTED}" stroke-width="1.6" marker-end="url(#arr-slate)"/>
    <text x="134" y="333" text-anchor="middle" class="sans" font-size="11.0">Selection</text>

    <!-- F1 Slim Vertical Native Gate Valve -->
    <text x="145" y="207" text-anchor="middle" class="sans bold" font-size="11.6">Native Gate:</text>
    <text x="145" y="223" text-anchor="middle" class="sans" font-size="11.8">{m("k")} &gt; &#8970;{m("v")}/64&#8971;</text>
    <text x="145" y="238" text-anchor="middle" class="sans-muted" font-size="10.8">(32 rows)</text>
    <rect x="167" y="262" width="14" height="86" rx="4" fill="#FDE4C8" stroke="{AMBER}" stroke-width="1.4"/>

    <!-- Smooth Split Curves (horizontal lead-in for crisp arrowheads) -->
    <path d="M 181 305 C 198 305, 198 256, 217 256 L 224 256" fill="none" stroke="{BLUE_DEEP}" stroke-width="1.9" marker-end="url(#arr-blue)"/>
    <text x="206" y="242" text-anchor="middle" class="sans c-navy semi" font-size="11.0">{m("k")} &#8804; 32</text>

    <path d="M 181 305 C 198 305, 198 384, 217 384 L 224 384" fill="none" stroke="{RED_DEEP}" stroke-width="1.9" marker-end="url(#arr-red)"/>
    <text x="206" y="404" text-anchor="middle" class="sans c-red semi" font-size="11.0">{m("k")} &gt; 32</text>

    <!-- Sparse Flat Path Card (pure white card, crisp blue border) -->
    <rect x="228" y="206" width="170" height="98" rx="9" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.6"/>
    <text x="242" y="228" class="sans bold" font-size="13.4">Sparse Flat Path</text>
    <text x="242" y="246" class="sans-muted" font-size="11.3">Row path: {m("R")}({m("c")}{sub("d", italic=True)} + {m("c")}{sub("e", italic=True)})</text>
    <g id="sparse-bar">
      {sparse_cells_svg}
    </g>
    <text x="242" y="294" class="sans-muted" font-size="10.4">Skips dict caches &#8594; flat output</text>

    <!-- EnsureDictionary() Card (pure white card, crisp red border) -->
    <rect x="228" y="330" width="170" height="114" rx="9" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.6"/>
    <text x="242" y="353" class="sans bold" font-size="13.4">EnsureDictionary()</text>
    <text x="242" y="371" class="sans-muted" font-size="11.3">Full build: {m("D")} {m("c")}{sub("d", italic=True)} (irreversible)</text>
    <g id="ensure-dict-grid">
      {dict_cells_svg}
    </g>

    <text x="215" y="476" text-anchor="middle" class="sans-muted" font-size="11.1">Pushed filter feeds Filter Cache; selection does not</text>
  </g>

  <!-- PANEL 2: DUCKDB DOWNSTREAM OPERATOR REUSE (F2) -->
  <g id="layer-panel2-reuse">
    <rect x="446" y="156" width="398" height="342" rx="12" fill="#F8FBFE" stroke="#B6CFE8" stroke-width="1.45"/>
    <text x="464" y="185" class="panel-title c-navy">Downstream Reuse (Coupling 2)</text>

    <!-- Filter Cache Card (pure white, navy border matching legend) -->
    <rect x="464" y="198" width="364" height="50" rx="9" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.45"/>
    <g id="icon-funnel" transform="translate(477, 208)">
      <ellipse cx="13" cy="3.8" rx="12" ry="3.2" fill="#E2E8F0" stroke="{MUTED}" stroke-width="1.2"/>
      <path d="M 1 3.8 L 10 16 L 10 27 L 16 24.5 L 16 16 L 25 3.8" fill="#EEF2F6" stroke="{MUTED}" stroke-width="1.2" stroke-linejoin="round"/>
      <ellipse cx="13" cy="3.8" rx="12" ry="3.2" fill="#DCE4EE" stroke="{MUTED}" stroke-width="1.2"/>
    </g>
    <text x="516" y="219" class="sans bold" font-size="13.4">Filter Cache <tspan class="sans-muted" font-size="11.0" font-weight="400">(native)</tspan></text>
    <text x="516" y="237" class="sans-muted" font-size="11.2">Segment-wide predicate reuse (fed by pushed filters)</text>

    <!-- Expression Execution Card -->
    <rect x="464" y="257" width="364" height="165" rx="9" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="1.35"/>

    <!-- Native Gate: Fill > 50% (slim vertical amber valve) -->
    <text x="502" y="299" text-anchor="middle" class="sans bold" font-size="11.4">Native Gate:</text>
    <text x="502" y="315" text-anchor="middle" class="sans" font-size="11.8">Fill &gt; 50%</text>
    <text x="502" y="330" text-anchor="middle" class="sans-muted" font-size="10.7">({m("k")} &gt; 1,024)</text>
    <rect x="541" y="274" width="12" height="68" rx="4" fill="#FDE4C8" stroke="{AMBER}" stroke-width="1.4"/>

    <!-- Branch No (<= 50%) -> Unmemoized (E = R) -->
    <path d="M 553 292 C 567 292, 566 278, 577 278 L 582 278" fill="none" stroke="{BLUE_DEEP}" stroke-width="1.65" marker-end="url(#arr-blue)"/>
    <text x="568" y="271" text-anchor="middle" class="sans c-navy semi" font-size="9.8">No</text>

    <rect x="585" y="265" width="234" height="26" rx="6" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.25"/>
    <text x="594" y="282" class="sans" font-size="11.3"><tspan class="bold">Unmemoized</tspan> <tspan class="sans-muted">(native) &#183; row-wise </tspan>{m("E")} = {m("R")}</text>

    <!-- Branch Yes (> 50%) -> Eager (native, E = D) -->
    <line x1="553" y1="322" x2="582" y2="322" stroke="{RED_DEEP}" stroke-width="1.7" marker-end="url(#arr-red)"/>
    <text x="568" y="315" text-anchor="middle" class="sans c-red semi" font-size="9.8">Yes</text>

    <rect x="585" y="298" width="234" height="47" rx="6" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.35"/>
    <text x="593" y="315" class="sans" font-size="11.4"><tspan class="bold">Eager (native)</tspan> &#183; {m("E")} = {m("D")}; cost {m("D")} {m("c")}{sub("e", italic=True)}</text>
    <g id="eager-bar">
      {eager_cells_svg}
    </g>

    <!-- Vertical Dashed Replacement Connector: OnDemand replaces Eager -->
    <line x1="650" y1="345" x2="650" y2="358" stroke="{AMBER}" stroke-width="1.6" stroke-dasharray="3,2" marker-end="url(#arr-amber)"/>
    <text x="659" y="355" class="sans semi c-amber" font-size="9.8">probe replaces Eager</text>

    <!-- Dashed Diagnostic Probe Card: OnDemand -->
    <rect x="585" y="361" width="234" height="54" rx="6" fill="{AMBER_PALE}" fill-opacity="0.52" stroke="{AMBER}" stroke-width="1.35" stroke-dasharray="5,3"/>
    <text x="593" y="374.5" class="sans bold c-amber" font-size="11.0">OnDemand (probe)</text>
    <text x="593" y="387.5" class="sans-muted" font-size="10.3">{m("E")} = {m("U")}; cost {m("U")} {m("c")}{sub("e", italic=True)} + {m("R")} {m("c")}{sub("track")}</text>
    <g id="demand-bar">
      {demand_cells_svg}
    </g>

    <!-- Effective Reuse Window Bar -->
    <text x="646" y="441" text-anchor="middle" class="sans" font-size="12.6">
      <tspan class="bold">Effective Reuse Window </tspan>{m("&#961;")}{sub("w", italic=True)} = ({m("m")} &#8722; {m("b")}){m("k")} / {m("D")}
    </text>
    <rect x="464" y="450" width="144" height="16" fill="#FCD9B6" stroke="{AMBER}" stroke-width="1.15"/>
    <rect x="608" y="450" width="220" height="16" fill="{BLUE_LIGHT}" stroke="{BLUE_DEEP}" stroke-width="1.15"/>
    <line x1="464" y1="445" x2="464" y2="471" stroke="{MUTED}" stroke-width="1.3"/>
    <line x1="608" y1="447" x2="608" y2="469" stroke="{MUTED}" stroke-width="1.2"/>
    <line x1="828" y1="445" x2="828" y2="471" stroke="{MUTED}" stroke-width="1.3"/>
    <text x="536" y="484" text-anchor="middle" class="sans-muted" font-size="11.2">Pre-build {m("b")} (spent)</text>
    <text x="718" y="484" text-anchor="middle" class="sans-muted" font-size="11.2">Remaining ({m("m")} &#8722; {m("b")}) vectors</text>
  </g>

  <!-- CONNECTOR PIPE: Panel 1 EnsureDictionary() -> Panel 2 Consumers -->
  <g id="layer-p1-to-p2-pipe">
    <path d="M 398 386 L 424 386 Q 430 386 430 380 L 430 229 Q 430 223 436 223 L 460 223"
          fill="none" stroke="{MUTED}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
    <text x="445" y="216" text-anchor="middle" class="sans-muted" font-size="9.4">filter</text>
    <path d="M 430 318 Q 430 312 436 312 L 460 312"
          fill="none" stroke="{MUTED}" stroke-width="1.75" marker-end="url(#arr-slate)"/>
  </g>

  <!-- PANEL 3: CLICKHOUSE MERGETREE BLOCK EXECUTION (F3) -->
  <g id="layer-panel3-clickhouse">
    <rect x="886" y="156" width="398" height="342" rx="12" fill="#F8FAFC" stroke="#CBD5E1" stroke-width="1.45"/>
    <text x="904" y="185" class="panel-title ink">MergeTree Block Execution (Coupling 3)</text>

    <!-- Floating 3-Tier MergeTree Block Icon -->
    <g id="icon-mergetree-block" transform="translate(914, 280)">
      <rect x="0" y="0" width="54" height="15" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="7.5" x2="27" y2="7.5" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="40" cy="7.5" r="2" fill="#64748B"/>
      <circle cx="47" cy="7.5" r="2" fill="#64748B"/>

      <rect x="0" y="19" width="54" height="15" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="26.5" x2="27" y2="26.5" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="40" cy="26.5" r="2" fill="#64748B"/>
      <circle cx="47" cy="26.5" r="2" fill="#64748B"/>

      <rect x="0" y="38" width="54" height="15" rx="2.5" fill="#DCE6F2" stroke="{MUTED}" stroke-width="1.3"/>
      <line x1="7" y1="45.5" x2="27" y2="45.5" stroke="{MUTED}" stroke-width="1.4" stroke-linecap="round"/>
      <circle cx="40" cy="45.5" r="2" fill="#64748B"/>
      <circle cx="47" cy="45.5" r="2" fill="#64748B"/>
    </g>

    <text x="941" y="356" text-anchor="middle" class="sans bold" font-size="13.5">MergeTree</text>
    <text x="941" y="373" text-anchor="middle" class="sans bold" font-size="13.5">Block</text>
    <text x="941" y="391" text-anchor="middle" class="sans-muted" font-size="11.2">65K rows &#183; {m("D")}{sub("in")} keys</text>

    <!-- Static vs Control Bar -->
    <line x1="974" y1="307" x2="1010" y2="307" stroke="{MUTED}" stroke-width="1.65" marker-end="url(#arr-slate)"/>
    <text x="1020" y="224" text-anchor="middle" class="sans bold" font-size="11.3">Static</text>
    <text x="1020" y="238" text-anchor="middle" class="sans-muted" font-size="10.7">vs. Control</text>
    <rect x="1016" y="260" width="16" height="94" rx="4" fill="#E2E8F0" stroke="#64748B" stroke-width="1.3"/>

    <!-- Smooth Solid Native Path vs Dashed Control Path -->
    <path d="M 1032 307 C 1049 307, 1049 264, 1066 264 L 1072 264" fill="none" stroke="{RED_DEEP}" stroke-width="1.9" marker-end="url(#arr-red)"/>
    <text x="1055" y="254" text-anchor="middle" class="sans c-red semi" font-size="10.3">Native</text>

    <path d="M 1032 307 C 1049 307, 1049 392, 1066 392 L 1072 392" fill="none" stroke="{AMBER}" stroke-width="1.9" stroke-dasharray="5,3" marker-end="url(#arr-amber)"/>
    <text x="1053" y="411" text-anchor="middle" class="sans c-amber semi" font-size="10.3">Control</text>

    <!-- Preserved + ReverseIndex Card (pure white, crisp red border) -->
    <rect x="1076" y="206" width="194" height="122" rx="9" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.6"/>
    <text x="1087" y="228" class="sans bold" font-size="12.5">Preserved + ReverseIndex</text>
    <text x="1087" y="245" class="sans-muted" font-size="10.6">Eval {m("D")}{sub("in")} keys; rebuild dict</text>
    <text x="1087" y="263" class="sans ink" font-size="10.6">{m("C")}{sub("out")} = {m("D")}{sub("in")} {m("c")}{sub("p", italic=True)} + {m("D")}{sub("out")} {m("c")}{sub("a", italic=True)} + {m("R")} {m("c")}{sub("m", italic=True)}</text>
    <g id="revindex-grid">
      {rev_cells_svg}
    </g>

    <!-- Same-Storage CAST Card (pure white, crisp dashed amber border matching legend) -->
    <rect x="1076" y="346" width="194" height="98" rx="9" fill="#FFFFFF" stroke="{AMBER}" stroke-width="1.6" stroke-dasharray="5,3"/>
    <text x="1087" y="369" class="sans bold c-amber" font-size="12.8">Same-Storage CAST</text>
    <text x="1087" y="387" class="sans-muted" font-size="10.8">Flat String; eval {m("R")} rows, {m("C")}{sub("out")} = 0</text>
    <rect x="1095" y="405" width="156" height="16" rx="1.5" fill="{AMBER_PALE}" stroke="{AMBER}" stroke-width="1.05"/>

    <text x="1085" y="476" text-anchor="middle" class="sans-muted" font-size="11.1">No runtime branch in ClickHouse; schema sets layout</text>
  </g>

  <!-- ====================================================================== -->
  <!-- ROW 4: STRICT 4-ITEM LEGEND STRIP (1-TO-1 WITH CARD/GATE STYLES)       -->
  <!-- ====================================================================== -->
  <g id="layer-legend">
    <rect x="198" y="513" width="20" height="13" rx="3" fill="#FFFFFF" stroke="{BLUE_DEEP}" stroke-width="1.5"/>
    <text x="226" y="524" class="sans-muted" font-size="12.0">Row-wise / native filter reuse</text>

    <rect x="444" y="511" width="8" height="17" rx="2.5" fill="#FDE4C8" stroke="{AMBER}" stroke-width="1.3"/>
    <text x="460" y="524" class="sans-muted" font-size="12.0">Native threshold gate</text>

    <rect x="634" y="513" width="20" height="13" rx="3" fill="#FFFFFF" stroke="{RED_DEEP}" stroke-width="1.5"/>
    <text x="662" y="524" class="sans-muted" font-size="12.0">Fixed-dictionary / rebuild work</text>

    <rect x="896" y="513" width="20" height="13" rx="3" fill="{AMBER_PALE}" fill-opacity="0.55" stroke="{AMBER}" stroke-width="1.5" stroke-dasharray="3.5,2.2"/>
    <text x="924" y="524" class="sans-muted" font-size="12.0">Diagnostic probe / control</text>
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
