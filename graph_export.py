"""
graph_export.py  v20

New features:
  1. Dagre layout option — hierarchical top-down funding tree
  2. Cluster color palette — each cluster gets a distinct color ring
  3. Whale / dev / LP wallet detection from wallet summaries
  4. Funding depth visualization — exchange→wallet→sniper chain
  5. Time slider — replay graph state over timestamp timeline
"""

from __future__ import annotations
import json
import heapq
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from bundle_engine import BundleCluster

# ── Constants ─────────────────────────────────────────────────────────────
MAX_NODES   = 150
MAX_EDGES   = 300
TIME_WINDOW = 10   # seconds — TIME_CORR if delta <= this, else TOKEN_BUY

# Wallet type colors
NODE_COLORS = {
    "sniper":         "#ef4444",
    "mev_bot":        "#f97316",
    "bundle":         "#eab308",
    "nft_sniper":     "#a855f7",
    "organic_trader": "#22c55e",
    "funder":         "#3b82f6",
    "whale":          "#06b6d4",   # new
    "dev_wallet":     "#f43f5e",   # new
    "lp_wallet":      "#84cc16",   # new
    "unknown":        "#6b7280",
}

EDGE_COLORS = {
    "FUNDED_BY": "#3b82f6",
    "TIME_CORR":  "#ef4444",
    "TOKEN_BUY":  "#f97316",
    "DEPTH_1":    "#60a5fa",   # direct funder
    "DEPTH_2":    "#93c5fd",   # one hop
    "DEPTH_3":    "#bfdbfe",   # two hops
}

# Cluster color palette — rings around wallet nodes per cluster
CLUSTER_PALETTE = [
    "#ef4444", "#3b82f6", "#22c55e", "#f97316",
    "#a855f7", "#06b6d4", "#f43f5e", "#eab308",
]

# Whale threshold: total SOL bought
WHALE_SOL_THRESHOLD  = 50.0    # buy_sol_total >= this → whale
WHALE_BAL_THRESHOLD  = 200.0   # OR wallet_balance >= this (split buyers)
DEV_TOKEN_THRESHOLD  = 2       # tokens_traded <= this = likely dev/single launch
LP_PROGRAM_SIGNAL    = "raydium_amm"
FUNDING_DEPTH        = 4       # max hops to walk up funding chain (configurable)


# ── Public API ────────────────────────────────────────────────────────────

def generate_html(
    clusters:         list,
    token:            str,
    wallet_summaries: dict | None = None,
    funding_tree:     dict | None = None,
    funding_depth:    int         = FUNDING_DEPTH,   # Fix 3: configurable
) -> str:
    if not clusters:
        elements = {"nodes": [], "edges": [], "events": []}
    elif hasattr(clusters[0], "to_dict"):
        elements = _build_elements(
            clusters,
            wallet_summaries or {},
            funding_tree     or {},
            funding_depth    = funding_depth,
        )
    else:
        elements = {"nodes": [], "edges": [], "events": []}

    cluster_meta = _build_cluster_meta(clusters)
    top_score    = max((c.bundle_score for c in clusters), default=0) if clusters else 0

    return _HTML_TEMPLATE.format(
        token         = token,
        token_short   = token[:8] + "…" + token[-4:],
        graph_json    = json.dumps(elements, indent=2),
        cluster_meta  = json.dumps(cluster_meta, indent=2),
        summary_data  = json.dumps(_build_summary(clusters, token), indent=2),
        top_score     = f"{top_score:.2f}",
        score_label   = _score_label(top_score),
        score_color   = _score_color(top_score),
        cluster_count = len(clusters),
        wallet_count  = sum(len(c.wallets) for c in clusters) if clusters else 0,
        node_colors   = json.dumps(NODE_COLORS),
        edge_colors   = json.dumps(EDGE_COLORS),
        cluster_palette = json.dumps(CLUSTER_PALETTE),
    )


# ── Wallet type enhancement ───────────────────────────────────────────────

def _enhance_wallet_type(
    wallet:   str,
    base_type: str,
    summary:  dict,
) -> str:
    """
    Override wallet_type with whale/dev/lp signals from summary data.
    Called during node building.
    """
    if not summary:
        return base_type

    buy_total     = summary.get("buy_sol_total",  0.0)
    balance       = summary.get("balance_sol",    0.0)   # if available from summary
    tokens_traded = summary.get("tokens_traded",  999)
    top_progs     = summary.get("top_programs",   [])

    if buy_total >= WHALE_SOL_THRESHOLD or balance >= WHALE_BAL_THRESHOLD:
        return "whale"
    if tokens_traded <= DEV_TOKEN_THRESHOLD:
        return "dev_wallet"
    if LP_PROGRAM_SIGNAL in top_progs and base_type not in ("sniper", "mev_bot"):
        return "lp_wallet"
    return base_type


# ── Graph elements builder ────────────────────────────────────────────────

def _build_elements(
    clusters:         list,
    wallet_summaries: dict,
    funding_tree:     dict,
    funding_depth:    int = FUNDING_DEPTH,   # Fix 3
) -> dict:
    nodes: list[dict] = []
    edges: list[dict] = []
    seen_n: set[str]                = set()
    seen_e: set[tuple[str,str,str]] = set()   # Fix 3: tuple hashes faster than concatenated str

    # Assign cluster colors
    cluster_colors: dict[str, str] = {}
    for i, cl in enumerate(clusters):
        cluster_colors[cl.root_funder] = CLUSTER_PALETTE[i % len(CLUSTER_PALETTE)]

    # Collect all events for time slider: (timestamp, wallet, event_type)
    events: list[dict] = []

    for cl_idx, cl in enumerate(clusters):
        root        = cl.root_funder
        alpha       = cl.alpha_signals
        cl_color    = cluster_colors.get(root, CLUSTER_PALETTE[0])

        # Fix 1: O(1) index map instead of O(n) list.index() per wallet
        wallet_ts_map: dict[str, int] = {
            w: ts for w, ts in zip(cl.wallets, cl.timestamps)
        }

        # Wallet nodes
        for w in cl.wallets:
            if w not in seen_n:
                if len(nodes) >= MAX_NODES:
                    continue
                summary   = wallet_summaries.get(w, {})
                base_type = cl.wallet_types.get(w, "unknown")
                wtype     = _enhance_wallet_type(w, base_type, summary)

                tags = []
                if w in alpha.get("fresh_wallets",    []): tags.append("fresh")
                if w in alpha.get("jito_bundle",      []): tags.append("jito")
                if w in alpha.get("coordinated_sell", []): tags.append("sell")
                if w in alpha.get("wallet_reuse",     []): tags.append("reuse")

                nodes.append({"data": {
                    "id":            w,
                    "label":         w[:6] + "…",
                    "fullAddress":   w,
                    "wallet_type":   wtype,
                    "bundle_score":  cl.bundle_score,
                    "cluster_id":    root,
                    "cluster_color": cl_color,   # for ring styling
                    "is_jito":       "jito" in tags,
                    "is_reuse":      "reuse" in tags,
                    "buy_sol":       summary.get("buy_sol_total", 0),
                    "tags":          tags,
                }})
                seen_n.add(w)

                # Fix 1 + Fix 2: O(1) lookup + richer event types
                ts = wallet_ts_map.get(w)
                if ts is not None:
                    events.append({"ts": ts, "wallet": w, "type": "buy"})

                # Sell events from alpha signals
                if w in alpha.get("coordinated_sell", []):
                    sell_ts = ts + 30 if ts else 0   # approximate: 30s after buy
                    events.append({"ts": sell_ts, "wallet": w, "type": "sell"})

                # Fund event: funder→wallet (before first buy)
                if funding_tree and w in funding_tree:
                    fund_ts = (ts - 30) if ts else 0  # funder sent SOL before buy
                    events.append({"ts": fund_ts, "wallet": w, "type": "fund"})

        # Funder node
        if root and root not in seen_n and len(nodes) < MAX_NODES:
            nodes.append({"data": {
                "id":            root,
                "label":         root[:6] + "… ★",
                "fullAddress":   root,
                "wallet_type":   "funder",
                "bundle_score":  cl.bundle_score,
                "cluster_id":    root,
                "cluster_color": cl_color,
                "is_jito":       False,
                "is_reuse":      False,
                "tags":          ["funder"],
            }})
            seen_n.add(root)

        # FUNDED_BY edges (direct: funder → wallet)
        for w in cl.wallets:
            if root and root != w:
                k = (root, w, "FUNDED_BY")
                if k not in seen_e and len(edges) < MAX_EDGES:
                    edges.append({"data": {
                        "id":        f"{root}_FUNDED_BY_{w}",
                        "source":    root,
                        "target":    w,
                        "edge_type": "FUNDED_BY",
                        "token":     cl.token,
                        "delta_sec": None,
                    }})
                    seen_e.add(k)

        # Funding depth chain edges (exchange → funder → wallet)
        if funding_tree:
            _add_depth_edges(root, cl.wallets, funding_tree, edges, seen_n, seen_e, nodes, cl_color, max_depth=funding_depth)

        # Fix 4: O(n) neighbor walk instead of O(n²) combinations
        # Sort by timestamp, compare consecutive neighbors — finds tightest pairs cheaply.
        tw_sorted = sorted(wallet_ts_map.items(), key=lambda x: x[1])

        if len(tw_sorted) <= 30:
            # Small cluster: full pairwise via heapq (still cheap at n≤30)
            from itertools import combinations as _comb
            gen = (
                (abs(ts1 - ts2), w1, w2)
                for (w1, ts1), (w2, ts2) in _comb(tw_sorted, 2)
            )
            best_pairs = [(w1, w2, d) for d, w1, w2 in heapq.nsmallest(50, gen, key=lambda x: x[0])]
        else:
            # Large cluster: consecutive neighbor comparison only — O(n)
            best_pairs = [
                (tw_sorted[i][0], tw_sorted[i+1][0], tw_sorted[i+1][1] - tw_sorted[i][1])
                for i in range(min(len(tw_sorted) - 1, 100))
            ]

        # Fix 1: cluster-level whale detection (split buyers adding up)
        cluster_buy_total = sum(
            wallet_summaries.get(w, {}).get("buy_sol_total", 0.0)
            for w in cl.wallets
        )
        if cluster_buy_total >= 100.0:
            for node in nodes:
                if node["data"]["id"] == root:
                    node["data"].setdefault("tags", [])
                    if "whale_cluster" not in node["data"]["tags"]:
                        node["data"]["tags"].append("whale_cluster")
                    break

        for w1, w2, delta in best_pairs:
            if len(edges) >= MAX_EDGES:
                break
            et = "TIME_CORR" if delta <= TIME_WINDOW else "TOKEN_BUY"
            k  = (w1, w2, et)
            if k not in seen_e:
                edges.append({"data": {
                    "id":        f"{w1}_{et}_{w2}_{delta}",
                    "source":    w1,
                    "target":    w2,
                    "edge_type": et,
                    "token":     cl.token,
                    "delta_sec": delta,
                }})
                seen_e.add(k)

    events.sort(key=lambda x: x["ts"])
    return {"nodes": nodes, "edges": edges, "events": events}


def _add_depth_edges(
    root:         str,
    wallets:      list[str],
    funding_tree: dict[str, str],
    edges:        list[dict],
    seen_n:       set[str],
    seen_e:       set[str],
    nodes:        list[dict],
    cl_color:     str,
    max_depth:    int = 3,
) -> None:
    """
    Walk funding_tree upward from root to find exchange/hub ancestors.
    Add DEPTH_1/2/3 edges for each hop in the chain.
    """
    current = root
    for depth in range(1, max_depth + 1):
        parent = funding_tree.get(current)
        if not parent or parent == current:
            break
        if len(edges) >= MAX_EDGES:
            break

        # Add parent node if not already present
        if parent not in seen_n and len(nodes) < MAX_NODES:
            nodes.append({"data": {
                "id":            parent,
                "label":         parent[:6] + f"… d{depth}",
                "fullAddress":   parent,
                "wallet_type":   "funder",
                "bundle_score":  0,
                "cluster_id":    root,
                "cluster_color": cl_color,
                "is_jito":       False,
                "is_reuse":      False,
                "tags":          [f"depth_{depth}"],
            }})
            seen_n.add(parent)

        edge_type = f"DEPTH_{depth}"
        k = (parent, current, edge_type)
        if k not in seen_e:
            edges.append({"data": {
                "id":        f"{parent}_D{depth}_{current}",
                "source":    parent,
                "target":    current,
                "edge_type": edge_type,
                "delta_sec": None,
            }})
            seen_e.add(k)

        current = parent


# ── Metadata builders ─────────────────────────────────────────────────────

def _build_cluster_meta(clusters: list) -> list:
    return [
        {
            "cluster_id":    c.root_funder,
            "wallets":       c.wallets,
            "score":         round(c.bundle_score, 2),
            "signals":       list(c.alpha_signals.keys()),
            "window":        f"{c.buy_window_sec:.1f}s",
            "funder":        c.root_funder[:16] + "…",
            "timestamps":    c.timestamps,
        }
        for c in clusters
    ]


def _build_summary(clusters: list, token: str) -> list:
    return [
        {
            "rank":        i + 1,
            "root_funder": c.root_funder[:14] + "…",
            "wallets":     len(c.wallets),
            "window":      f"{c.buy_window_sec:.1f}s",
            "score":       round(c.bundle_score, 2),
            "signals":     list(c.alpha_signals.keys()),
        }
        for i, c in enumerate(clusters)
    ]


def _score_label(s: float) -> str:
    if s >= 0.8: return "CRITICAL"
    if s >= 0.6: return "HIGH"
    if s >= 0.4: return "MEDIUM"
    return "LOW"

def _score_color(s: float) -> str:
    if s >= 0.8: return "#ef4444"
    if s >= 0.6: return "#f97316"
    if s >= 0.4: return "#eab308"
    return "#22c55e"


# ── HTML Template ─────────────────────────────────────────────────────────

_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Bundle — {token_short}</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/cytoscape/3.28.1/cytoscape.min.js"></script>
<script src="https://unpkg.com/cytoscape-fcose@2.2.0/cytoscape-fcose.js"></script>
<script src="https://unpkg.com/cytoscape-dagre@2.5.0/cytoscape-dagre.js"></script>
<script src="https://unpkg.com/dagre@0.8.5/dist/dagre.min.js"></script>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:#0a0a0a;color:#e5e5e5;height:100vh;display:flex;flex-direction:column;overflow:hidden}}
#header{{padding:10px 16px;background:#111;border-bottom:1px solid #1e1e1e;display:flex;align-items:center;gap:10px;flex-shrink:0}}
#header h1{{font-size:14px;font-weight:600;color:#fff;white-space:nowrap}}
.badge{{padding:2px 9px;border-radius:20px;font-size:11px;font-weight:600;white-space:nowrap}}
.bs{{background:{score_color}20;color:{score_color};border:1px solid {score_color}40}}
.bc{{background:#fff1;color:#666;font-size:10px}}
#taddr{{font-family:monospace;font-size:10px;color:#444;margin-left:auto;white-space:nowrap}}
#main{{display:flex;flex:1;overflow:hidden}}
#wrap{{position:relative;flex:1;overflow:hidden}}
#cy{{width:100%;height:100%;background:#060606}}
#sidebar{{width:260px;background:#111;border-left:1px solid #1e1e1e;overflow-y:auto;display:flex;flex-direction:column;flex-shrink:0}}
.sb-section{{padding:12px 12px 0;flex-shrink:0}}
.sb-section h2{{font-size:10px;font-weight:600;color:#444;text-transform:uppercase;letter-spacing:.08em;margin-bottom:8px}}
#cluster-list{{padding:0 12px;overflow-y:auto;max-height:280px}}
.cc{{background:#161616;border:1px solid #1e1e1e;border-radius:7px;padding:10px;margin-bottom:7px;cursor:pointer;transition:border-color .1s}}
.cc:hover,.cc.active{{border-color:#3b82f6;background:#151d2a}}
.cc-row{{display:flex;justify-content:space-between;align-items:center}}
.sbar{{height:3px;background:#1e1e1e;border-radius:2px;margin:6px 0 4px}}
.sfill{{height:100%;border-radius:2px}}
.cc-meta{{font-size:10px;color:#444;margin-top:2px}}
.pill{{display:inline-block;padding:1px 5px;border-radius:8px;font-size:9px;background:#fff08;border:1px solid #222;color:#777;margin:2px 1px 0 0}}
#layout-toggle{{padding:10px 12px;border-top:1px solid #1e1e1e;flex-shrink:0}}
#edge-toggle{{padding:10px 12px;border-top:1px solid #1e1e1e;flex-shrink:0}}
.row-btns{{display:flex;gap:4px;flex-wrap:wrap;margin-top:6px}}
.tbtn{{padding:4px 9px;border-radius:5px;font-size:10px;border:1px solid #1e1e1e;background:#161616;color:#888;cursor:pointer;transition:.1s}}
.tbtn.on{{background:#3b82f615;border-color:#3b82f6;color:#60a5fa}}
#time-slider-wrap{{padding:10px 12px;border-top:1px solid #1e1e1e;flex-shrink:0}}
#time-slider{{width:100%;margin-top:6px;accent-color:#3b82f6}}
#time-label{{font-size:10px;color:#444;margin-top:4px;font-family:monospace}}
#legend{{padding:10px 12px 12px;border-top:1px solid #1e1e1e;flex-shrink:0}}
.li{{display:flex;align-items:center;gap:7px;margin-bottom:4px;font-size:10px;color:#555}}
.ld{{width:9px;height:9px;border-radius:50%;flex-shrink:0}}
#controls{{position:absolute;bottom:12px;left:12px;display:flex;gap:5px;z-index:10}}
.cb{{padding:5px 10px;background:#161616;border:1px solid #1e1e1e;border-radius:5px;color:#888;font-size:10px;cursor:pointer;transition:.1s}}
.cb:hover{{background:#1e1e1e;color:#ccc}}
#copy-toast{{position:fixed;bottom:18px;right:18px;background:#22c55e;color:#fff;padding:7px 14px;border-radius:6px;font-size:11px;font-weight:500;opacity:0;transition:opacity .2s;pointer-events:none;z-index:200}}
#tooltip{{position:fixed;background:#161616;border:1px solid #222;border-radius:7px;padding:9px 12px;font-size:11px;pointer-events:none;display:none;max-width:220px;z-index:150;box-shadow:0 8px 24px rgba(0,0,0,.8)}}
.tt-addr{{font-family:monospace;font-size:9px;color:#444;word-break:break-all;margin-bottom:4px}}
.tt-type{{display:inline-block;padding:1px 6px;border-radius:8px;font-size:10px;font-weight:600;margin-bottom:4px}}
.tt-hint{{font-size:9px;color:#333;margin-top:5px}}
.tt-tag{{display:inline-block;padding:1px 5px;border-radius:7px;font-size:9px;background:#fff06;border:1px solid #2a2a2a;color:#777;margin:2px 1px 0 0}}
</style>
</head>
<body>
<div id="header">
  <h1>Bundle Detected</h1>
  <span class="badge bs">{score_label} {top_score}</span>
  <span class="badge bc">{cluster_count} clusters · {wallet_count} wallets</span>
  <span id="taddr">{token_short}</span>
</div>

<div id="main">
  <div id="wrap">
    <div id="cy"></div>
    <div id="controls">
      <button class="cb" onclick="cy.fit(40)">Fit</button>
      <button class="cb" id="btn-relayout">Re-layout</button>
    </div>
  </div>

  <div id="sidebar">
    <div class="sb-section" style="padding-bottom:10px">
      <h2>Clusters</h2>
    </div>
    <div id="cluster-list"></div>

    <div id="layout-toggle">
      <div class="sb-section" style="padding:0"><h2>Layout</h2></div>
      <div class="row-btns" style="margin-top:8px">
        <button class="tbtn" id="ly-fcose" onclick="setLayout('fcose')">Force</button>
        <button class="tbtn on" id="ly-dagre" onclick="setLayout('dagre')">Dagre ↓</button>
        <button class="tbtn" id="ly-grid"  onclick="setLayout('grid')">Grid</button>
      </div>
    </div>

    <div id="edge-toggle">
      <div class="sb-section" style="padding:0"><h2>Edges</h2></div>
      <div class="row-btns" style="margin-top:8px">
        <button class="tbtn on" id="btn-all"     onclick="filterEdges('all')">All</button>
        <button class="tbtn"    id="btn-funding"  onclick="filterEdges('FUNDED_BY')">Funding</button>
        <button class="tbtn"    id="btn-timing"   onclick="filterEdges('TIME_CORR')">Timing</button>
        <button class="tbtn"    id="btn-buy"      onclick="filterEdges('TOKEN_BUY')">Buy</button>
        <button class="tbtn"    id="btn-depth"    onclick="filterEdges('depth')">Depth</button>
      </div>
    </div>

    <div id="time-slider-wrap">
      <div class="sb-section" style="padding:0"><h2>Timeline</h2></div>
      <input type="range" id="time-slider" min="0" max="100" value="100" style="margin-top:8px">
      <div id="time-label">All events visible</div>
    </div>

    <div id="legend">
      <div class="sb-section" style="padding:0;margin-bottom:8px"><h2>Node types</h2></div>
      <div id="legend-items"></div>
      <div style="margin-top:10px;border-top:1px solid #1e1e1e;padding-top:8px">
        <div class="li"><div class="ld" style="background:#6b7280;border:2px solid #a855f7"></div>wallet reuse</div>
        <div class="li"><div style="width:9px;height:9px;background:#6b7280;transform:rotate(45deg);flex-shrink:0"></div>Jito bundle</div>
        <div class="li"><div class="ld" style="background:#06b6d4"></div>whale (≥50 SOL)</div>
        <div class="li"><div class="ld" style="background:#f43f5e"></div>dev wallet</div>
        <div class="li"><div class="ld" style="background:#84cc16"></div>LP wallet</div>
        <div class="li"><div class="ld" style="background:#3b82f6;border:2px solid #f97316"></div>whale cluster (≥100 SOL)</div>
      </div>
    </div>
  </div>
</div>

<div id="tooltip"></div>
<div id="copy-toast">Copied!</div>

<script>
const NODE_COLORS    = {node_colors};
const EDGE_COLORS    = {edge_colors};
const CLUSTER_PALETTE = {cluster_palette};
const GRAPH          = {graph_json};
const CLUSTERS       = {cluster_meta};
const SUMMARY        = {summary_data};
const ALL_EVENTS     = (GRAPH.events || []).sort((a,b) => a.ts - b.ts);

// ── Register plugins ──────────────────────────────────────────────────
if (window.cytoscapeFcose)  cytoscape.use(cytoscapeFcose);
if (window.cytoscapeDagre)  cytoscape.use(cytoscapeDagre);

// ── Cluster color map ─────────────────────────────────────────────────
const clusterColorMap = {{}};
CLUSTERS.forEach((cl, i) => {{
  clusterColorMap[cl.cluster_id] = CLUSTER_PALETTE[i % CLUSTER_PALETTE.length];
}});

// ── Build elements ────────────────────────────────────────────────────
const elements = [
  ...GRAPH.nodes.map(n => ({{
    data: {{
      ...n.data,
      color: NODE_COLORS[n.data.wallet_type] || '#6b7280',
      clusterRing: clusterColorMap[n.data.cluster_id] || '#333',
    }}
  }})),
  ...GRAPH.edges.map(e => ({{
    data: {{
      ...e.data,
      color: EDGE_COLORS[e.data.edge_type] || '#333',
    }}
  }}))
];

// ── Cytoscape init (dagre default for funding tree clarity) ───────────
const cy = cytoscape({{
  container: document.getElementById('cy'),
  elements,
  style: [
    {{
      selector: 'node',
      style: {{
        'background-color': 'data(color)',
        'label': ele => ele.data('wallet_type') === 'funder' || ele.data('tags') && ele.data('tags').includes('depth_1') ? ele.data('label') : '',
        'color': '#ddd',
        'font-size': '8px',
        'text-valign': 'bottom',
        'text-margin-y': '3px',
        'width':  ele => {{
          const base = ele.data('wallet_type') === 'funder' ? 26 : 16;
          return base + (ele.data('bundle_score') || 0) * 16;
        }},
        'height': ele => {{
          const base = ele.data('wallet_type') === 'funder' ? 26 : 16;
          return base + (ele.data('bundle_score') || 0) * 16;
        }},
        // Jito = diamond shape
        'shape': ele => ele.data('is_jito') ? 'diamond' : 'ellipse',
        // Border: reuse = purple, cluster color ring for all others
        'border-width': ele => ele.data('is_reuse') ? 3 : 2,
        'border-color': ele => ele.data('is_reuse') ? '#a855f7' : ele.data('clusterRing'),
        'opacity': 1,
      }}
    }},
    {{
      selector: 'edge',
      style: {{
        'line-color': 'data(color)',
        'target-arrow-color': 'data(color)',
        'target-arrow-shape': ele => ['FUNDED_BY','DEPTH_1','DEPTH_2','DEPTH_3'].includes(ele.data('edge_type')) ? 'triangle' : 'none',
        'arrow-scale': ele => ele.data('edge_type') === 'FUNDED_BY' ? 1.5 : 1,
        'curve-style': 'bezier',
        'width': ele => {{
          if (['FUNDED_BY','DEPTH_1','DEPTH_2','DEPTH_3'].includes(ele.data('edge_type'))) return 2;
          if (ele.data('edge_type') === 'TIME_CORR') {{
            const d = ele.data('delta_sec');
            if (d == null) return 1;
            return Math.max(0.5, 5 - d * 0.4);
          }}
          return 0.8;
        }},
        'opacity': ele => {{
          if (ele.data('edge_type') === 'FUNDED_BY') return 0.9;
          if (ele.data('edge_type').startsWith('DEPTH_')) return 0.5;
          return 0.3;
        }},
        'line-style': ele => {{
          const t = ele.data('edge_type');
          if (t === 'TIME_CORR')  return 'dashed';
          if (t === 'TOKEN_BUY') return 'dotted';
          return 'solid';
        }},
      }}
    }},
    {{
      selector: '.highlight',
      style: {{ 'border-width': 3, 'border-color': '#fff', 'opacity': 1, 'z-index': 10 }}
    }},
    {{
      selector: '.dimmed',
      style: {{ 'opacity': 0.08 }}
    }},
    {{
      selector: '.time-hidden',
      style: {{ 'display': 'none' }}
    }},
  ],
  layout: {{
    name: 'dagre',
    rankDir: 'TB',
    nodeSep: 60,
    rankSep: 100,
    padding: 40,
    animate: true,
    animationDuration: 700,
  }}
}});

// ── Layout switcher ───────────────────────────────────────────────────
let currentLayout = 'dagre';
const layoutBtns = {{
  'fcose': document.getElementById('ly-fcose'),
  'dagre': document.getElementById('ly-dagre'),
  'grid':  document.getElementById('ly-grid'),
}};

function setLayout(name) {{
  Object.values(layoutBtns).forEach(b => b.classList.remove('on'));
  layoutBtns[name] && layoutBtns[name].classList.add('on');
  currentLayout = name;
  const opts = name === 'dagre'
    ? {{ name:'dagre', rankDir:'TB', nodeSep:60, rankSep:100, padding:40, animate:true, animationDuration:600 }}
    : name === 'fcose'
    ? {{ name:'fcose', nodeRepulsion:600000, idealEdgeLength:120, nodeSeparation:300, padding:40, animate:true, animationDuration:600, randomize:false }}
    : {{ name:'grid', padding:40, animate:true, animationDuration:400 }};
  cy.layout(opts).run();
}}
window.setLayout = setLayout;

document.getElementById('btn-relayout').onclick = () => {{
  const opts = currentLayout === 'dagre'
    ? {{ name:'dagre', rankDir:'TB', nodeSep:60, rankSep:100, padding:40, animate:true, animationDuration:600 }}
    : currentLayout === 'fcose'
    ? {{ name:'fcose', nodeRepulsion:600000, idealEdgeLength:120, nodeSeparation:300, padding:40, animate:true, animationDuration:600, randomize:true }}
    : {{ name:'grid', padding:40, animate:true, animationDuration:400 }};
  cy.layout(opts).run();
}};

// ── Edge filter ───────────────────────────────────────────────────────
const edgeBtns = {{
  'all':      document.getElementById('btn-all'),
  'FUNDED_BY':document.getElementById('btn-funding'),
  'TIME_CORR':document.getElementById('btn-timing'),
  'TOKEN_BUY':document.getElementById('btn-buy'),
  'depth':    document.getElementById('btn-depth'),
}};

function filterEdges(type) {{
  Object.values(edgeBtns).forEach(b => b.classList.remove('on'));
  edgeBtns[type] && edgeBtns[type].classList.add('on');
  cy.edges().forEach(e => {{
    const et = e.data('edge_type') || '';
    let show = false;
    if (type === 'all')    show = true;
    else if (type === 'depth') show = et.startsWith('DEPTH_');
    else show = et === type;
    show ? e.show() : e.hide();
  }});
}}
window.filterEdges = filterEdges;

// ── Time slider ───────────────────────────────────────────────────────
const slider    = document.getElementById('time-slider');
const timeLbl   = document.getElementById('time-label');
const minTs     = ALL_EVENTS.length ? ALL_EVENTS[0].ts  : 0;
const maxTs     = ALL_EVENTS.length ? ALL_EVENTS[ALL_EVENTS.length-1].ts : 0;
const tsRange   = maxTs - minTs || 1;

slider.oninput = () => {{
  const pct       = parseInt(slider.value) / 100;
  const threshold = minTs + pct * tsRange;

  if (pct >= 1) {{
    cy.nodes().removeClass('time-hidden');
    timeLbl.textContent = 'All events visible';
    return;
  }}

  // Wallets visible = those with any event (buy/fund) at or before threshold
  const visibleWallets = new Set(
    ALL_EVENTS
      .filter(ev => ev.ts <= threshold && (ev.type === 'buy' || ev.type === 'fund'))
      .map(ev => ev.wallet)
  );
  cy.nodes().forEach(n => {{
    if (n.data('wallet_type') === 'funder') return;
    visibleWallets.has(n.id()) ? n.removeClass('time-hidden') : n.addClass('time-hidden');
  }});

  // Count events by type at this timestamp
  const counts = ALL_EVENTS.reduce((acc, ev) => {{
    if (ev.ts <= threshold) acc[ev.type] = (acc[ev.type]||0) + 1;
    return acc;
  }}, {{}});
  const delta   = Math.round(threshold - minTs);
  const parts   = [];
  if (counts.fund) parts.push(`${{counts.fund}} funded`);
  if (counts.buy)  parts.push(`${{counts.buy}} bought`);
  if (counts.sell) parts.push(`${{counts.sell}} sold`);
  timeLbl.textContent = `t = +${{delta}}s  ·  ${{parts.join('  ') || 'no events'}}`;
}};

// ── Cluster highlight ─────────────────────────────────────────────────
let activeCluster = null;

function highlightCluster(cl, cardEl) {{
  cy.elements().removeClass('highlight dimmed');
  if (activeCluster === cl.cluster_id) {{
    activeCluster = null;
    document.querySelectorAll('.cc').forEach(c => c.classList.remove('active'));
    return;
  }}
  activeCluster = cl.cluster_id;
  document.querySelectorAll('.cc').forEach(c => c.classList.remove('active'));
  cardEl.classList.add('active');
  const wset = new Set([...cl.wallets, cl.cluster_id]);
  cy.nodes().forEach(n => wset.has(n.id()) ? n.addClass('highlight') : n.addClass('dimmed'));
  cy.edges().forEach(e => {{
    (wset.has(e.data('source')) && wset.has(e.data('target')))
      ? e.addClass('highlight') : e.addClass('dimmed');
  }});
  cy.fit(cy.nodes('.highlight'), 80);
}}

// Cluster cards
const list = document.getElementById('cluster-list');
CLUSTERS.forEach((cl, i) => {{
  const card = document.createElement('div');
  card.className = 'cc';
  const pct = Math.round(cl.score * 100);
  const col = cl.score>=0.7?'#ef4444':cl.score>=0.5?'#f97316':'#eab308';
  const ring = CLUSTER_PALETTE[i % CLUSTER_PALETTE.length];
  const sigs = cl.signals.map(s=>`<span class="pill">${{s.replace(/_/g,' ')}}</span>`).join('');
  card.innerHTML = `
    <div class="cc-row">
      <span style="font-size:11px;font-weight:500;display:flex;align-items:center;gap:5px">
        <span style="width:8px;height:8px;border-radius:50%;background:${{ring}};flex-shrink:0"></span>
        Cluster ${{i+1}}
      </span>
      <span style="font-size:12px;font-weight:600;color:${{col}}">${{cl.score}}</span>
    </div>
    <div class="sbar"><div class="sfill" style="width:${{pct}}%;background:linear-gradient(90deg,${{col}}88,${{col}})"></div></div>
    <div class="cc-meta">${{cl.wallets.length}} wallets · ${{cl.window}} · ${{cl.funder}}</div>
    <div style="margin-top:4px">${{sigs}}</div>
  `;
  card.onclick = () => highlightCluster(cl, card);
  list.appendChild(card);
}});

// ── Tooltip ───────────────────────────────────────────────────────────
const tip = document.getElementById('tooltip');
cy.on('mouseover', 'node', evt => {{
  const d   = evt.target.data();
  const ox  = evt.originalEvent ? evt.originalEvent.clientX : 0;
  const oy  = evt.originalEvent ? evt.originalEvent.clientY : 0;
  const col = NODE_COLORS[d.wallet_type] || '#6b7280';
  const tags = (d.tags||[]).map(t=>`<span class="tt-tag">${{t}}</span>`).join('');
  tip.innerHTML = `
    <div class="tt-type" style="background:${{col}}20;color:${{col}};border:1px solid ${{col}}40">${{d.wallet_type||'?'}}</div>
    <div class="tt-addr">${{d.fullAddress||d.id}}</div>
    ${{d.bundle_score?`<div style="color:#555;font-size:10px">score <b style="color:#bbb">${{d.bundle_score}}</b></div>`:''}}
    ${{d.buy_sol?`<div style="color:#555;font-size:10px">bought <b style="color:#bbb">${{d.buy_sol.toFixed(1)}} SOL</b></div>`:''}}
    ${{tags?`<div style="margin-top:4px">${{tags}}</div>`:''}}
    <div class="tt-hint">click to copy</div>
  `;
  tip.style.left    = (ox + 16) + 'px';
  tip.style.top     = (oy - 12) + 'px';
  tip.style.display = 'block';
}});
cy.on('mouseout', 'node', () => tip.style.display = 'none');

// ── Copy address ──────────────────────────────────────────────────────
const toast = document.getElementById('copy-toast');
cy.on('tap', 'node', evt => {{
  const addr = evt.target.data('fullAddress');
  if (!addr) return;
  try {{
    navigator.clipboard.writeText(addr).then(() => {{
      toast.style.opacity='1';
      setTimeout(()=>toast.style.opacity='0', 1600);
    }});
  }} catch(e) {{
    const ta=document.createElement('textarea');
    ta.value=addr; document.body.appendChild(ta); ta.select();
    document.execCommand('copy'); document.body.removeChild(ta);
    toast.style.opacity='1';
    setTimeout(()=>toast.style.opacity='0',1600);
  }}
  tip.style.display='none';
}});

// ── Legend ────────────────────────────────────────────────────────────
const legEl = document.getElementById('legend-items');
Object.entries(NODE_COLORS).filter(([t])=>!['whale','dev_wallet','lp_wallet'].includes(t)).forEach(([type,color])=>{{
  const item=document.createElement('div'); item.className='li';
  item.innerHTML=`<div class="ld" style="background:${{color}}"></div>${{type}}`;
  legEl.appendChild(item);
}});

cy.ready(()=>cy.fit(40));
</script>
</body>
</html>"""
