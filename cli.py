#!/usr/bin/env python3
"""
cli.py  —  wallet-analyzer v3
Solana hidden wallet network detector.

Commands:
  scan        <wallet>  [--token <mint>] [--depth 4] [--json] [--graph] [--graph-limit N]
  alpha       <wallet>  [--depth 4] [--min-tokens 2]
  launch      <token>   [--min-wallets 3] [--timeline]
  reputation  <wallet>
"""

import sys
import os
import json
import argparse
import logging
from typing import Optional
from collections import defaultdict, Counter
from concurrent.futures import ThreadPoolExecutor, as_completed


from helius_client    import HeliusClient
from tx_parser        import TxParser, WalletEdge
from graph_builder    import GraphBuilder, WalletCluster
from cluster_detector import BundleDetector, BundleEvent
from scoring_engine   import ScoringEngine, RiskReport
from ai_reporter      import AIReporter
from reputation_store import ReputationStore
from price_context    import PriceContext
from token_timeline   import TokenTimeline
from bundle_engine    import BundleEngine
from graph_export     import generate_html

# ── ANSI helpers ─────────────────────────────────────────────────────────
def _c(code: str, text: str) -> str:
    return f"\033[{code}m{text}\033[0m" if sys.stdout.isatty() else text

RED    = lambda t: _c("91", t)
YELLOW = lambda t: _c("93", t)
GREEN  = lambda t: _c("92", t)
CYAN   = lambda t: _c("96", t)
BOLD   = lambda t: _c("1",  t)
DIM    = lambda t: _c("2",  t)

RISK_COLOR   = {"CRITICAL": RED, "HIGH": RED, "MEDIUM": YELLOW, "LOW": GREEN}
AI_THRESHOLD = 50


def setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        format="%(levelname)s %(name)s: %(message)s",
        level=logging.DEBUG if verbose else logging.WARNING,
    )


def check_env() -> None:
    if not os.environ.get("HELIUS_API_KEY"):
        print(RED("  ✗ HELIUS_API_KEY not set. Run: export HELIUS_API_KEY=your_key"))
        sys.exit(1)


def print_banner() -> None:
    print(CYAN(BOLD("""
  ██╗    ██╗ █████╗ ██╗     ██╗     ███████╗████████╗
  ██║    ██║██╔══██╗██║     ██║     ██╔════╝╚══██╔══╝
  ██║ █╗ ██║███████║██║     ██║     █████╗     ██║
  ██║███╗██║██╔══██║██║     ██║     ██╔══╝     ██║
  ╚███╔███╔╝██║  ██║███████╗███████╗███████╗   ██║
   ╚══╝╚══╝ ╚═╝  ╚═╝╚══════╝╚══════╝╚══════╝   ╚═╝
  ANALYZER v3  —  Solana hidden wallet network detector
""")))


# ── Shared pipeline ───────────────────────────────────────────────────────

def _stream_edges(wallet: str, client: HeliusClient, parser: TxParser) -> list[WalletEdge]:
    edges: list[WalletEdge] = []
    for tx in client.iter_wallet_transactions(wallet):
        edges.extend(parser.parse_many([tx]))
    return edges


def _parallel_edges(
    wallets: list[str],
    client: HeliusClient,
    parser: TxParser,
    workers: int = 6,
) -> list[WalletEdge]:
    all_edges: list[WalletEdge] = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(_stream_edges, w, client, parser): w for w in wallets}
        for fut in as_completed(futures):
            try:
                all_edges.extend(fut.result())
            except Exception as e:
                logging.warning(f"Edge fetch failed: {e}")
    return all_edges


def _export_graph(clusters: list[WalletCluster], path: str, limit: int = 200) -> None:
    """Export Cytoscape-compatible JSON, capped at `limit` nodes."""
    nodes: list[dict] = []
    edges: list[dict] = []
    seen: set[str] = set()
    node_count = 0

    for cluster in clusters:
        for w in cluster.wallets:
            if node_count >= limit:
                break
            if w not in seen:
                nodes.append({"data": {
                    "id":      w,
                    "label":   w[:8] + "…",
                    "cluster": cluster.cluster_id,
                    "overlap": round(cluster.funding_overlap, 3),
                }})
                seen.add(w)
                node_count += 1
        for edge in cluster.edges:
            if edge["from_wallet"] in seen and edge["to_wallet"] in seen:
                edges.append({"data": {
                    "source": edge["from_wallet"],
                    "target": edge["to_wallet"],
                    "token":  edge["token_symbol"],
                    "amount": edge["amount"],
                    "ts":     edge["timestamp"],
                }})

    with open(path, "w") as f:
        json.dump({"nodes": nodes, "edges": edges}, f, indent=2)

    clipped = " (clipped)" if node_count >= limit else ""
    print(f"  {GREEN('✓')} Graph exported → {BOLD(path)}  {DIM(f'{len(nodes)} nodes{clipped}')}")


# ── scan ──────────────────────────────────────────────────────────────────

def cmd_scan(args) -> None:
    wallet      = args.wallet
    token       = getattr(args, "token",       None)
    depth       = getattr(args, "depth",       4)
    as_json     = getattr(args, "json",        False)
    do_graph    = getattr(args, "graph",       False)
    graph_limit = getattr(args, "graph_limit", 200)
    supply      = getattr(args, "supply_pct",  0.0)

    if not as_json:
        print_banner()
        print(f"  {DIM('Scanning:')} {BOLD(wallet[:8])}…{wallet[-4:]}")
        if token:
            print(f"  {DIM('Token:')} {token[:8]}…")
        print()

    client = HeliusClient()
    parser = TxParser()
    pc     = PriceContext()

    if not as_json:
        print(f"  {CYAN('►')} Streaming transactions…")

    # Load neighbor hints from cache to warm up graph pre-BFS
    graph = GraphBuilder()
    cached_nbrs = client.get_wallet_neighbors(wallet)
    if cached_nbrs and not as_json:
        print(f"  {DIM(f'Neighbor cache: {len(cached_nbrs)} known wallets pre-loaded')}")
        graph.ingest_neighbor_hints(wallet, cached_nbrs)

    edges = _stream_edges(wallet, client, parser)
    if not edges:
        print(RED("  ✗ No edges found."))
        sys.exit(1)

    if not as_json:
        print(f"  {GREEN('✓')} {len(edges)} edges")
        print(f"  {CYAN('►')} Building graph (depth={depth})…")

    graph    = GraphBuilder()
    graph.ingest(edges)
    clusters = graph.find_clusters(wallet, depth=depth, token_filter=token)

    # Persist discovered neighbors for future scans
    all_neighbors = list(graph.bfs(wallet, depth=depth) - {wallet})
    client.cache_wallet_neighbors(wallet, all_neighbors)

    if not clusters:
        print(YELLOW("  No clusters found."))
        sys.exit(0)

    top = clusters[0]
    if not as_json:
        print(f"  {GREEN('✓')} {len(clusters)} cluster(s) — top: "
              f"{len(top.wallets)} wallets, overlap={top.funding_overlap:.0%}")

    detector = BundleDetector()
    bundle_event = None
    if token:
        events       = detector.detect(edges, token)
        bundle_event = events[0] if events else None

    scorer = ScoringEngine()
    report = scorer.score(
        wallet       = wallet,
        cluster      = top,
        bundle_event = bundle_event,
        supply_pct   = supply,
        token        = token,
    )

    # Price context
    price_summary = None
    if token:
        price_summary = pc.format_price_summary(token)

    # Cluster reputation
    store  = ReputationStore()
    cl_rep = store.get_cluster_reputation(top.cluster_id)

    # AI — skip if low risk
    ai_classify  = None
    ai_narrative = None
    if report.risk_score >= AI_THRESHOLD:
        try:
            reporter     = AIReporter()
            ai_classify  = reporter.classify(report)
            ai_narrative = reporter.generate_report(report)
        except ValueError:
            if not as_json:
                print(f"  {DIM('(ANTHROPIC_API_KEY not set — skipping AI)')}")
    elif not as_json:
        print(f"  {DIM(f'risk {report.risk_score} < {AI_THRESHOLD} — AI skipped')}")

    if do_graph:
        _export_graph(clusters, f"cluster_graph_{wallet[:8]}.json", limit=graph_limit)

    if as_json:
        out = {
            "report":             report.to_dict(),
            "cluster":            top.summary(),
            "price":              price_summary,
            "cluster_reputation": cl_rep.__dict__ if cl_rep else None,
            "ai":                 {"classification": ai_classify, "narrative": ai_narrative},
        }
        print(json.dumps(out, indent=2))
        return

    _print_report(report, top, bundle_event, price_summary, cl_rep, ai_classify, ai_narrative)


# ── alpha ─────────────────────────────────────────────────────────────────

def cmd_alpha(args) -> None:
    wallet     = args.wallet
    depth      = getattr(args, "depth",      4)
    min_tokens = getattr(args, "min_tokens", 2)   # ← fix: filter threshold

    print_banner()
    print(f"  {CYAN('►')} Alpha discovery from {BOLD(wallet[:8])}…  "
          f"{DIM(f'(min {min_tokens} tokens)')}\n")

    client = HeliusClient()
    parser = TxParser()
    edges  = _stream_edges(wallet, client, parser)

    if not edges:
        print(RED("  ✗ No edges found."))
        sys.exit(1)

    graph   = GraphBuilder()
    graph.ingest(edges)
    wallets = graph.bfs(wallet, depth=depth)

    print(f"  {GREEN('✓')} {len(wallets)} wallets in network\n")

    token_buys: dict[str, list[tuple[int, str, float]]] = defaultdict(list)
    for e in edges:
        if e.from_wallet in wallets and e.tx_type == "SWAP":
            token_buys[e.token].append((e.timestamp, e.from_wallet, e.amount))

    early_count: Counter = Counter()
    token_hits:  dict[str, list[str]] = {}

    for token_mint, buys in token_buys.items():
        if len(buys) < 5:
            continue
        buys.sort(key=lambda x: x[0])
        cutoff = max(1, len(buys) // 10)
        early  = list({w for _, w, _ in buys[:cutoff]})
        if early:
            token_hits[token_mint] = early
            for w in early:
                early_count[w] += 1

    # ── Fix: filter wallets appearing early on < min_tokens ───────────────
    qualified = {w: c for w, c in early_count.items() if c >= min_tokens}

    if not qualified:
        print(YELLOW(f"  No alpha wallets with early buys on ≥{min_tokens} tokens."))
        return

    print(f"  {BOLD('Alpha Wallets')}  {DIM(f'— early buyer on ≥{min_tokens} tokens')}\n")
    print(f"  {'Wallet':<50} {'Early on':>10}")
    print(f"  {'─'*62}")

    for w, count in sorted(qualified.items(), key=lambda x: -x[1])[:15]:
        star = CYAN("★ ") if count >= 3 else "  "
        print(f"  {star}{w}  {YELLOW(str(count) + ' tokens')}")

    print(f"\n  {DIM('★ = early on 3+ tokens — strongest signal')}")
    print(f"  {DIM('Use `wallet-analyzer reputation <wallet>` to deep-dive any address.')}\n")


# ── launch ────────────────────────────────────────────────────────────────

def cmd_launch(args) -> None:
    token       = args.token
    min_wallets = getattr(args, "min_wallets", 3)
    do_timeline = getattr(args, "timeline",   False)

    print_banner()
    print(f"  {CYAN('►')} Token launch analysis: {BOLD(token[:8])}…\n")

    client = HeliusClient()
    parser = TxParser()
    pc     = PriceContext()

    # ── Use public get_token_transactions (not private _get) ─────────────
    try:
        raw_txs = client.get_token_transactions(token)
    except Exception as e:
        print(RED(f"  ✗ Fetch failed: {e}"))
        sys.exit(1)

    edges = parser.parse_many(raw_txs)
    if not edges:
        print(YELLOW("  No edges found."))
        sys.exit(0)

    buy_edges   = [e for e in edges if e.token == token]
    buy_wallets = list({e.from_wallet for e in buy_edges})

    print(f"  {GREEN('✓')} {len(buy_edges)} buys · {len(buy_wallets)} unique wallets")

    # Price context
    price_line = pc.format_price_summary(token)
    if price_line:
        print(f"  {DIM('Price:')} {price_line}")
    print()

    # ── BundleEngine (full pipeline) ──────────────────────────────────────

    engine   = BundleEngine(client)
    clusters = engine.detect(token, raw_txs, min_wallets=min_wallets)

    if clusters:
        print(f"  {RED(BOLD(f'{len(clusters)} bundle cluster(s) detected'))}\n")
        for cl in clusters:
            score_c = RED if cl.bundle_score >= 0.6 else YELLOW
            print(f"  {score_c(f'Score {cl.bundle_score:.2f}')}  "
                  f"wallets={len(cl.wallets)}  "
                  f"window={cl.buy_window_sec:.1f}s  "
                  f"funder={cl.root_funder[:12]}…")
            for ev in cl.evidence:
                print(f"    {YELLOW('⚠')}  {ev}")
            print()

        # Graph export
        if getattr(args, "graph", False):
            graph_path = f"bundle_graph_{token[:8]}.json"
            import json as _json
            with open(graph_path, "w") as f:
                _json.dump(engine.export_graph_json(clusters), f, indent=2)
            print(f"  {GREEN('✓')} Graph → {BOLD(graph_path)}")
    else:
        print(GREEN("  ✓ No bundle clusters detected.\n"))

    # Legacy cluster detection (insider overlap)
    graph    = GraphBuilder()
    graph.ingest(edges)
    wallet_clusters = graph.cluster(set(buy_wallets))
    flagged  = [c for c in wallet_clusters if c.funding_overlap >= 0.5 and len(c.wallets) >= 3]

    if flagged:
        print(f"  {YELLOW(BOLD(f'{len(flagged)} insider cluster(s) (funding overlap ≥50%)'))}\n")
        for cl in flagged[:5]:
            print(f"  {cl.cluster_id}  wallets={len(cl.wallets)}  "
                  f"overlap={cl.funding_overlap:.0%}")
            if cl.common_funders:
                print(f"  {DIM('  funder: ' + cl.common_funders[0][:20] + '…')}")
    else:
        print(GREEN("  ✓ No insider clusters.\n"))

    # Timeline
    if do_timeline:
        tl     = TokenTimeline()
        events_tl = tl.build(edges, token)
        rows   = tl.format_table(events_tl)
        print(f"  {BOLD('Launch Timeline')}")
        print(f"  {'─'*52}")
        for row in rows:
            print(row)
        print()


# ── reputation ────────────────────────────────────────────────────────────

def cmd_reputation(args) -> None:
    wallet = args.wallet

    print_banner()
    print(f"  {CYAN('►')} Reputation: {BOLD(wallet[:8])}…{wallet[-4:]}\n")

    store  = ReputationStore()
    client = HeliusClient()

    # Fetch live wallet summary
    print(f"  {CYAN('►')} Fetching wallet activity summary…")
    summary = client.get_wallet_summary(wallet)

    if summary:
        from datetime import datetime
        first = datetime.utcfromtimestamp(summary["first_seen"]).strftime("%Y-%m-%d") if summary.get("first_seen") else "?"
        last  = datetime.utcfromtimestamp(summary["last_seen"]).strftime("%Y-%m-%d")  if summary.get("last_seen")  else "?"
        progs = ", ".join(summary.get("top_programs", [])) or "unknown"

        buy_c  = GREEN if summary.get("buy_count",  0) > summary.get("sell_count", 0) else YELLOW
        sell_c = RED   if summary.get("sell_count", 0) > summary.get("buy_count",  0) else DIM

        WTYPE_COLOR = {
            "sniper":          RED,
            "mev_bot":         RED,
            "bundle":          RED,
            "nft_sniper":      YELLOW,
            "organic_trader":  GREEN,
            "unknown":         DIM,
        }
        wtype = summary.get("wallet_type", "unknown")
        wtype_c = WTYPE_COLOR.get(wtype, DIM)(wtype.upper())

        print(f"\n  {BOLD('Activity Summary')}")
        print(f"  {'─'*52}")
        print(f"  {BOLD('Wallet type')}       {wtype_c}")
        print(f"  {BOLD('TX count')}          {summary.get('tx_count', 0)}")
        print(f"  {BOLD('Swaps')}             {summary.get('swaps', 0)}")
        print(f"  {BOLD('Tokens traded')}     {summary.get('tokens_traded', 0)}")
        print(f"  {BOLD('Buys')}              {buy_c(str(summary.get('buy_count', 0)))}  "
              f"avg {summary.get('avg_buy_size', 0):.4f} SOL  "
              f"total {summary.get('buy_sol_total', 0):.2f} SOL")
        print(f"  {BOLD('Sells')}             {sell_c(str(summary.get('sell_count', 0)))}  "
              f"avg {summary.get('avg_sell_size', 0):.4f} SOL  "
              f"total {summary.get('sell_sol_total', 0):.2f} SOL")
        print(f"  {BOLD('First seen')}        {first}")
        print(f"  {BOLD('Last seen')}         {last}")
        print(f"  {BOLD('Top DEXes')}         {DIM(progs)}")

    # Historical reputation from local DB
    rep = store.get_wallet_reputation(wallet)

    if not rep:
        print(f"\n  {DIM('No historical reputation data yet.')}")
        print(f"  {DIM('Runs `scan` or `launch` to populate over time.')}\n")
        return

    alpha_c = GREEN if rep.alpha_score >= 0.6 else (YELLOW if rep.alpha_score >= 0.3 else RED)
    rug_c   = RED   if rep.rug_exposure_pct >= 0.5 else (YELLOW if rep.rug_exposure_pct >= 0.2 else GREEN)

    print(f"\n  {BOLD('Historical Reputation')}")
    print(f"  {'─'*52}")
    print(f"  {BOLD('Tokens bought')}     {rep.tokens_bought}")
    print(f"  {BOLD('Avg entry rank')}    {rep.avg_entry_pct:.0%}  {DIM('(0% = first, 100% = last)')}")
    print(f"  {BOLD('Rug exposure')}      {rug_c(f'{rep.rug_exposure_pct:.0%}')}")
    print(f"  {BOLD('Alpha score')}       {alpha_c(f'{rep.alpha_score:.2f}')}{DIM('/1.0')}")

    label = (GREEN("ALPHA WALLET") if rep.alpha_score >= 0.6
             else YELLOW("NEUTRAL")     if rep.alpha_score >= 0.3
             else RED("RUG MAGNET"))
    print(f"\n  {BOLD('Verdict')}           {label}\n")


# ── print scan report ─────────────────────────────────────────────────────

def _print_report(
    report:       RiskReport,
    cluster:      WalletCluster,
    bundle_event: Optional[BundleEvent],
    price_summary: Optional[str],
    cl_rep,
    ai_classify,
    ai_narrative,
) -> None:
    color_fn  = RISK_COLOR.get(report.risk_label, YELLOW)
    score_str = color_fn(BOLD(f"{report.risk_score}/100 [{report.risk_label}]"))

    print(f"  {'─'*54}")
    print(f"  {BOLD('RISK SCORE')}        {score_str}")
    print(f"  {BOLD('Cluster size')}      {report.cluster_size} wallets")
    print(f"  {BOLD('Funding overlap')}   {report.funding_overlap:.0%}")

    if bundle_event:
        tier_c = RED if bundle_event.tier == "super_bundle" else YELLOW
        print(f"  {BOLD('Bundle tier')}       {tier_c(bundle_event.tier)}")
        print(f"  {BOLD('Buy window')}        {bundle_event.buy_window_sec:.1f}s")
        print(f"  {BOLD('Behavior sim')}      {bundle_event.behavior_sim:.2f}")

    if report.supply_pct > 0:
        print(f"  {BOLD('Supply controlled')} {report.supply_pct:.0%}")

    if price_summary:
        print(f"  {BOLD('Price')}             {DIM(price_summary)}")

    if cl_rep:
        rug_c = RED if cl_rep.rug_rate >= 0.5 else YELLOW
        print(f"  {BOLD('Cluster history')}   "
              f"{cl_rep.tokens_seen} tokens · {rug_c(f'{cl_rep.rugs} rugs')} · "
              f"{GREEN(str(cl_rep.successes) + ' success')}")

    if report.signals:
        print()
        print(f"  {BOLD('Signals:')}")
        for sig in report.signals:
            print(f"    {YELLOW('⚠')}  {sig}")

    if ai_classify:
        cls  = ai_classify.get("classification", "")
        conf = ai_classify.get("confidence", 0)
        pct  = f"{conf:.0%}" if isinstance(conf, float) else str(conf)
        print(f"\n  {BOLD('AI Classification')}  {CYAN(cls)}  {DIM(f'({pct})')}")

    if ai_narrative:
        print(f"\n  {BOLD('AI Analysis')}")
        print(f"  {'─'*54}")
        for line in ai_narrative.split("\n"):
            print(f"  {line}")

    print(f"\n  {DIM('Top cluster wallets:')}")
    for w in cluster.wallets[:8]:
        marker = BOLD("→ ") if w == report.wallet else "  "
        print(f"  {marker}{w[:8]}…{w[-4:]}")
    if len(cluster.wallets) > 8:
        print(f"  {DIM(f'  … +{len(cluster.wallets)-8} more')}")
    print()


# ── main ──────────────────────────────────────────────────────────────────

def cmd_bundle(args) -> None:
    """
    Viral-ready bundle scan: clean output, all signals, optional graph HTML.

      wallet-analyzer bundle <token>
      wallet-analyzer bundle <token> --graph
    """
    token       = args.token
    window      = getattr(args, "window",      30)
    min_wallets = getattr(args, "min_wallets", 3)
    min_score   = getattr(args, "min_score",   0.3)
    do_graph    = getattr(args, "graph",       False)
    as_json     = getattr(args, "json",        False)

    if not as_json:
        print_banner()
        print(f"  {CYAN('►')} Bundle scan: {BOLD(token[:8])}…{token[-4:]}\n")

    client = HeliusClient()
    parser = TxParser()
    pc     = PriceContext()

    try:
        raw_txs = client.get_token_transactions(token)
    except Exception as e:
        print(RED(f"  ✗ Fetch failed: {e}"))
        sys.exit(1)

    if not raw_txs:
        print(YELLOW("  No transactions found for this token."))
        sys.exit(0)

    edges = parser.parse_many(raw_txs)

    if not as_json:
        price_line = pc.format_price_summary(token)
        if price_line:
            print(f"  {DIM('Price:')} {price_line}")
        print(f"  {DIM('Transactions:')} {len(raw_txs)}  {DIM('Edges:')} {len(edges)}\n")


    engine   = BundleEngine(client)
    clusters = engine.detect(
        token, raw_txs,
        window_sec  = window,
        min_wallets = min_wallets,
        min_score   = min_score,
    )

    if as_json:
        print(json.dumps([c.to_dict() for c in clusters], indent=2))
        return

    if not clusters:
        print(GREEN(f"  ✓ No bundle clusters detected (score < {min_score}).\n"))
        return

    top_score = clusters[0].bundle_score
    top_color = RED if top_score >= 0.7 else YELLOW

    # ── Viral-style header ─────────────────────────────────────────────
    print(f"  {top_color(BOLD('Bundle Detected'))}\n")
    print(f"  {'─'*54}")

    for i, cl in enumerate(clusters):
        score_c = RED if cl.bundle_score >= 0.7 else YELLOW
        print(f"\n  {BOLD(f'Cluster {i+1}')}  {score_c(BOLD(f'Score {cl.bundle_score:.2f}'))}")
        print(f"  {'─'*30}")
        print(f"  {BOLD('Wallets')}        {cl.wallet_count if hasattr(cl,'wallet_count') else len(cl.wallets)}")
        print(f"  {BOLD('Buy window')}     {cl.buy_window_sec:.1f}s")
        print(f"  {BOLD('Root funder')}    {cl.root_funder[:20]}…")
        if cl.slots:
            slot_d = max(cl.slots) - min(cl.slots)
            print(f"  {BOLD('Slot delta')}     {slot_d}")

        if cl.jito_boost > 0:
            print(f"  {BOLD('Jito boost')}     +{cl.jito_boost:.2f}")
        if cl.slot_boost > 0:
            print(f"  {BOLD('Slot boost')}     +{cl.slot_boost:.2f}")
        if cl.fanout_boost > 0:
            print(f"  {BOLD('Fanout boost')}   +{cl.fanout_boost:.2f}")

        print(f"\n  {BOLD('Signals:')}")
        for ev in cl.evidence[1:]:  # skip "N wallets in cluster"
            print(f"    {YELLOW('⚠')}  {ev}")

        print(f"\n  {DIM('Wallets:')}")
        for w in cl.wallets[:8]:
            wtype = cl.wallet_types.get(w, "")
            wtype_str = f"  {DIM('[' + wtype + ']')}" if wtype else ""
            print(f"    {DIM(w[:8])}…{w[-4:]}{wtype_str}")
        if len(cl.wallets) > 8:
            print(f"    {DIM(f'… +{len(cl.wallets)-8} more')}")

    print()

    # ── Graph export ───────────────────────────────────────────────────
    if do_graph:

        html_path = f"bundle_graph_{token[:8]}.html"
        try:
            # Pass summaries + funding tree for enhanced node typing
            funding_tree = client.build_funding_map(raw_txs)
            wallet_summaries = {
                w: client.get_wallet_summary(w)
                for cl in clusters for w in cl.wallets
            }
            html = generate_html(
                clusters,
                token,
                wallet_summaries = wallet_summaries,
                funding_tree     = funding_tree,
            )
            with open(html_path, "w") as f:
                f.write(html)
            print(f"  {GREEN('✓')} Graph exported → {BOLD(html_path)}")
            print(f"  {DIM('  Open in browser or share directly.')}\n")
        except Exception as e:
            print(RED(f"  ✗ Graph export failed: {e}"))


def main():
    p = argparse.ArgumentParser(
        prog="wallet-analyzer",
        description="Solana hidden wallet network detector",
    )
    sub = p.add_subparsers(dest="command")

    # scan
    ps = sub.add_parser("scan")
    ps.add_argument("wallet")
    ps.add_argument("--token")
    ps.add_argument("--depth",       type=int,   default=4)
    ps.add_argument("--supply-pct",  type=float, default=0.0, dest="supply_pct")
    ps.add_argument("--json",        action="store_true")
    ps.add_argument("--graph",       action="store_true")
    ps.add_argument("--graph-limit", type=int,   default=200, dest="graph_limit",
                    help="Max nodes in exported graph (default: 200)")
    ps.add_argument("--verbose", "-v", action="store_true")

    # alpha
    pa = sub.add_parser("alpha")
    pa.add_argument("wallet")
    pa.add_argument("--depth",      type=int, default=4)
    pa.add_argument("--min-tokens", type=int, default=2, dest="min_tokens",
                    help="Min tokens wallet must appear early on (default: 2)")
    pa.add_argument("--verbose", "-v", action="store_true")

    # launch
    pl = sub.add_parser("launch")
    pl.add_argument("token")
    pl.add_argument("--min-wallets", type=int, default=3, dest="min_wallets")
    pl.add_argument("--timeline",    action="store_true",
                    help="Show chronological launch timeline")
    pl.add_argument("--verbose", "-v", action="store_true")

    # bundle — the viral command
    pb = sub.add_parser("bundle", help="Full bundle scan for a token mint")
    pb.add_argument("token",          help="Token mint address")
    pb.add_argument("--window",       type=int,   default=30,   help="Early buyer window seconds")
    pb.add_argument("--min-wallets",  type=int,   default=3,    dest="min_wallets")
    pb.add_argument("--min-score",    type=float, default=0.3,  dest="min_score")
    pb.add_argument("--graph",        action="store_true",      help="Export bundle_graph.html")
    pb.add_argument("--json",         action="store_true")
    pb.add_argument("--verbose", "-v", action="store_true")

    # reputation
    pr = sub.add_parser("reputation")
    pr.add_argument("wallet")
    pr.add_argument("--verbose", "-v", action="store_true")

    args = p.parse_args()
    if not args.command:
        p.print_help()
        sys.exit(1)

    setup_logging(getattr(args, "verbose", False))
    check_env()

    dispatch = {
        "scan":       cmd_scan,
        "alpha":      cmd_alpha,
        "launch":     cmd_launch,
        "reputation": cmd_reputation,
        "bundle":     cmd_bundle,
    }
    dispatch[args.command](args)


if __name__ == "__main__":
    main()
