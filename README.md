# wallet-analyzer

**Uncover hidden wallet networks on Solana.**

Detects coordinated bundle wallets, insider farms, and shared-funding clusters — before the dump.

```
python cli.py bundle <token_mint> --graph
```

```
  Bundle Detected

  Cluster 1  Score 0.87
  ──────────────────────────────
  Wallets        12
  Buy window     2.1s
  Root funder    9WzDXwBb…
  Slot delta     1
  Jito boost     +0.12

  Signals:
    ⚠  Strong shared funding: 91%
    ⚠  Block packed: all wallets same slot
    ⚠  8 wallets: Jito bundle
    ⚠  7 wallets: fresh wallets <1 day
    ⚠  fund→buy <60s
```

---

## What it does

Most bundle detectors only look at timing. This one combines **5 signals**:

| Signal | How |
|---|---|
| Shared root funder | Recursive chain tracing up to depth 4 |
| Buy timing | 3-tier: super_bundle (<3s) / bundle (<10s) / soft_coord (<30s) |
| Behavior fingerprint | Cosine similarity on DEX usage vectors |
| Jito bundle detection | Tip account scan across instructions + innerInstructions |
| Block packing | Same Solana slot = coordinated MEV bundle |

Scoring formula: `0.5 × funding + 0.3 × timing + 0.2 × behaviour + boosts`

---

## Graph visualization

```
python cli.py bundle <token> --graph
# → bundle_graph_<token>.html
```

Single self-contained HTML file. Open in browser, share directly.

Features:
- **Dagre layout** — funder → wallet top-down tree
- **Cluster color rings** — visual separation per cluster
- **Node size** = bundle score influence
- **Edge thickness** = timing tightness
- **Time slider** — replay buy/sell/fund sequence
- **Click to copy** wallet address
- **Edge filters**: Funding / Timing / Buy / Depth chain

---

## Install

```bash
git clone https://github.com/yourusername/wallet-analyzer
cd wallet-analyzer
pip install requests redis orjson networkx --break-system-packages

export HELIUS_API_KEY="your_key"
export ANTHROPIC_API_KEY="your_key"   # optional — for AI narrative reports
export REDIS_URL="redis://localhost:6379"  # optional — for caching
```

---

## Commands

```bash
# Full bundle scan + HTML graph
python cli.py bundle <token_mint> --graph

# Scan a wallet for cluster activity
python cli.py scan <wallet> --token <mint> --depth 4

# Find alpha wallets in a network
python cli.py alpha <wallet> --min-tokens 2

# Analyze a token launch
python cli.py launch <token> --timeline

# Wallet reputation + activity
python cli.py reputation <wallet>
```

---

## Architecture

```
core/
 ├── helius_client.py    Helius API — fetch, cache, adaptive throttle
 ├── tx_parser.py        Normalize enhanced TX → WalletEdge objects
 ├── graph_builder.py    BFS traversal + cluster grouping
 ├── cluster_detector.py 3-tier timing + cosine behavior fingerprint
 ├── bundle_engine.py    Full 5-step pipeline (the main engine)
 ├── scoring_engine.py   Weighted risk score 0–100
 ├── ai_reporter.py      Claude Haiku classify + Sonnet narrative
 ├── reputation_store.py SQLite wallet/cluster history
 ├── price_context.py    DexScreener price integration
 ├── token_timeline.py   Launch timeline reconstruction
 ├── graph_export.py     Cytoscape.js HTML generator
 └── storage.py          PostgreSQL + Redis persistence
cli.py                   5 commands: bundle/scan/alpha/launch/reputation
```

---

## Bundle score breakdown

```
bundle_score =
  funding_score   × 0.50   (shared root funder)
+ timing_score    × 0.30   (buy window tightness)
+ behaviour_score × 0.20   (DEX fingerprint cosine sim)
+ jito_boost               (up to +0.15)
+ slot_boost               (up to +0.15, same-slot = +0.15)
+ fanout_boost             (up to +0.10, 1 funder → N wallets)
+ tip_boost                (up to +0.08, uniform priority fees)
+ sell_boost               (+0.05, coordinated sells detected)
```

Capped at 1.0.

---

## Alpha signals

When these appear in output, pay attention:

| Signal | Meaning |
|---|---|
| `fresh_wallets` | Wallets < 1 day old — created for this launch |
| `jito_bundle` | Jito tip detected — coordinated MEV |
| `sniper_slot_tier` | All buys within 3 slots — block-level coordination |
| `pumpfun_dominant` | >80% pump.fun activity — single-purpose sniper |
| `coordinated_sell` | Wallets sold within 30s of each other |
| `sniper_funding_latency` | Fund → buy < 60s — just-in-time funding |
| `wallet_reuse` | Wallet seen on 3+ prior launches — repeat operator |
| `whale_cluster` | Cluster total buy ≥ 100 SOL (split across wallets) |

---

## Premium tier (coming)

- Unlimited scans + real-time Telegram alerts
- Historical cluster tracking and reputation database
- API endpoint for protocols and analytics teams
- Dashboard with live token launch monitoring

---

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `HELIUS_API_KEY` | Yes | Helius RPC API key |
| `ANTHROPIC_API_KEY` | No | AI narrative reports (Haiku + Sonnet) |
| `REDIS_URL` | No | Caching — makes repeat scans 10x faster |
| `DATABASE_URL` | No | PostgreSQL for persistent edge storage |

---

## License

MIT — free for personal and commercial use.
