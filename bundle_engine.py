"""
bundle_engine.py  v13

Bug fixes:
  1. Wallet type evidence: proper frequency count (was always value=1)
  2. Coordinated sell: sliding window instead of fixed first-sell anchor
  3. Funding latency: clamp/ignore negative values (incomplete helius window)
  4. Jito detection: scan transaction.message.instructions + meta.innerInstructions

Improvements:
  5. Slot-based early buyer scoring (block 1-3 = sniper tier)
  6. Funding fan-out detection: 1 funder → N wallets boost
  7. Wallet reuse reputation: launches_seen table
  8. Block packing detection: all wallets same slot = strong signal
  9. Tip size correlation: low priority_fee variance = bundler
 10. Redis wallet_summary cache with 6h TTL
"""

from __future__ import annotations

import math
import logging
import time
from dataclasses  import dataclass
from collections  import defaultdict
from typing       import Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger(__name__)

try:
    import networkx as nx
    HAS_NX = True
except ImportError:
    HAS_NX = False

# ── Constants ─────────────────────────────────────────────────────────────
MAX_EDGES_PER_CLUSTER          = 200
TIMING_CLUSTER_SEC             = 3
COORDINATED_SELL_WINDOW_SEC    = 30
WALLET_AGE_FRESH_DAYS          = 1
SINGLE_PURPOSE_TOKEN_THRESHOLD = 5
FUNDING_LATENCY_SNIPER_SEC     = 60
FUNDING_LATENCY_MIN_SEC        = -30   # clamp: ignore latencies < this (data gap)
FANOUT_MIN                     = 5     # min wallets from single funder for boost
REUSE_BOOST_THRESHOLD          = 3     # launches_seen >= this → reuse signal
SUMMARY_CACHE_TTL              = 21600 # 6h Redis cache for wallet summaries

# Slot tier thresholds (Solana ~400ms per slot)
SLOT_SNIPER_DELTA = 3
SLOT_FASTBOT_DELTA = 10

JITO_TIP_PROGRAMS = {
    "T1pyyaTNZsKv2WcW9Gqp3cVBB9kXmvDZCnbAKenEMoH",
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1QLEedsdRx5",
}

TOP_DEX = ["pump.fun", "jupiter_v6", "raydium_amm", "orca_whirlpool", "meteora"]
SUMMARY_CACHE_PFX = "wallet_summary:"


# ── Math helpers ──────────────────────────────────────────────────────────

def timing_score(max_delta_sec: float) -> float:
    if max_delta_sec <= 2:  return 1.0
    if max_delta_sec <= 5:  return 0.8
    if max_delta_sec <= 10: return 0.6
    if max_delta_sec <= 30: return 0.4
    return 0.1


def _cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na  = math.sqrt(sum(x**2 for x in a))
    nb  = math.sqrt(sum(x**2 for x in b))
    return dot / (na * nb) if na > 0 and nb > 0 else 0.0


def _entropy(dist: dict[str, float]) -> float:
    total = sum(dist.values())
    if total == 0:
        return 0.0
    return -sum((v/total)*math.log2(v/total) for v in dist.values() if v > 0)


def _cv(values: list[float]) -> float:
    """Coefficient of variation. Returns 0 if <2 values or mean=0."""
    if len(values) < 2:
        return 0.0
    mean = sum(values) / len(values)
    if mean == 0:
        return 0.0
    std = math.sqrt(sum((x - mean)**2 for x in values) / len(values))
    return std / mean


# ── Data class ────────────────────────────────────────────────────────────

@dataclass
class BundleCluster:
    token:             str
    root_funder:       str
    wallets:           list[str]
    timestamps:        list[int]
    slots:             list[int]
    buy_window_sec:    float
    timing_score:      float
    funding_score:     float
    behaviour_score:   float
    bundle_score:      float
    jito_boost:        float
    slot_boost:        float
    fanout_boost:      float
    wallet_types:      dict[str, str]
    dex_profiles:      dict[str, dict]
    alpha_signals:     dict[str, list]
    evidence:          list[str]

    def to_dict(self) -> dict:
        return {
            "token":            self.token,
            "root_funder":      self.root_funder,
            "wallet_count":     len(self.wallets),
            "buy_window_sec":   round(self.buy_window_sec,  2),
            "timing_score":     round(self.timing_score,    3),
            "funding_score":    round(self.funding_score,   3),
            "behaviour_score":  round(self.behaviour_score, 3),
            "bundle_score":     round(self.bundle_score,    3),
            "jito_boost":       round(self.jito_boost,      3),
            "slot_boost":       round(self.slot_boost,      3),
            "fanout_boost":     round(self.fanout_boost,    3),
            "alpha_signals":    {k: len(v) for k, v in self.alpha_signals.items()},
            "evidence":         self.evidence,
            "wallets":          self.wallets,
        }


# ── Engine ────────────────────────────────────────────────────────────────

class BundleEngine:

    def __init__(self, helius_client):
        self.client = helius_client

    # ── Main pipeline ─────────────────────────────────────────────────────

    def detect(
        self,
        token:       str,
        txs:         list[dict],
        window_sec:  int   = 30,
        min_wallets: int   = 3,
        min_score:   float = 0.3,
    ) -> list[BundleCluster]:

        early_buyers = self._get_early_buyers(token, txs, window_sec)
        if len(early_buyers) < min_wallets:
            logger.info(f"detect({token[:8]}): {len(early_buyers)} buyers < {min_wallets}")
            return []

        root_map     = self.client.build_root_funding_map(txs, depth=4)
        funding_tree = self.client.build_funding_map(txs)
        fanout_map   = self._compute_fanout(root_map)

        raw_clusters = self._cluster_by_funder_then_timing(
            early_buyers, root_map, funding_tree
        )

        all_wallets      = list({w for c in raw_clusters for w in c["wallets"]})
        wallet_summaries = self._batch_summaries_parallel(all_wallets)
        jito_wallets     = self._detect_jito_wallets(txs)
        sell_windows     = self._detect_coordinated_sells(token, txs)
        fund_latencies   = self._compute_funding_latencies(txs, funding_tree)
        slot_map         = self._build_slot_map(txs)
        tip_map          = self._build_tip_map(txs)
        reuse_map        = self._load_reuse_map(all_wallets)

        results: list[BundleCluster] = []
        for raw in raw_clusters:
            if len(raw["wallets"]) < min_wallets:
                continue
            cluster = self._score_cluster(
                raw, token, wallet_summaries, jito_wallets,
                sell_windows, fund_latencies, fanout_map, slot_map, tip_map, reuse_map
            )
            if cluster.bundle_score >= min_score:
                results.append(cluster)
                self._record_launches(cluster.wallets, token)

        results.sort(key=lambda c: c.bundle_score, reverse=True)
        logger.info(f"detect({token[:8]}): {len(results)} clusters ≥ {min_score}")
        return results

    # ── Step 1: early buyers ──────────────────────────────────────────────

    def _get_early_buyers(
        self, token: str, txs: list[dict], window_sec: int
    ) -> list[tuple[str, int]]:
        redis = self.client.get_token_early_buyers(token, window_sec=window_sec)
        if redis:
            return redis

        buys: list[tuple[str, int]] = []
        for tx in txs:
            ts        = tx.get("timestamp") or 0
            fee_payer = tx.get("feePayer", "")
            for tt in tx.get("tokenTransfers", []) or []:
                if tt.get("mint") != token:
                    continue
                wallet = tt.get("toUserAccount") or fee_payer
                if wallet and ts:
                    buys.append((wallet, ts))

        if not buys:
            return []
        buys.sort(key=lambda x: x[1])
        first_ts = buys[0][1]
        return [(w, ts) for w, ts in buys if ts <= first_ts + window_sec]

    # ── Slot map + tip map ────────────────────────────────────────────────

    def _build_slot_map(self, txs: list[dict]) -> dict[str, int]:
        """wallet → slot of earliest token buy."""
        slot_map: dict[str, int] = {}
        for tx in txs:
            slot      = tx.get("slot") or 0
            fee_payer = tx.get("feePayer", "")
            if fee_payer and slot:
                if fee_payer not in slot_map or slot < slot_map[fee_payer]:
                    slot_map[fee_payer] = slot
        return slot_map

    def _build_tip_map(self, txs: list[dict]) -> dict[str, int]:
        """wallet → fee/priorityFee for tip size correlation."""
        tip_map: dict[str, int] = {}
        for tx in txs:
            fp  = tx.get("feePayer", "")
            fee = tx.get("fee") or 0
            if fp and fee:
                tip_map[fp] = fee
        return tip_map

    # ── Fan-out map ───────────────────────────────────────────────────────

    def _compute_fanout(self, root_map: dict[str, str]) -> dict[str, int]:
        """funder → count of wallets it directly roots."""
        fanout: dict[str, int] = defaultdict(int)
        for wallet, root in root_map.items():
            if root != wallet:
                fanout[root] += 1
        return dict(fanout)

    # ── Wallet reuse ──────────────────────────────────────────────────────

    def _load_reuse_map(self, wallets: list[str]) -> dict[str, int]:
        """Load launches_seen per wallet from Redis (stored by _record_launches)."""
        reuse: dict[str, int] = {}
        if not self.client._redis:
            return reuse
        try:
            pipe = self.client._redis.pipeline()
            for w in wallets:
                pipe.get(f"wallet_launches:{w}")
            results = pipe.execute()
            for w, val in zip(wallets, results):
                reuse[w] = int(val) if val else 0
        except Exception as e:
            logger.debug(f"reuse_map load: {e}")
        return reuse

    def _record_launches(self, wallets: list[str], token: str) -> None:
        """Increment launches_seen for each wallet in this bundle."""
        if not self.client._redis:
            return
        try:
            pipe = self.client._redis.pipeline()
            for w in wallets:
                pipe.incr(f"wallet_launches:{w}")
                pipe.expire(f"wallet_launches:{w}", 86400 * 30)
            pipe.execute()
        except Exception as e:
            logger.debug(f"record_launches: {e}")

    # ── Fix 4: enhanced Jito detection ────────────────────────────────────

    def _detect_jito_wallets(self, txs: list[dict]) -> set[str]:
        """
        Fix 4: scan instructions, innerInstructions,
        transaction.message.instructions, and meta.innerInstructions.
        """
        jito_wallets: set[str] = set()

        def _is_jito(pid: str) -> bool:
            return pid in JITO_TIP_PROGRAMS or "JitoTip" in pid

        def _scan(ix_list: list[dict], fp: str) -> None:
            for ix in ix_list or []:
                if _is_jito(ix.get("programId", "") or ix.get("programIdIndex", "")):
                    jito_wallets.add(fp)
                _scan(ix.get("innerInstructions") or ix.get("instructions") or [], fp)

        for tx in txs:
            fp = tx.get("feePayer", "")
            _scan(tx.get("instructions") or [], fp)
            _scan(tx.get("innerInstructions") or [], fp)
            # versioned transaction format
            msg = (tx.get("transaction") or {}).get("message") or {}
            _scan(msg.get("instructions") or [], fp)
            meta = tx.get("meta") or {}
            _scan(meta.get("innerInstructions") or [], fp)

        return jito_wallets

    # ── Fix 2: sliding window sell detection ─────────────────────────────

    def _detect_coordinated_sells(
        self, token: str, txs: list[dict]
    ) -> dict[str, list[int]]:
        """
        Fix 2: sliding window sell clustering.
        Groups sells where consecutive pair is within COORDINATED_SELL_WINDOW_SEC.
        """
        sell_events: list[tuple[str, int]] = []
        for tx in txs:
            ts        = tx.get("timestamp") or 0
            fee_payer = tx.get("feePayer", "")
            for tt in tx.get("tokenTransfers", []) or []:
                if tt.get("mint") != token:
                    continue
                if tt.get("fromUserAccount") == fee_payer:
                    sell_events.append((fee_payer, ts))

        if not sell_events:
            return {}

        sell_events.sort(key=lambda x: x[1])

        # Sliding window: group consecutive sells within window
        clusters: list[list[tuple[str, int]]] = []
        current = [sell_events[0]]
        for wallet, ts in sell_events[1:]:
            if ts - current[-1][1] <= COORDINATED_SELL_WINDOW_SEC:
                current.append((wallet, ts))
            else:
                clusters.append(current)
                current = [(wallet, ts)]
        clusters.append(current)

        # Return only wallets in clusters with ≥2 sellers
        result: dict[str, list[int]] = {}
        for group in clusters:
            if len(group) >= 2:
                for wallet, ts in group:
                    result.setdefault(wallet, []).append(ts)
        return result

    # ── Fix 3: funding latency with clamp ────────────────────────────────

    def _compute_funding_latencies(
        self, txs: list[dict], funding_tree: dict[str, str]
    ) -> dict[str, float]:
        wallet_first_ts: dict[str, int] = {}
        funder_last_ts:  dict[str, int] = {}

        for tx in txs:
            ts        = tx.get("timestamp") or 0
            fee_payer = tx.get("feePayer", "")
            funder    = self.client.extract_funding_wallet(tx)
            if fee_payer and ts:
                if fee_payer not in wallet_first_ts or ts < wallet_first_ts[fee_payer]:
                    wallet_first_ts[fee_payer] = ts
            if funder and ts:
                if funder not in funder_last_ts or ts > funder_last_ts[funder]:
                    funder_last_ts[funder] = ts

        latencies: dict[str, float] = {}
        for wallet, buy_ts in wallet_first_ts.items():
            funder = funding_tree.get(wallet)
            if funder and funder in funder_last_ts:
                latency = float(buy_ts - funder_last_ts[funder])
                # Fix 3: ignore implausible negative latencies (data gap > 30s)
                if latency >= FUNDING_LATENCY_MIN_SEC:
                    latencies[wallet] = max(latency, 0.0)   # clamp to 0

        return latencies

    # ── Clustering ────────────────────────────────────────────────────────

    def _cluster_by_funder_then_timing(
        self,
        early_buyers: list[tuple[str, int]],
        root_map:     dict[str, str],
        funding_tree: dict[str, str],
    ) -> list[dict]:
        funder_groups: dict[str, list[tuple[str, int]]] = defaultdict(list)
        for wallet, ts in early_buyers:
            root = root_map.get(wallet, wallet)
            funder_groups[root].append((wallet, ts))

        multi     = [
            {"root_funder": r,
             "wallets":     [w for w,_ in m],
             "timestamps":  [t for _,t in m]}
            for r, m in funder_groups.items() if len(m) > 1
        ]
        singletons = [
            (r, entry) for r, m in funder_groups.items()
            if len(m) == 1 for entry in m
        ]

        merged = self._sliding_window_merge(singletons, funding_tree) if len(singletons) >= 2 else [
            {"root_funder": r, "wallets": [w], "timestamps": [ts]}
            for r, (w, ts) in singletons
        ]
        return multi + merged

    def _sliding_window_merge(
        self,
        singletons:   list[tuple[str, tuple[str, int]]],
        funding_tree: dict[str, str],
    ) -> list[dict]:
        entries = sorted(
            [(w, ts) for _, (w, ts) in singletons],
            key=lambda x: x[1]
        )
        groups: list[list[tuple[str, int]]] = []
        current = [entries[0]]
        for w, ts in entries[1:]:
            if ts - current[-1][1] <= TIMING_CLUSTER_SEC:
                current.append((w, ts))
            else:
                groups.append(current)
                current = [(w, ts)]
        groups.append(current)

        result = []
        for group in groups:
            wallets, timestamps = [w for w,_ in group], [ts for _,ts in group]
            ancestor = None
            if len(wallets) >= 2:
                ancestor = self._shared_ancestor(wallets[0], wallets[1], funding_tree)
            result.append({
                "root_funder": ancestor or wallets[0],
                "wallets":     wallets,
                "timestamps":  timestamps,
            })
        return result

    def _shared_ancestor(
        self, w1: str, w2: str, funding_tree: dict[str, str], depth: int = 4
    ) -> Optional[str]:
        def chain(w: str) -> list[str]:
            out, cur = [], w
            for _ in range(depth):
                par = funding_tree.get(cur)
                if not par or par == cur:
                    break
                out.append(par)
                cur = par
            return out
        shared = set(chain(w1)) & set(chain(w2))
        return next(iter(shared)) if shared else None

    # ── Scoring ───────────────────────────────────────────────────────────

    def _score_cluster(
        self,
        raw:              dict,
        token:            str,
        wallet_summaries: dict[str, dict],
        jito_wallets:     set[str],
        sell_windows:     dict[str, list[int]],
        fund_latencies:   dict[str, float],
        fanout_map:       dict[str, int],
        slot_map:         dict[str, int],
        tip_map:          dict[str, int],
        reuse_map:        dict[str, int],
    ) -> BundleCluster:

        wallets     = raw["wallets"]
        timestamps  = sorted(raw["timestamps"])
        root_funder = raw["root_funder"]
        wallet_set  = set(wallets)

        max_delta = timestamps[-1] - timestamps[0] if len(timestamps) > 1 else 0
        t_score   = timing_score(max_delta)

        external_funded = sum(
            1 for w in wallets
            if root_funder != w and root_funder not in wallet_set
        )
        f_score = external_funded / max(len(wallets), 1)

        types        = {w: wallet_summaries.get(w, {}).get("wallet_type", "unknown") for w in wallets}
        dex_profiles = {w: wallet_summaries.get(w, {}).get("dex_fingerprint", {}) for w in wallets}
        b_score      = self._behaviour_similarity(dex_profiles, wallet_summaries, wallets)

        # Jito boost
        jito_count = sum(1 for w in wallets if w in jito_wallets)
        jito_boost = round(min(jito_count / max(len(wallets), 1) * 0.15, 0.15), 3)

        # Slot boost (Improvement 5/8: block packing)
        slot_boost = self._slot_boost(wallets, slot_map)

        # Fan-out boost (Improvement 6)
        fanout      = fanout_map.get(root_funder, 0)
        fanout_boost = round(min(fanout / 20, 0.1), 3) if fanout >= FANOUT_MIN else 0.0

        # Tip correlation boost (Improvement 9)
        tip_boost = self._tip_boost(wallets, tip_map)

        alpha = self._detect_alpha_signals(
            wallets, wallet_summaries, jito_wallets,
            sell_windows, fund_latencies, slot_map, reuse_map
        )

        sell_boost = 0.05 if "coordinated_sell" in alpha else 0.0

        bundle_score = min(round(
            0.5  * f_score +
            0.3  * t_score +
            0.2  * b_score +
            jito_boost + slot_boost + fanout_boost + tip_boost + sell_boost,
            3
        ), 1.0)

        # Collect cluster slots for reporting
        slots = [slot_map.get(w, 0) for w in wallets if slot_map.get(w)]

        evidence = self._build_evidence(
            wallets, root_funder, max_delta, f_score, b_score,
            types, alpha, jito_count, fanout, slots
        )

        return BundleCluster(
            token           = token,
            root_funder     = root_funder,
            wallets         = wallets,
            timestamps      = timestamps,
            slots           = slots,
            buy_window_sec  = float(max_delta),
            timing_score    = t_score,
            funding_score   = f_score,
            behaviour_score = b_score,
            bundle_score    = bundle_score,
            jito_boost      = jito_boost,
            slot_boost      = slot_boost,
            fanout_boost    = fanout_boost,
            wallet_types    = types,
            dex_profiles    = dex_profiles,
            alpha_signals   = alpha,
            evidence        = evidence,
        )

    def _slot_boost(self, wallets: list[str], slot_map: dict[str, int]) -> float:
        """Improvement 5+8: slot-tier boost + block packing detection."""
        slots = [slot_map.get(w) for w in wallets if slot_map.get(w)]
        if not slots:
            return 0.0

        min_slot = min(slots)
        max_slot = max(slots)
        slot_delta = max_slot - min_slot

        # Block packing: all wallets in same slot = very strong signal
        if slot_delta == 0:
            return 0.15
        if slot_delta <= SLOT_SNIPER_DELTA:
            return 0.10
        if slot_delta <= SLOT_FASTBOT_DELTA:
            return 0.05
        return 0.0

    def _tip_boost(self, wallets: list[str], tip_map: dict[str, int]) -> float:
        """Improvement 9: low tip size variance = bundler pattern."""
        tips = [tip_map.get(w, 0) for w in wallets if tip_map.get(w, 0) > 0]
        if len(tips) < 2:
            return 0.0
        cv = _cv([float(t) for t in tips])
        # Low coefficient of variation → uniform tips → bundler
        if cv < 0.05:
            return 0.08
        if cv < 0.15:
            return 0.04
        return 0.0

    # ── Behaviour similarity (unchanged from v12) ─────────────────────────

    def _dex_vector(self, dex_profile: dict[str, float]) -> list[float]:
        total = sum(dex_profile.values()) or 1
        return [dex_profile.get(k, 0.0) / total for k in TOP_DEX]

    def _behaviour_similarity(
        self,
        dex_profiles:  dict[str, dict],
        summaries:     dict[str, dict],
        wallets:       list[str],
    ) -> float:
        if len(wallets) < 2:
            return 0.5

        sims: list[float] = []
        for i, w1 in enumerate(wallets):
            for w2 in wallets[i+1:]:
                v1 = self._dex_vector(dex_profiles.get(w1, {}))
                v2 = self._dex_vector(dex_profiles.get(w2, {}))
                sims.append(_cosine(v1, v2))
        dex_sim = sum(sims) / len(sims) if sims else 0.0

        max_h = math.log2(max(len(TOP_DEX), 2))
        entropies = [_entropy(dex_profiles.get(w, {})) for w in wallets if dex_profiles.get(w)]
        entropy_score = 1.0 - (sum(entropies)/len(entropies)/max_h) if entropies else 0.5

        buy_sizes = [
            summaries.get(w, {}).get("median_buy_size") or summaries.get(w, {}).get("avg_buy_size", 0.0)
            for w in wallets
        ]
        buy_sizes = [x for x in buy_sizes if x and x > 0]
        size_sim  = max(0.0, 1.0 - min(_cv(buy_sizes), 1.0)) if len(buy_sizes) >= 2 else 0.5

        type_c: dict[str, int] = defaultdict(int)
        for w in wallets:
            type_c[summaries.get(w, {}).get("wallet_type", "unknown")] += 1
        type_sim = max(type_c.values()) / max(len(wallets), 1)

        return round(dex_sim*0.35 + entropy_score*0.25 + size_sim*0.25 + type_sim*0.15, 3)

    # ── Alpha signals ─────────────────────────────────────────────────────

    def _detect_alpha_signals(
        self,
        wallets:        list[str],
        summaries:      dict[str, dict],
        jito_wallets:   set[str],
        sell_windows:   dict[str, list[int]],
        fund_latencies: dict[str, float],
        slot_map:       dict[str, int],
        reuse_map:      dict[str, int],
    ) -> dict[str, list]:
        signals: dict[str, list] = {}

        fresh = [w for w in wallets
                 if summaries.get(w, {}).get("wallet_age_days", 999) < WALLET_AGE_FRESH_DAYS]
        if fresh:
            signals["fresh_wallets"] = fresh

        single = [w for w in wallets
                  if summaries.get(w, {}).get("tokens_traded", 999) < SINGLE_PURPOSE_TOKEN_THRESHOLD]
        if single:
            signals["single_purpose"] = single

        jito_users = [w for w in wallets if w in jito_wallets]
        if jito_users:
            signals["jito_bundle"] = jito_users

        pump_heavy = []
        for w in wallets:
            fp = summaries.get(w, {}).get("dex_fingerprint", {})
            if fp and fp.get("pump.fun", 0) >= 0.8:
                pump_heavy.append(w)
        if pump_heavy:
            signals["pumpfun_dominant"] = pump_heavy

        coord_sellers = [w for w in wallets if w in sell_windows]
        if len(coord_sellers) >= 2:
            signals["coordinated_sell"] = coord_sellers

        sniper_funded = [
            w for w in wallets
            if 0 <= fund_latencies.get(w, 9999) < FUNDING_LATENCY_SNIPER_SEC
        ]
        if sniper_funded:
            signals["sniper_funding_latency"] = sniper_funded

        # Improvement 5: sniper-tier slots
        slots = [slot_map.get(w) for w in wallets if slot_map.get(w)]
        if slots and max(slots) - min(slots) <= SLOT_SNIPER_DELTA:
            signals["sniper_slot_tier"] = wallets

        # Improvement 7: wallet reuse
        reused = [w for w in wallets if reuse_map.get(w, 0) >= REUSE_BOOST_THRESHOLD]
        if reused:
            signals["wallet_reuse"] = reused

        return signals

    # ── Fix 1: correct wallet type evidence ───────────────────────────────

    def _build_evidence(
        self,
        wallets:     list[str],
        root_funder: str,
        max_delta:   float,
        f_score:     float,
        b_score:     float,
        types:       dict[str, str],
        alpha:       dict[str, list],
        jito_count:  int,
        fanout:      int,
        slots:       list[int],
    ) -> list[str]:
        ev: list[str] = [f"{len(wallets)} wallets in cluster"]

        if f_score >= 0.7:
            ev.append(f"Strong shared funding: {f_score:.0%}")
        elif f_score >= 0.4:
            ev.append(f"Partial shared funding: {f_score:.0%}")

        if root_funder not in set(wallets):
            ev.append(f"Root funder: {root_funder[:12]}…")

        if fanout >= FANOUT_MIN:
            ev.append(f"Fan-out: 1 funder → {fanout} wallets")

        ts = timing_score(max_delta)
        if ts >= 0.8:
            ev.append(f"Super-tight window: {max_delta:.1f}s")
        elif ts >= 0.6:
            ev.append(f"Tight window: {max_delta:.1f}s")

        if slots:
            slot_delta = max(slots) - min(slots)
            if slot_delta == 0:
                ev.append("Block packed: all wallets same slot")
            elif slot_delta <= SLOT_SNIPER_DELTA:
                ev.append(f"Sniper tier: {slot_delta} slot delta")

        if b_score >= 0.7:
            ev.append(f"High behaviour similarity: {b_score:.2f}")

        if jito_count:
            ev.append(f"Jito bundle: {jito_count}/{len(wallets)} wallets")

        for sig, label in [
            ("fresh_wallets",           "fresh wallets <1 day"),
            ("single_purpose",          f"single-purpose (<{SINGLE_PURPOSE_TOKEN_THRESHOLD} tokens)"),
            ("pumpfun_dominant",         "pump.fun dominant >80%"),
            ("coordinated_sell",        "coordinated sells detected"),
            ("sniper_funding_latency",  f"fund→buy <{FUNDING_LATENCY_SNIPER_SEC}s"),
            ("wallet_reuse",            f"reused wallets (≥{REUSE_BOOST_THRESHOLD} launches)"),
        ]:
            if sig in alpha:
                ev.append(f"{len(alpha[sig])} wallets: {label}")

        # Fix 1: proper frequency count
        type_count: dict[str, int] = defaultdict(int)
        for t in types.values():
            type_count[t] += 1
        if type_count:
            top_type, count = max(type_count.items(), key=lambda x: x[1])
            if count / max(len(wallets), 1) >= 0.6:
                ev.append(f"Dominant type: {top_type} ({count}/{len(wallets)})")

        return ev

    # ── Parallel summaries (Improvement A: Redis 6h cache) ────────────────

    def _batch_summaries_parallel(
        self, wallets: list[str], workers: int = 8
    ) -> dict[str, dict]:
        summaries: dict[str, dict] = {}

        def _fetch(wallet: str) -> tuple[str, dict]:
            # Improvement A: check Redis summary cache first
            cache_key = f"{SUMMARY_CACHE_PFX}{wallet}"
            cached    = self.client._gz_get(cache_key)
            if cached:
                return wallet, cached
            try:
                s   = self.client.get_wallet_summary(wallet)
                txs = self.client.get_wallet_transactions(wallet)
                if txs:
                    s["dex_fingerprint"] = self.client.build_dex_fingerprint(txs)
                if s.get("first_seen"):
                    s["wallet_age_days"] = round((time.time() - s["first_seen"]) / 86400, 1)
                self.client._gz_set(cache_key, s, SUMMARY_CACHE_TTL)
                return wallet, s
            except Exception as e:
                logger.debug(f"Summary fail {wallet[:8]}: {e}")
                return wallet, {}

        with ThreadPoolExecutor(max_workers=workers) as ex:
            for wallet, s in ex.map(_fetch, set(wallets)):
                summaries[wallet] = s
        return summaries

    # ── Graph export ──────────────────────────────────────────────────────

    def build_wallet_graph(self, clusters: list[BundleCluster]) -> object:
        if not HAS_NX:
            return None
        G = nx.DiGraph()
        for cl in clusters:
            root = cl.root_funder
            for w in cl.wallets:
                G.add_node(w, wallet_type=cl.wallet_types.get(w,"unknown"),
                           bundle_score=cl.bundle_score)
            if root and root not in set(cl.wallets):
                G.add_node(root, wallet_type="funder")
            for w in cl.wallets:
                if root and root != w:
                    G.add_edge(w, root, edge_type="FUNDED_BY", token=cl.token)
            pairs = sorted([
                (w1, w2, abs(ts1-ts2))
                for i,(w1,ts1) in enumerate(zip(cl.wallets,cl.timestamps))
                for w2,ts2 in zip(cl.wallets[i+1:],cl.timestamps[i+1:])
            ], key=lambda x: x[2])[:MAX_EDGES_PER_CLUSTER]
            for w1,w2,delta in pairs:
                G.add_edge(w1,w2,
                           edge_type="TIME_CORR" if delta<=10 else "TOKEN_BUY",
                           delta_sec=delta, weight=cl.bundle_score)
        return G

    def export_graph_json(self, clusters: list[BundleCluster]) -> dict:
        nodes, edges   = [], []
        seen_n: set[str]                = set()
        seen_e: set[tuple[str,str,str]] = set()

        for cl in clusters:
            root = cl.root_funder
            for w in cl.wallets:
                if w not in seen_n:
                    nodes.append({"data": {
                        "id":          w,
                        "label":       w[:8]+"…",
                        "wallet_type": cl.wallet_types.get(w,"unknown"),
                        "bundle_score":cl.bundle_score,
                        "is_fresh":    w in cl.alpha_signals.get("fresh_wallets",[]),
                        "uses_jito":   w in cl.alpha_signals.get("jito_bundle",[]),
                        "coord_sell":  w in cl.alpha_signals.get("coordinated_sell",[]),
                        "reused":      w in cl.alpha_signals.get("wallet_reuse",[]),
                        "node_type":   "wallet",
                    }})
                    seen_n.add(w)
            if root and root not in seen_n:
                nodes.append({"data":{
                    "id":root,"label":root[:8]+"… (funder)","node_type":"funder"
                }})
                seen_n.add(root)

            for w in cl.wallets:
                if root and root != w:
                    k = (w,root,"FUNDED_BY")
                    if k not in seen_e:
                        edges.append({"data":{"source":w,"target":root,
                                              "edge_type":"FUNDED_BY","token":cl.token}})
                        seen_e.add(k)

            pairs = sorted([
                (w1,w2,abs(ts1-ts2))
                for i,(w1,ts1) in enumerate(zip(cl.wallets,cl.timestamps))
                for w2,ts2 in zip(cl.wallets[i+1:],cl.timestamps[i+1:])
            ], key=lambda x: x[2])[:MAX_EDGES_PER_CLUSTER]
            for w1,w2,delta in pairs:
                et = "TIME_CORR" if delta<=10 else "TOKEN_BUY"
                k  = (w1,w2,et)
                if k not in seen_e:
                    edges.append({"data":{"source":w1,"target":w2,"edge_type":et,
                                          "token":cl.token,"delta_sec":delta}})
                    seen_e.add(k)

        return {"nodes":nodes, "edges":edges}
