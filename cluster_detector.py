"""
cluster_detector.py
Bundle Detection Engine.
- 3-tier timing classification (super_bundle / bundle / soft_coord)
- Behavior fingerprint with cosine similarity
- Token-specific buy event grouping
"""

from dataclasses import dataclass
from typing import Optional
import math
import logging

from tx_parser import WalletEdge

logger = logging.getLogger(__name__)

# ── Timing thresholds (seconds) ──────────────────────────────────────────
SUPER_BUNDLE_SEC = 3
BUNDLE_SEC       = 10
SOFT_COORD_SEC   = 30

# ── Behavior fingerprint similarity threshold ────────────────────────────
SIMILARITY_THRESHOLD = 0.92     # cosine sim above this → same operator


@dataclass
class BundleEvent:
    """A group of wallets detected buying the same token in a tight window."""
    token:               str
    token_symbol:        str
    wallets:             list[str]
    timestamps:          list[int]
    buy_window_sec:      float
    tier:                str          # super_bundle | bundle | soft_coord | none
    behavior_sim:        float        # 0–1, cosine similarity of fingerprints
    shared_funder_score: float        # 0–1, fraction of wallets sharing a funder
    same_operator:       bool         # True if behavior_sim > threshold
    amounts:             list[float]
    signatures:          list[str]

    def to_dict(self) -> dict:
        return {
            "token":               self.token,
            "token_symbol":        self.token_symbol,
            "wallet_count":        len(self.wallets),
            "buy_window_sec":      round(self.buy_window_sec, 2),
            "tier":                self.tier,
            "behavior_sim":        round(self.behavior_sim, 3),
            "shared_funder_score": round(self.shared_funder_score, 3),
            "same_operator":       self.same_operator,
            "wallets":             self.wallets,
        }


@dataclass
class FingerprintVector:
    """
    Normalized behavior vector for a wallet's buy activity on a token.
    Used for cosine similarity comparison.
    """
    avg_buy_size:      float    # normalized
    slippage_proxy:   float    # estimated from amount variance
    swap_route_hash:  float    # 0–1 hash of program name
    avg_interval_sec: float    # normalized avg time between buys

    def to_list(self) -> list[float]:
        return [
            self.avg_buy_size,
            self.slippage_proxy,
            self.swap_route_hash,
            self.avg_interval_sec,
        ]


class BundleDetector:
    """
    Detects coordinated buying activity across wallets for a given token.

    Usage:
        detector = BundleDetector()
        events   = detector.detect(edges, token_mint)

    Fast-path: if a HeliusClient is provided and Redis has token_wallets index,
    bundle pre-filtering skips O(n) edge scan.
    """

    def detect(
        self,
        edges:        list[WalletEdge],
        token:        str,
        min_wallets:  int = 3,
        helius_client = None,
        funding_map:  Optional[dict[str, str]] = None,  # wallet → funder
    ) -> list[BundleEvent]:
        """
        funding_map: pass result of helius_client.build_funding_map(txs)
        for more accurate shared_funder_score. Falls back to edge-based
        inference when not provided.
        """
        """
        Filter edges to target token, group buy events by timing window,
        classify tier, compute behavior similarity.
        """
        # Fast-path: if index available, pre-filter edges to known token buyers
        if helius_client is not None:
            known_wallets = helius_client.get_token_wallets(token)
            if known_wallets:
                edges = [e for e in edges if e.from_wallet in known_wallets]
                logger.debug(f"Token index fast-path: {len(edges)} edges after filter")

        buys = self._filter_buys(edges, token)
        if len(buys) < min_wallets:
            logger.debug(f"Not enough buys ({len(buys)}) for {token[:8]}")
            return []

        # 2. Sort by timestamp
        buys.sort(key=lambda e: e.timestamp)

        # 3. Sliding window grouping
        events: list[BundleEvent] = []
        i = 0
        while i < len(buys):
            window = [buys[i]]
            j = i + 1
            while j < len(buys) and (buys[j].timestamp - buys[i].timestamp) <= SOFT_COORD_SEC:
                window.append(buys[j])
                j += 1

            wallets_in_window = list({e.from_wallet for e in window})
            if len(wallets_in_window) >= min_wallets:
                event = self._build_event(window, wallets_in_window, token, funding_map)
                events.append(event)
                i = j
            else:
                i += 1

        # deduplicate overlapping windows (keep highest severity)
        events = self._dedup_events(events)
        logger.info(f"detect({token[:8]}…): {len(events)} bundle events")
        return events

    # ── private ───────────────────────────────────────────────────────────

    def _filter_buys(self, edges: list[WalletEdge], token: str) -> list[WalletEdge]:
        return [
            e for e in edges
            if e.token == token and e.amount > 0
        ]

    def _build_event(
        self,
        window:      list[WalletEdge],
        wallets:     list[str],
        token:       str,
        funding_map: Optional[dict[str, str]] = None,
    ) -> BundleEvent:
        timestamps = [e.timestamp for e in window]
        t_min = min(timestamps)
        t_max = max(timestamps)
        window_sec = t_max - t_min

        tier         = self._classify_tier(window_sec)
        fp_map       = self._build_fingerprints(window, wallets)
        sim          = self._avg_pairwise_similarity(list(fp_map.values()))
        funder_score = self._shared_funder_score(window, wallets, funding_map)

        return BundleEvent(
            token               = token,
            token_symbol        = window[0].token_symbol,
            wallets             = wallets,
            timestamps          = sorted(set(timestamps)),
            buy_window_sec      = window_sec,
            tier                = tier,
            behavior_sim        = sim,
            shared_funder_score = funder_score,
            same_operator       = sim >= SIMILARITY_THRESHOLD or funder_score >= 0.6,
            amounts             = [e.amount for e in window],
            signatures          = [e.signature for e in window],
        )

    def _classify_tier(self, window_sec: float) -> str:
        if window_sec <= SUPER_BUNDLE_SEC:
            return "super_bundle"
        if window_sec <= BUNDLE_SEC:
            return "bundle"
        if window_sec <= SOFT_COORD_SEC:
            return "soft_coord"
        return "none"

    def _build_fingerprints(
        self,
        window: list[WalletEdge],
        wallets: list[str],
    ) -> dict[str, FingerprintVector]:
        fp: dict[str, FingerprintVector] = {}
        max_amount = max((e.amount for e in window), default=1) or 1

        for wallet in wallets:
            w_edges = [e for e in window if e.from_wallet == wallet]
            if not w_edges:
                continue

            amounts    = [e.amount for e in w_edges]
            avg_size   = (sum(amounts) / len(amounts)) / max_amount   # normalized 0-1
            size_var   = self._variance(amounts) / (max_amount ** 2)  # slippage proxy
            route_hash = self._route_hash(w_edges[0].program)

            timestamps = sorted(e.timestamp for e in w_edges)
            if len(timestamps) > 1:
                intervals = [timestamps[k+1] - timestamps[k] for k in range(len(timestamps)-1)]
                avg_iv = (sum(intervals) / len(intervals)) / SOFT_COORD_SEC  # normalize
            else:
                avg_iv = 0.5   # single buy → neutral

            fp[wallet] = FingerprintVector(
                avg_buy_size     = avg_size,
                slippage_proxy   = min(size_var, 1.0),
                swap_route_hash  = route_hash,
                avg_interval_sec = avg_iv,
            )
        return fp

    def _avg_pairwise_similarity(self, fingerprints: list[FingerprintVector]) -> float:
        """Mean cosine similarity across all wallet pairs."""
        if len(fingerprints) < 2:
            return 0.0
        sims: list[float] = []
        for i in range(len(fingerprints)):
            for j in range(i + 1, len(fingerprints)):
                sims.append(self._cosine(
                    fingerprints[i].to_list(),
                    fingerprints[j].to_list(),
                ))
        return sum(sims) / len(sims)

    def _cosine(self, a: list[float], b: list[float]) -> float:
        dot  = sum(x * y for x, y in zip(a, b))
        na   = math.sqrt(sum(x**2 for x in a))
        nb   = math.sqrt(sum(x**2 for x in b))
        if na == 0 or nb == 0:
            return 0.0
        return dot / (na * nb)

    def _variance(self, values: list[float]) -> float:
        if len(values) < 2:
            return 0.0
        mean = sum(values) / len(values)
        return sum((v - mean) ** 2 for v in values) / len(values)

    def _route_hash(self, program: str) -> float:
        """Map program name to a stable float 0–1."""
        programs = ["pump.fun", "raydium_amm", "jupiter_v6", "orca_whirlpool"]
        try:
            return programs.index(program) / len(programs)
        except ValueError:
            return 0.5   # unknown

    def _shared_funder_score(
        self,
        window:      list[WalletEdge],
        wallets:     list[str],
        funding_map: Optional[dict[str, str]] = None,
    ) -> float:
        """
        Fraction of wallets sharing a common funding source.

        Method 1 (preferred): use funding_map from helius_client.build_funding_map()
          — directly reads nativeTransfers to feePayer, high accuracy.
        Method 2 (fallback): infer from edges in the bundle window.
        """
        wallet_set = set(wallets)

        # Method 1: direct funding map
        if funding_map:
            funder_to_wallets: dict[str, set[str]] = defaultdict(set)
            for w in wallets:
                funder = funding_map.get(w)
                if funder and funder not in wallet_set:
                    funder_to_wallets[funder].add(w)
            shared: set[str] = set()
            for fdr, wset in funder_to_wallets.items():
                if len(wset) >= 2:
                    shared.update(wset)
            if wallets:
                score = len(shared) / len(wallets)
                if score > 0:
                    return score

        # Method 2: edge-based fallback
        funders: dict[str, set[str]] = defaultdict(set)
        for e in window:
            if e.to_wallet in wallet_set and e.from_wallet not in wallet_set:
                funders[e.to_wallet].add(e.from_wallet)

        if not funders:
            return 0.0

        funder_to_wallets2: dict[str, set[str]] = defaultdict(set)
        for wallet, fdr_set in funders.items():
            for fdr in fdr_set:
                funder_to_wallets2[fdr].add(wallet)

        shared2: set[str] = set()
        for fdr, wset in funder_to_wallets2.items():
            if len(wset) >= 2:
                shared2.update(wset)

        return len(shared2) / len(wallets) if wallets else 0.0

    def _dedup_events(self, events: list[BundleEvent]) -> list[BundleEvent]:
        """If two events share most wallets, keep the one with tighter window."""
        if not events:
            return events
        events.sort(key=lambda e: e.buy_window_sec)
        kept: list[BundleEvent] = []
        for ev in events:
            overlap = any(
                len(set(ev.wallets) & set(k.wallets)) >= 0.5 * len(ev.wallets)
                for k in kept
            )
            if not overlap:
                kept.append(ev)
        return kept
