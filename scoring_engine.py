"""
scoring_engine.py
Risk Scoring Engine.
Combines all signals into a single risk_score 0–100.

Formula:
  risk = bundle_score        * 0.35
       + funding_overlap     * 0.30
       + behavior_similarity * 0.25
       + supply_controlled   * 0.10
"""

from dataclasses import dataclass
from typing import Optional
import logging

from graph_builder import WalletCluster
from cluster_detector import BundleEvent

logger = logging.getLogger(__name__)

# ── Tier multipliers for bundle_score ────────────────────────────────────
TIER_SCORES = {
    "super_bundle": 1.0,
    "bundle":       0.75,
    "soft_coord":   0.45,
    "none":         0.0,
}


@dataclass
class RiskReport:
    wallet:           str
    token:            Optional[str]
    risk_score:       int
    risk_label:       str
    bundle_score:     float
    funding_overlap:  float
    behavior_sim:     float
    supply_pct:       float
    cluster_size:     int
    bundle_tier:      str
    buy_window_sec:   float
    signals:          list[str]
    wallet_type:      str = "unknown"    # from helius events classification

    def to_dict(self) -> dict:
        return {
            "wallet":          self.wallet,
            "token":           self.token,
            "risk_score":      self.risk_score,
            "risk_label":      self.risk_label,
            "wallet_type":     self.wallet_type,
            "cluster_size":    self.cluster_size,
            "bundle_tier":     self.bundle_tier,
            "buy_window_sec":  self.buy_window_sec,
            "funding_overlap": round(self.funding_overlap, 3),
            "behavior_sim":    round(self.behavior_sim, 3),
            "supply_pct":      round(self.supply_pct, 3),
            "signals":         self.signals,
        }


class ScoringEngine:
    """
    Compute risk score from cluster + bundle event data.

    Usage:
        engine = ScoringEngine()
        report = engine.score(
            wallet       = "...",
            cluster      = cluster_obj,
            bundle_event = event_obj,    # optional
            supply_pct   = 0.21,         # fraction of supply controlled
        )
    """

    def score(
        self,
        wallet: str,
        cluster: WalletCluster,
        bundle_event: Optional[BundleEvent] = None,
        supply_pct: float = 0.0,
        token: Optional[str] = None,
    ) -> RiskReport:

        # ── extract signals ───────────────────────────────────────────────
        funding_overlap = cluster.funding_overlap
        cluster_size    = len(cluster.wallets)

        if bundle_event:
            tier            = bundle_event.tier
            behavior_sim    = bundle_event.behavior_sim
            buy_window_sec  = bundle_event.buy_window_sec
            funder_score    = bundle_event.shared_funder_score
            b_score         = TIER_SCORES.get(tier, 0.0)
            # boost if same_operator detected via fingerprint or shared funder
            if bundle_event.same_operator:
                b_score = min(b_score * 1.15, 1.0)
        else:
            tier           = "none"
            behavior_sim   = 0.0
            buy_window_sec = 0.0
            funder_score   = 0.0
            b_score        = 0.0

        supply_signal = min(supply_pct, 1.0)

        # ── weighted formula — funder_score now part of funding_overlap signal ──
        effective_funding = max(funding_overlap, funder_score)
        raw = (
            b_score          * 0.35 +
            effective_funding * 0.30 +
            behavior_sim      * 0.25 +
            supply_signal     * 0.10
        )
        risk_score = min(round(raw * 100), 100)

        # ── label ─────────────────────────────────────────────────────────
        label = self._label(risk_score)

        # ── narrative signals ─────────────────────────────────────────────
        signals = self._build_signals(
            cluster_size, funding_overlap, tier,
            buy_window_sec, behavior_sim, supply_pct, bundle_event, funder_score,
        )

        report = RiskReport(
            wallet          = wallet,
            token           = token,
            risk_score      = risk_score,
            risk_label      = label,
            bundle_score    = round(b_score, 3),
            funding_overlap = funding_overlap,
            behavior_sim    = behavior_sim,
            supply_pct      = supply_pct,
            cluster_size    = cluster_size,
            bundle_tier     = tier,
            buy_window_sec  = buy_window_sec,
            signals         = signals,
        )

        logger.info(
            f"score({wallet[:8]}…): {risk_score}/100 [{label}] "
            f"tier={tier} cluster={cluster_size}"
        )
        return report

    # ── helpers ───────────────────────────────────────────────────────────

    def _label(self, score: int) -> str:
        if score >= 80: return "CRITICAL"
        if score >= 60: return "HIGH"
        if score >= 35: return "MEDIUM"
        return "LOW"

    def _build_signals(
        self,
        cluster_size:    int,
        funding_overlap: float,
        tier:            str,
        window_sec:      float,
        behavior_sim:    float,
        supply_pct:      float,
        bundle_event:    Optional[BundleEvent],
        funder_score:    float = 0.0,
    ) -> list[str]:
        signals: list[str] = []

        if cluster_size >= 10:
            signals.append(f"Large coordinated cluster: {cluster_size} wallets")
        elif cluster_size >= 5:
            signals.append(f"Cluster of {cluster_size} wallets detected")

        if funding_overlap >= 0.80:
            signals.append(f"Strong funding overlap: {funding_overlap:.0%} share common source")
        elif funding_overlap >= 0.50:
            signals.append(f"Moderate funding overlap: {funding_overlap:.0%}")

        if tier == "super_bundle":
            signals.append(f"SUPER BUNDLE: {window_sec:.1f}s buy window (<3s)")
        elif tier == "bundle":
            signals.append(f"Bundle detected: {window_sec:.1f}s buy window")
        elif tier == "soft_coord":
            signals.append(f"Soft coordination: {window_sec:.1f}s buy window")

        if behavior_sim >= 0.92:
            signals.append("Wallets show near-identical behavior fingerprint → likely same operator")
        elif behavior_sim >= 0.75:
            signals.append(f"High behavior similarity: {behavior_sim:.2f}")

        if funder_score >= 0.8:
            signals.append(f"Shared funder confirmed: {funder_score:.0%} of bundle wallets funded by same address")
        elif funder_score >= 0.5:
            signals.append(f"Partial shared funding: {funder_score:.0%} of wallets share a funder")

        if supply_pct >= 0.20:
            signals.append(f"High supply concentration: {supply_pct:.0%} controlled")
        elif supply_pct >= 0.10:
            signals.append(f"Noteworthy supply: {supply_pct:.0%} in cluster")

        if bundle_event and bundle_event.same_operator:
            signals.append("Same-operator fingerprint: buy size, slippage, route match")

        return signals
