"""
ai_reporter.py
Claude integration for wallet network analysis.

- Claude Haiku  → fast bulk classification
- Claude Sonnet → rich narrative report (only when risk_score > 60)
"""

import os
import json
import logging
from typing import Optional

import requests

from scoring_engine import RiskReport

logger = logging.getLogger(__name__)

ANTHROPIC_API    = "https://api.anthropic.com/v1/messages"
HAIKU_MODEL      = "claude-haiku-4-5-20251001"
SONNET_MODEL     = "claude-sonnet-4-6"
SONNET_THRESHOLD = 60     # only call Sonnet if risk_score >= this


class AIReporter:
    """
    Usage:
        reporter = AIReporter()

        # Quick classification (cheap)
        label = reporter.classify(report)

        # Full narrative (Sonnet, only if high risk)
        narrative = reporter.generate_report(report)
    """

    def __init__(self, api_key: str | None = None):
        self.api_key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not self.api_key:
            raise ValueError("ANTHROPIC_API_KEY not set")
        self.headers = {
            "x-api-key":         self.api_key,
            "anthropic-version": "2023-06-01",
            "content-type":      "application/json",
        }

    # ── public ────────────────────────────────────────────────────────────

    def classify(self, report: RiskReport) -> dict:
        """
        Haiku: classify cluster data, return structured label + confidence.
        Fast and cheap — run on every scan.
        """
        prompt = self._haiku_prompt(report)
        raw    = self._call(HAIKU_MODEL, prompt, max_tokens=256)
        return self._parse_json(raw, fallback={
            "classification": report.risk_label,
            "confidence":     0.5,
            "flags":          report.signals,
        })

    def generate_report(self, report: RiskReport) -> Optional[str]:
        """
        Sonnet: generate full narrative report.
        Only called if risk_score >= SONNET_THRESHOLD.
        Returns markdown string or None if skipped.
        """
        if report.risk_score < SONNET_THRESHOLD:
            logger.debug(
                f"Skipping Sonnet: score {report.risk_score} < {SONNET_THRESHOLD}"
            )
            return None

        prompt = self._sonnet_prompt(report)
        return self._call(SONNET_MODEL, prompt, max_tokens=800)

    # ── prompts ───────────────────────────────────────────────────────────

    def _haiku_prompt(self, r: RiskReport) -> str:
        wallet_type = getattr(r, "wallet_type", "unknown")
        return f"""You are a Solana on-chain security analyst.

Analyze this wallet cluster data and return ONLY a JSON object — no markdown, no explanation.

Data:
- wallet_type:      {wallet_type}
- cluster_size:     {r.cluster_size}
- bundle_tier:      {r.bundle_tier}
- buy_window_sec:   {r.buy_window_sec}
- funding_overlap:  {r.funding_overlap:.2f}
- behavior_sim:     {r.behavior_sim:.2f}
- supply_pct:       {r.supply_pct:.2f}
- risk_score:       {r.risk_score}
- signals:          {r.signals}

Return JSON:
{{
  "classification": "CLEAN|SUSPICIOUS|COORDINATED_BUNDLE|INSIDER_FARM",
  "confidence": 0.0-1.0,
  "primary_threat": "one sentence",
  "flags": ["flag1", "flag2"]
}}"""

    def _sonnet_prompt(self, r: RiskReport) -> str:
        signals_txt = "\n".join(f"- {s}" for s in r.signals)
        return f"""You are a senior Solana on-chain security researcher.

Write a concise but authoritative risk report for this wallet cluster.
Use plain English. Be direct. Do not use bullet points.

=== Cluster Data ===
Wallet (seed):      {r.wallet}
Token:              {r.token or 'N/A'}
Risk score:         {r.risk_score}/100 [{r.risk_label}]
Cluster size:       {r.cluster_size} wallets
Bundle tier:        {r.bundle_tier}
Buy window:         {r.buy_window_sec:.1f} seconds
Funding overlap:    {r.funding_overlap:.0%}
Behavior similarity:{r.behavior_sim:.2f}
Supply controlled:  {r.supply_pct:.0%}

Detected signals:
{signals_txt}
===================

Write 3–4 sentences covering:
1. What this cluster likely represents
2. The most concerning signal and why
3. Risk assessment for a trader considering buying this token
End with: "Risk score: {r.risk_score}/100"
"""

    # ── internal ──────────────────────────────────────────────────────────

    def _call(self, model: str, prompt: str, max_tokens: int = 512) -> str:
        payload = {
            "model":      model,
            "max_tokens": max_tokens,
            "messages":   [{"role": "user", "content": prompt}],
        }
        try:
            r = requests.post(ANTHROPIC_API, headers=self.headers, json=payload, timeout=30)
            r.raise_for_status()
            data = r.json()
            return data["content"][0]["text"].strip()
        except Exception as e:
            logger.error(f"Claude API call failed ({model}): {e}")
            return ""

    def _parse_json(self, raw: str, fallback: dict) -> dict:
        try:
            clean = raw.strip().lstrip("```json").rstrip("```").strip()
            return json.loads(clean)
        except Exception:
            logger.warning("Failed to parse Haiku JSON, returning fallback")
            return fallback
