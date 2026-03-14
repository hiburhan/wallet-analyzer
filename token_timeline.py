"""
token_timeline.py
Reconstruct a token's launch timeline from edge data.

Output:
  0s    dev wallet buy       (1 wallet)
  1.2s  12-wallet bundle     (super_bundle)
  10s   liquidity add        (Raydium)
  45s   retail entry begins  (23 wallets)
  ...
"""

from dataclasses import dataclass
from typing import Optional
import logging

from tx_parser import WalletEdge

logger = logging.getLogger(__name__)

# Programs that signal liquidity events
LIQUIDITY_PROGRAMS = {"raydium_amm", "orca_whirlpool"}
LAUNCH_PROGRAMS    = {"pump.fun"}


@dataclass
class TimelineEvent:
    offset_sec:  float          # seconds after first event
    abs_ts:      int            # unix timestamp
    label:       str            # human-readable description
    event_type:  str            # dev_buy | bundle | liquidity | retail | single_buy
    wallets:     list[str]
    token:       str
    details:     Optional[str] = None


class TokenTimeline:
    """
    Build a chronological timeline of events for a token launch.

    Usage:
        tl     = TokenTimeline()
        events = tl.build(edges, token_mint)
        tl.print(events)
    """

    def build(
        self,
        edges:       list[WalletEdge],
        token_mint:  str,
        bundle_window_sec: float = 10.0,
    ) -> list[TimelineEvent]:
        """
        Build timeline from edges filtered to token_mint.
        Returns events sorted by timestamp.
        """
        buys = [e for e in edges if e.token == token_mint and e.amount > 0]
        if not buys:
            return []

        buys.sort(key=lambda e: e.timestamp)
        t0 = buys[0].timestamp
        events: list[TimelineEvent] = []

        i = 0
        while i < len(buys):
            e = buys[i]
            offset = e.timestamp - t0

            # ── Liquidity add detection ──────────────────────────────────
            if e.program in LIQUIDITY_PROGRAMS and e.tx_type in ("ADD_LIQUIDITY", "UNKNOWN"):
                events.append(TimelineEvent(
                    offset_sec = offset,
                    abs_ts     = e.timestamp,
                    label      = f"Liquidity add ({e.program})",
                    event_type = "liquidity",
                    wallets    = [e.from_wallet],
                    token      = token_mint,
                    details    = f"{e.amount:.2f} {e.token_symbol}",
                ))
                i += 1
                continue

            # ── Bundle window: collect wallets buying within window_sec ──
            window = [e]
            j = i + 1
            while j < len(buys) and (buys[j].timestamp - e.timestamp) <= bundle_window_sec:
                window.append(buys[j])
                j += 1

            unique_wallets = list({w.from_wallet for w in window})

            if len(unique_wallets) >= 3:
                # Classify bundle tier
                span = window[-1].timestamp - window[0].timestamp
                if span <= 3:
                    tier = "super_bundle"
                elif span <= 10:
                    tier = "bundle"
                else:
                    tier = "soft_coord"

                label = f"{len(unique_wallets)}-wallet {tier.replace('_', ' ')}"
                events.append(TimelineEvent(
                    offset_sec = offset,
                    abs_ts     = e.timestamp,
                    label      = label,
                    event_type = "bundle",
                    wallets    = unique_wallets,
                    token      = token_mint,
                    details    = f"{span:.1f}s window",
                ))
                i = j
                continue

            # ── Dev wallet (very first buyer) ────────────────────────────
            if i == 0 or (offset <= 5 and e.program in LAUNCH_PROGRAMS):
                events.append(TimelineEvent(
                    offset_sec = offset,
                    abs_ts     = e.timestamp,
                    label      = "Dev wallet buy",
                    event_type = "dev_buy",
                    wallets    = [e.from_wallet],
                    token      = token_mint,
                    details    = f"{e.amount:.2f} {e.token_symbol}",
                ))
                i += 1
                continue

            # ── Retail: group single buyers within 30s as "retail entry" ─
            retail = [e]
            j = i + 1
            while j < len(buys) and (buys[j].timestamp - e.timestamp) <= 30:
                retail.append(buys[j])
                j += 1

            if len(retail) >= 5:
                retail_wallets = list({r.from_wallet for r in retail})
                events.append(TimelineEvent(
                    offset_sec = offset,
                    abs_ts     = e.timestamp,
                    label      = f"Retail entry begins ({len(retail_wallets)} wallets)",
                    event_type = "retail",
                    wallets    = retail_wallets,
                    token      = token_mint,
                ))
                i = j
            else:
                events.append(TimelineEvent(
                    offset_sec = offset,
                    abs_ts     = e.timestamp,
                    label      = f"Single buy",
                    event_type = "single_buy",
                    wallets    = [e.from_wallet],
                    token      = token_mint,
                    details    = f"{e.amount:.2f} {e.token_symbol}",
                ))
                i += 1

        logger.info(f"Timeline for {token_mint[:8]}…: {len(events)} events")
        return events

    def format_table(self, events: list[TimelineEvent]) -> list[str]:
        """
        Format timeline as aligned table rows for CLI output.
        Returns list of strings, one per event.
        """
        if not events:
            return ["  (no events)"]

        rows: list[str] = []
        for ev in events:
            ts_str = self._fmt_offset(ev.offset_sec)
            detail = f"  {ev.details}" if ev.details else ""
            rows.append(f"  {ts_str:<8}  {ev.label}{detail}")
        return rows

    def _fmt_offset(self, sec: float) -> str:
        if sec < 60:
            return f"{sec:.0f}s"
        elif sec < 3600:
            return f"{sec/60:.1f}m"
        else:
            return f"{sec/3600:.1f}h"
