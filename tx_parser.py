"""
tx_parser.py
Normalize Helius enhanced transactions into WalletEdge objects.
Handles: SOL transfers, SPL token transfers, swap routes.
"""

from dataclasses import dataclass, asdict
from typing import Optional
import logging

logger = logging.getLogger(__name__)

LAMPORTS_PER_SOL = 1_000_000_000

# Known program IDs for context tagging
PROGRAM_LABELS = {
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P": "pump.fun",
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": "raydium_amm",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4": "jupiter_v6",
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc": "orca_whirlpool",
}


@dataclass
class WalletEdge:
    """Single directed transfer between two wallets — the atomic graph unit."""
    from_wallet:  str
    to_wallet:    str
    token:        str           # "SOL" or mint address
    token_symbol: str           # human label if known
    amount:       float
    usd_value:    Optional[float]
    timestamp:    int           # unix seconds
    signature:    str
    tx_type:      str           # TRANSFER | SWAP | UNKNOWN
    program:      str           # pump.fun | raydium_amm | etc.

    def to_dict(self) -> dict:
        return asdict(self)


class TxParser:
    """
    Parse a list of Helius enhanced transactions into WalletEdge records.

    Usage:
        parser = TxParser()
        edges  = parser.parse_many(enhanced_txs)
    """

    def __init__(self):
        self._seen_signatures: set[str] = set()   # global dedup across all parse_many calls

    def parse_many(self, transactions: list[dict]) -> list[WalletEdge]:
        edges: list[WalletEdge] = []
        for tx in transactions:
            sig = tx.get("signature", "")
            if sig and sig in self._seen_signatures:
                logger.debug(f"Skipping duplicate TX {sig[:12]}")
                continue
            if sig:
                self._seen_signatures.add(sig)
            try:
                edges.extend(self._parse_tx(tx))
            except Exception as e:
                logger.debug(f"Skip TX {sig[:12]}: {e}")
        logger.info(f"Parsed {len(edges)} edges from {len(transactions)} transactions "
                    f"({len(self._seen_signatures)} unique sigs seen total)")
        return edges

    # ── internal ──────────────────────────────────────────────────────────

    def _parse_tx(self, tx: dict) -> list[WalletEdge]:
        edges: list[WalletEdge] = []
        sig       = tx.get("signature", "")
        timestamp = tx.get("timestamp", 0)
        tx_type   = tx.get("type", "UNKNOWN")
        program   = self._detect_program(tx)

        # 1. Native SOL transfers
        for t in tx.get("nativeTransfers", []) or []:
            amount_sol = t.get("amount", 0) / LAMPORTS_PER_SOL
            if amount_sol < 0.001:          # dust filter
                continue
            edges.append(WalletEdge(
                from_wallet  = t["fromUserAccount"],
                to_wallet    = t["toUserAccount"],
                token        = "SOL",
                token_symbol = "SOL",
                amount       = round(amount_sol, 6),
                usd_value    = None,
                timestamp    = timestamp,
                signature    = sig,
                tx_type      = tx_type,
                program      = program,
            ))

        # 2. SPL token transfers
        for t in tx.get("tokenTransfers", []) or []:
            amount = float(t.get("tokenAmount", 0))
            if amount <= 0:
                continue
            mint   = t.get("mint", "")
            symbol = t.get("tokenSymbol") or mint[:8]
            edges.append(WalletEdge(
                from_wallet  = t.get("fromUserAccount", ""),
                to_wallet    = t.get("toUserAccount", ""),
                token        = mint,
                token_symbol = symbol,
                amount       = amount,
                usd_value    = None,
                timestamp    = timestamp,
                signature    = sig,
                tx_type      = tx_type,
                program      = program,
            ))

        # 3. Swap route — link fee payer → output recipient via token
        if tx_type == "SWAP":
            swap_edges = self._parse_swap(tx, sig, timestamp, program)
            edges.extend(swap_edges)

        # deduplicate (same sig + same from/to/token can appear in both native + token lists)
        seen = set()
        unique: list[WalletEdge] = []
        for e in edges:
            key = (e.signature, e.from_wallet, e.to_wallet, e.token, e.amount)
            if key not in seen:
                seen.add(key)
                unique.append(e)

        return unique

    def _parse_swap(self, tx: dict, sig: str, timestamp: int, program: str) -> list[WalletEdge]:
        """
        For SWAP transactions, create a single logical edge:
        fee_payer → output_account via output_token.
        This captures "who bought what" without duplicating transfer edges.
        """
        edges: list[WalletEdge] = []
        fee_payer = tx.get("feePayer", "")
        transfers = tx.get("tokenTransfers", []) or []

        # find largest outbound SPL transfer (the "received" token)
        outbound = [t for t in transfers if t.get("toUserAccount") == fee_payer]
        if not outbound:
            return edges

        best = max(outbound, key=lambda t: float(t.get("tokenAmount", 0)))
        mint   = best.get("mint", "")
        symbol = best.get("tokenSymbol") or mint[:8]
        amount = float(best.get("tokenAmount", 0))
        if amount <= 0:
            return edges

        edges.append(WalletEdge(
            from_wallet  = fee_payer,
            to_wallet    = best.get("fromUserAccount", ""),
            token        = mint,
            token_symbol = symbol,
            amount       = amount,
            usd_value    = None,
            timestamp    = timestamp,
            signature    = sig,
            tx_type      = "SWAP",
            program      = program,
        ))
        return edges

    def _detect_program(self, tx: dict) -> str:
        instructions = tx.get("instructions", []) or []
        for ix in instructions:
            pid = ix.get("programId", "")
            if pid in PROGRAM_LABELS:
                return PROGRAM_LABELS[pid]
        # fallback: check source field
        source = tx.get("source", "")
        return source.lower() if source else "unknown"
