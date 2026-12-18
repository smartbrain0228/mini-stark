"""
reports/session_statistics.py

Statistiques d'une session de trading.

Une instance = une session
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class SessionStatistics:
    # =====================================================
    # IDENTIFICATION
    # =====================================================

    session_id: str

    asset: str
    strategy: str
    mode: str  # DEMO | LIVE

    # =====================================================
    # CONFIGURATION
    # =====================================================

    initial_capital: float

    max_risk_percent: float
    max_leverage: int

    target_trades: int

    # =====================================================
    # HISTORIQUE
    # =====================================================

    trades: list[dict] = field(default_factory=list)

    # =====================================================
    # ACTIONS
    # =====================================================

    def add_trade(self, trade: dict) -> None:
        """
        Exemple de trade :

        {
            "pnl": 12.5,
            "is_win": True
        }
        """
        self.trades.append(trade)

    def clear(self) -> None:
        self.trades.clear()

    # =====================================================
    # STATISTIQUES
    # =====================================================

    @property
    def completed_trades(self) -> int:
        return len(self.trades)

    @property
    def winning_trades(self) -> int:
        return sum(
            trade.get("is_win", False)
            for trade in self.trades
        )

    @property
    def losing_trades(self) -> int:
        return self.completed_trades - self.winning_trades

    @property
    def total_pnl(self) -> float:
        return sum(
            trade.get("pnl", 0.0)
            for trade in self.trades
        )

    @property
    def current_capital(self) -> float:
        return self.initial_capital + self.total_pnl

    @property
    def pnl_percent(self) -> float:

        if self.initial_capital <= 0:
            return 0.0

        return (
            self.total_pnl /
            self.initial_capital
        ) * 100

    @property
    def win_rate(self) -> float:

        if self.completed_trades == 0:
            return 0.0

        return (
            self.winning_trades /
            self.completed_trades
        ) * 100

    @property
    def progress(self) -> str:
        return (
            f"{self.completed_trades}/"
            f"{self.target_trades}"
        )

    # =====================================================
    # EXPORT
    # =====================================================

    def to_dict(self) -> dict:

        return {
            "session_id": self.session_id,
            "asset": self.asset,
            "strategy": self.strategy,
            "mode": self.mode,

            "initial_capital": self.initial_capital,
            "current_capital": self.current_capital,

            "max_risk_percent": self.max_risk_percent,
            "max_leverage": self.max_leverage,

            "target_trades": self.target_trades,
            "completed_trades": self.completed_trades,
            "progress": self.progress,

            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,

            "total_pnl": self.total_pnl,
            "pnl_percent": self.pnl_percent,

            "win_rate": self.win_rate,
        }