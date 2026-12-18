"""
reports/session_report.py

Construit le rapport Telegram d'une session.
"""

from __future__ import annotations

from .session_statistics import SessionStatistics


class SessionReport:

    def __init__(self, statistics: SessionStatistics):
        self.statistics = statistics

    def build(self) -> str:

        data = self.statistics.to_dict()

        return (
            "📊 SESSION REPORT\n\n"

            f"📈 Strategy : {data['strategy']}\n"
            f"💱 Asset : {data['asset']}\n"
            f"🛰 Mode : {data['mode']}\n\n"

            f"💰 Initial Capital : {data['initial_capital']:.2f} USDT\n"
            f"💵 Current Capital : {data['current_capital']:.2f} USDT\n\n"

            f"⚠ Max Risk : {data['max_risk_percent']}%\n"
            f"🚀 Max Leverage : x{data['max_leverage']}\n\n"

            f"🎯 Progress : {data['progress']}\n"
            f"✅ Wins : {data['winning_trades']}\n"
            f"❌ Losses : {data['losing_trades']}\n"
            f"🏆 Win Rate : {data['win_rate']:.2f}%\n\n"

            f"📈 PnL : {data['total_pnl']:.2f} USDT\n"
            f"📊 ROI : {data['pnl_percent']:.2f}%"
        )