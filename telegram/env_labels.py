"""Helper unique de présentation des environnements TradingEnvironment dans Telegram."""

from __future__ import annotations

from config.trading_mode import TradingEnvironment


def format_environment_label(environment: TradingEnvironment) -> str:
    """Retourne le libellé complet exact pour un TradingEnvironment (aucun fallback binaire)."""
    if environment is TradingEnvironment.PAPER:
        return "📝 PAPER (Virtuel)"
    if environment is TradingEnvironment.DEMO:
        return "🧪 OKX DEMO (Testnet)"
    if environment is TradingEnvironment.LIVE:
        return "🔴 LIVE (Verrouillé)"
    raise ValueError(f"Environnement non pris en charge : {environment!r}")


def format_environment_short(environment: TradingEnvironment) -> str:
    """Retourne le libellé court exact pour un TradingEnvironment (aucun fallback binaire)."""
    if environment is TradingEnvironment.PAPER:
        return "📝 PAPER"
    if environment is TradingEnvironment.DEMO:
        return "🧪 OKX DEMO"
    if environment is TradingEnvironment.LIVE:
        return "🔴 LIVE"
    raise ValueError(f"Environnement non pris en charge : {environment!r}")


def format_environment_badge(environment: TradingEnvironment) -> str:
    """Retourne l'icône exacte pour un TradingEnvironment (aucun fallback binaire)."""
    if environment is TradingEnvironment.PAPER:
        return "📝"
    if environment is TradingEnvironment.DEMO:
        return "🧪"
    if environment is TradingEnvironment.LIVE:
        return "🔴"
    raise ValueError(f"Environnement non pris en charge : {environment!r}")
