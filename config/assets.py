"""
config/assets.py

Configuration officielle des actifs Binance pris en charge par le bot.

Ce module est l'unique source de vérité concernant les actifs tradables.
Tous les autres modules (market, strategy, execution, telegram...) doivent
utiliser exclusivement ce fichier.

Exchange : Binance
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class Asset:
    """Représente un actif tradable."""

    id: int
    symbol: str
    base: str
    quote: str
    enabled: bool = True


ASSETS: Final[tuple[Asset, ...]] = (
    Asset(1, "BTCUSDT", "BTC", "USDT"),
    Asset(2, "ETHUSDT", "ETH", "USDT"),
    Asset(3, "BNBUSDT", "BNB", "USDT"),
    Asset(4, "SOLUSDT", "SOL", "USDT"),
    Asset(5, "XRPUSDT", "XRP", "USDT"),
    Asset(6, "DOGEUSDT", "DOGE", "USDT"),
    Asset(7, "ADAUSDT", "ADA", "USDT"),
    Asset(8, "LINKUSDT", "LINK", "USDT"),
    Asset(9, "AVAXUSDT", "AVAX", "USDT"),
    Asset(10, "SUIUSDT", "SUI", "USDT"),
)


ASSET_MAP: Final[dict[str, Asset]] = {
    asset.symbol: asset for asset in ASSETS
}


def get_all_assets() -> tuple[Asset, ...]:
    """Retourne tous les actifs dans leur ordre officiel."""
    return ASSETS


def get_asset(symbol: str) -> Asset:
    """
    Retourne un actif à partir de son symbole.

    Raises:
        KeyError: si le symbole n'existe pas.
    """
    return ASSET_MAP[symbol]


def is_supported(symbol: str) -> bool:
    """Vérifie si un symbole est supporté."""
    return symbol in ASSET_MAP


def enabled_assets() -> tuple[Asset, ...]:
    """Retourne uniquement les actifs activés."""
    return tuple(asset for asset in ASSETS if asset.enabled)