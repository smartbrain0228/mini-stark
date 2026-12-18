from __future__ import annotations

from dataclasses import dataclass

from config.trading_mode import TradingEnvironment


@dataclass(slots=True, frozen=True)
class Slot:
    """
    Représente une configuration
    indépendante du bot.

    Chaque slot possède son propre :

    - mode de trading ;
    - stratégie ;
    - gestion du risque ;
    - état d'exécution.

    Un slot est identifié de manière
    unique dans tout le bot.
    """

    slot_id: str

    trading_mode: TradingEnvironment
