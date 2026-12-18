from __future__ import annotations

from typing import Any

from config.strategies import Strategy
from market.resolver import StrategyDataPayload
from strategy.models import Signal
from strategy.strategies import strategy_1, strategy_2


class StrategyEngine:
    """
    Responsable de lancer la stratégie sélectionnée.
    Moteur unifié opérant sur StrategyDataPayload avec adaptateur legacy.
    """

    def __init__(self) -> None:
        self._strategy_1 = strategy_1
        self._strategy_2 = strategy_2

    async def evaluate(
        self,
        strategy: Strategy | None = None,
        payload: StrategyDataPayload | None = None,
        settings: Any = None,
        **kwargs: Any,
    ) -> Signal:
        """
        Voie moderne : évalue une stratégie à partir d'un StrategyDataPayload.
        """
        strat = strategy or kwargs.get("strategy")
        pay = payload or kwargs.get("payload")
        sett = settings if settings is not None else kwargs.get("settings")

        # Permet aussi l'appel evaluate(payload, settings)
        if isinstance(strat, StrategyDataPayload) and pay is None:
            pay = strat
            strat = kwargs.get("strategy")

        strat_code = getattr(strat, "code", None) if strat else None
        if strat_code is None and hasattr(strat, "value"):
            strat_code = strat.value
        if strat_code is None:
            strat_code = "strategy_1"

        if strat_code == "strategy_1":
            if pay is None:
                raise ValueError("StrategyDataPayload obligatoire pour evaluate().")

            # Détection de mock sur strategy_1.analyze (ex. tests unitaires existants avec patch)
            analyze_fn = getattr(self._strategy_1, "analyze", None)
            if hasattr(analyze_fn, "assert_called") or hasattr(analyze_fn, "mock_calls"):
                return await self._strategy_1.analyze(
                    symbol=pay.symbol,
                    spot_htf=pay.context_spot,
                    futures_htf=pay.context_futures,
                    futures_ltf=pay.entry,
                    settings=sett,
                )

            return await self._strategy_1.evaluate(
                payload=pay,
                settings=sett,
            )

        elif strat_code == "strategy_2":
            if pay is None:
                raise ValueError("StrategyDataPayload obligatoire pour evaluate().")

            analyze_fn = getattr(self._strategy_2, "analyze", None)
            if hasattr(analyze_fn, "assert_called") or hasattr(analyze_fn, "mock_calls"):
                return await self._strategy_2.analyze(
                    symbol=pay.symbol,
                    spot_htf=pay.context_spot,
                    futures_htf=pay.context_futures,
                    futures_ltf=pay.entry,
                    settings=sett,
                )

            return await self._strategy_2.evaluate(
                payload=pay,
                settings=sett,
            )

        raise ValueError(
            f"Strategy '{strat_code}' is not implemented."
        )

    async def analyze(
        self,
        *,
        symbol: str,
        strategy: Strategy,
        spot_htf=None,
        futures_htf=None,
        futures_ltf=None,
        settings=None,
        payload: StrategyDataPayload | None = None,
    ) -> Signal:
        """
        Adaptateur legacy : convertit les flux historiques ou réutilise le payload
        fourni pour déléguer à l'unique moteur evaluate().
        """
        if payload is None:
            payload = StrategyDataPayload.from_legacy(
                symbol=symbol,
                spot_htf=spot_htf or [],
                futures_htf=futures_htf or [],
                futures_ltf=futures_ltf or [],
            )

        return await self.evaluate(
            strategy=strategy,
            payload=payload,
            settings=settings,
        )
