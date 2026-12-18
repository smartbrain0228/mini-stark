"""
itc/primitives/alignment.py

Primitive pure ITC d'évaluation de l'alignement directionnel macro Spot/Futures.
"""
from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, DirectionalAlignmentResult
from itc.primitives.pivots import find_pivots
from itc.primitives.structure import determine_bias


def evaluate_directional_alignment(
    spot_candles: list[Candle],
    futures_candles: list[Candle],
    window: int = 2,
) -> DirectionalAlignmentResult:
    """
    Évalue l'alignement directionnel macro entre le marché Spot et le marché Futures.

    Contrat strict :
    - Pureté : aucune I/O, aucune mutation des séries en entrée, aucun état global.
    - Causalité temporelle : utilise uniquement les bougies closes fournies.
    - Déterminisme : le même jeu de données produit toujours le même résultat.
    - Sécurité défensive : séries vides, non ordonnées ou désynchronisées rejetées sans exception.

    Matrice de décision :
        BULLISH / BULLISH -> is_aligned=True, aligned_bias=BULLISH
        BEARISH / BEARISH -> is_aligned=True, aligned_bias=BEARISH
        Tout autre cas (conflit, neutre, données insuffisantes) -> is_aligned=False, aligned_bias=NEUTRAL
    """
    # 1. Présence minimale des séries
    if not spot_candles or not futures_candles:
        return DirectionalAlignmentResult(
            is_aligned=False,
            aligned_bias=Bias.NEUTRAL,
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
            reason="Données de marché insuffisantes : au moins une série est vide.",
            spot_highs=(),
            spot_lows=(),
            futures_highs=(),
            futures_lows=(),
        )

    # 2. Taille minimale requise pour détecter des pivots (au moins 2 * window + 1)
    min_candles = (window * 2) + 1
    if len(spot_candles) < min_candles or len(futures_candles) < min_candles:
        return DirectionalAlignmentResult(
            is_aligned=False,
            aligned_bias=Bias.NEUTRAL,
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
            reason=f"Nombre de bougies insuffisant (< {min_candles}) pour la détection des pivots.",
            spot_highs=(),
            spot_lows=(),
            futures_highs=(),
            futures_lows=(),
        )

    # 3. Synchronisation temporelle Spot / Futures
    # Détection de l'intervalle nominal (timeframe) à partir des dernières bougies
    spot_interval = abs(spot_candles[-1].time - spot_candles[-2].time) if len(spot_candles) >= 2 else 0
    fut_interval = abs(futures_candles[-1].time - futures_candles[-2].time) if len(futures_candles) >= 2 else 0

    # Vérification de compatibilité de timeframe (facteur < 2 si intervalles positifs)
    if spot_interval > 0 and fut_interval > 0:
        ratio = max(spot_interval, fut_interval) / min(spot_interval, fut_interval)
        if ratio >= 2.0:
            return DirectionalAlignmentResult(
                is_aligned=False,
                aligned_bias=Bias.NEUTRAL,
                spot_bias=Bias.NEUTRAL,
                futures_bias=Bias.NEUTRAL,
                reason=f"Timeframes incompatibles entre Spot ({spot_interval}ms) et Futures ({fut_interval}ms).",
                spot_highs=(),
                spot_lows=(),
                futures_highs=(),
                futures_lows=(),
            )

    # Chevauchement temporel obligatoire (non disjoint)
    if (
        spot_candles[-1].time < futures_candles[0].time
        or futures_candles[-1].time < spot_candles[0].time
    ):
        return DirectionalAlignmentResult(
            is_aligned=False,
            aligned_bias=Bias.NEUTRAL,
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
            reason="Séries temporelles disjointes entre Spot et Futures.",
            spot_highs=(),
            spot_lows=(),
            futures_highs=(),
            futures_lows=(),
        )

    # Décalage temporel des dernières bougies (tolérance max : 1 bar interval)
    max_step = max(spot_interval, fut_interval)
    time_skew = abs(spot_candles[-1].time - futures_candles[-1].time)
    if max_step > 0 and time_skew > max_step:
        return DirectionalAlignmentResult(
            is_aligned=False,
            aligned_bias=Bias.NEUTRAL,
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
            reason=f"Désynchronisation temporelle Spot/Futures (décalage de {time_skew}ms > {max_step}ms).",
            spot_highs=(),
            spot_lows=(),
            futures_highs=(),
            futures_lows=(),
        )

    # 5. Détection des pivots par la primitive ITC pure
    spot_highs, spot_lows = find_pivots(spot_candles, window=window)
    fut_highs, fut_lows = find_pivots(futures_candles, window=window)

    # 6. Détermination du biais HTF
    spot_bias, spot_meta = determine_bias(spot_highs, spot_lows)
    fut_bias, fut_meta = determine_bias(fut_highs, fut_lows)

    spot_highs_tuple = tuple(spot_highs)
    spot_lows_tuple = tuple(spot_lows)
    fut_highs_tuple = tuple(fut_highs)
    fut_lows_tuple = tuple(fut_lows)

    # 7. Validation de l'alignement directionnel
    if spot_bias == Bias.BULLISH and fut_bias == Bias.BULLISH:
        return DirectionalAlignmentResult(
            is_aligned=True,
            aligned_bias=Bias.BULLISH,
            spot_bias=spot_bias,
            futures_bias=fut_bias,
            reason="Spot et Futures alignés haussiers (BULLISH).",
            spot_highs=spot_highs_tuple,
            spot_lows=spot_lows_tuple,
            futures_highs=fut_highs_tuple,
            futures_lows=fut_lows_tuple,
        )

    if spot_bias == Bias.BEARISH and fut_bias == Bias.BEARISH:
        return DirectionalAlignmentResult(
            is_aligned=True,
            aligned_bias=Bias.BEARISH,
            spot_bias=spot_bias,
            futures_bias=fut_bias,
            reason="Spot et Futures alignés baissiers (BEARISH).",
            spot_highs=spot_highs_tuple,
            spot_lows=spot_lows_tuple,
            futures_highs=fut_highs_tuple,
            futures_lows=fut_lows_tuple,
        )

    # Cas de rejet : désalignement ou neutre
    if spot_bias != fut_bias:
        if spot_bias == Bias.NEUTRAL:
            reason = f"Biais Spot neutre ({spot_meta.get('reason', 'pivots insuffisants')}), Futures {fut_bias.value}."
        elif fut_bias == Bias.NEUTRAL:
            reason = f"Biais Futures neutre ({fut_meta.get('reason', 'pivots insuffisants')}), Spot {spot_bias.value}."
        else:
            reason = f"Désalignement directionnel : Spot {spot_bias.value} vs Futures {fut_bias.value}."
    else:
        reason = "Biais Spot et Futures tous deux neutres (aucun consensus directionnel)."

    return DirectionalAlignmentResult(
        is_aligned=False,
        aligned_bias=Bias.NEUTRAL,
        spot_bias=spot_bias,
        futures_bias=fut_bias,
        reason=reason,
        spot_highs=spot_highs_tuple,
        spot_lows=spot_lows_tuple,
        futures_highs=fut_highs_tuple,
        futures_lows=fut_lows_tuple,
    )
