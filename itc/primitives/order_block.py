from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, BosEvent, OrderBlock, OrderBlockStatus, Pivot
from itc.primitives.bos import find_bos
from itc.primitives.displacement import find_all_displacements


def find_order_block(
    candles: list[Candle],
    bias: Bias,
    highs: list[Pivot],
    lows: list[Pivot],
    displacement_lookback: int = 20,
    min_relative_strength: float = 1.5,
    min_body_ratio: float = 0.6,
    max_wick_ratio: float = 0.25,
    min_lookback: int = 3,
    require_confirmed: bool = True,
) -> OrderBlock | None:
    """
    Identifie le plus récent Order Block correspondant au biais donné.

    Règles V1 :
    1. Candidate OB (Règle Temporelle Pure) :
       Dernière bougie opposée précédant strictement le displacement.
       - Bullish : dernière bougie bearish (open > close).
       - Bearish : dernière bougie bullish (close > open).
    2. Displacement :
       Bougie impulsive dans la direction du biais (D > C).
    3. BOS :
       Consomme exclusivement find_bos() existant.
       Le BOS doit survenir à ou après le displacement (C < D <= B).
       Confirmation_time = BOS candle_time (T2).
    4. Invalidation :
       - Bullish : clôture sous OB.low (close < low).
       - Bearish : clôture au-dessus de OB.high (close > high).
       Une simple mèche n'invalide pas l'OB.
    """
    all_obs = find_all_order_blocks(
        candles=candles,
        bias=bias,
        highs=highs,
        lows=lows,
        displacement_lookback=displacement_lookback,
        min_relative_strength=min_relative_strength,
        min_body_ratio=min_body_ratio,
        max_wick_ratio=max_wick_ratio,
        min_lookback=min_lookback,
        require_confirmed=require_confirmed,
    )
    if not all_obs:
        return None
    return all_obs[-1]


def find_all_order_blocks(
    candles: list[Candle],
    bias: Bias,
    highs: list[Pivot],
    lows: list[Pivot],
    displacement_lookback: int = 20,
    min_relative_strength: float = 1.5,
    min_body_ratio: float = 0.6,
    max_wick_ratio: float = 0.25,
    min_lookback: int = 3,
    require_confirmed: bool = True,
) -> list[OrderBlock]:
    """
    Identifie tous les Order Blocks dans la série de bougies.
    """
    if not candles:
        return []

    displacements = find_all_displacements(
        candles=candles,
        min_body_ratio=min_body_ratio,
        max_wick_ratio=max_wick_ratio,
        lookback=displacement_lookback,
        min_relative_strength=min_relative_strength,
        min_lookback=min_lookback,
    )

    matching_disps = [d for d in displacements if d.direction == bias]
    if not matching_disps:
        return []

    order_blocks: list[OrderBlock] = []

    for disp in matching_disps:
        d_idx = disp.candle_index

        # Pivots de référence formés strictement avant le displacement (garantie causale sans lookahead)
        valid_highs = [h for h in highs if h.index < d_idx]
        valid_lows = [l for l in lows if l.index < d_idx]

        # Appel au BOS ITC existant
        bos = find_bos(candles, bias, valid_highs, valid_lows)


        # Règle Temporelle Pure : scanne en remontant depuis d_idx - 1
        cand_idx = None
        for i in range(d_idx - 1, -1, -1):
            c = candles[i]
            if bias == Bias.BULLISH or bias == "bullish":
                if c.open > c.close:  # Bearish candle
                    cand_idx = i
                    break
            else:
                if c.close > c.open:  # Bullish candle
                    cand_idx = i
                    break

        if cand_idx is None:
            # Aucune candidate opposée trouvée avant ce displacement
            continue

        cand_candle = candles[cand_idx]
        high_price = cand_candle.high
        low_price = cand_candle.low

        # Vérification de confirmation par BOS
        is_confirmed = (
            bos is not None
            and bos.direction == bias
            and cand_idx < d_idx <= bos.candle_index
        )

        if not is_confirmed:
            if not require_confirmed:
                order_blocks.append(
                    OrderBlock(
                        direction=bias,
                        status=OrderBlockStatus.CANDIDATE,
                        source_index=cand_idx,
                        source_time=cand_candle.time,
                        confirmation_index=None,
                        confirmation_time=None,
                        high=high_price,
                        low=low_price,
                        open_price=cand_candle.open,
                        close_price=cand_candle.close,
                        displacement=disp,
                        bos=None,
                    )
                )
            continue

        # L'OB est confirmé au timestamp du BOS
        status = OrderBlockStatus.CONFIRMED
        invalidation_index = None
        invalidation_time = None
        is_mitigated = False
        mitigation_index = None
        mitigation_time = None

        # Vérification du cycle de vie post-BOS
        for post_idx in range(bos.candle_index + 1, len(candles)):
            post_candle = candles[post_idx]

            # Invalidation par clôture au-delà de la zone
            if bias == Bias.BULLISH or bias == "bullish":
                if post_candle.close < low_price:
                    status = OrderBlockStatus.INVALIDATED
                    invalidation_index = post_idx
                    invalidation_time = post_candle.time
                    break
            else:
                if post_candle.close > high_price:
                    status = OrderBlockStatus.INVALIDATED
                    invalidation_index = post_idx
                    invalidation_time = post_candle.time
                    break

            # Mitigation : premier contact dans la zone post-BOS sans invalidation
            # Le statut structurel CONFIRMED est conservé.
            if not is_mitigated:
                if post_candle.low <= high_price and post_candle.high >= low_price:
                    is_mitigated = True
                    mitigation_index = post_idx
                    mitigation_time = post_candle.time

        order_blocks.append(
            OrderBlock(
                direction=bias,
                status=status,
                source_index=cand_idx,
                source_time=cand_candle.time,
                confirmation_index=bos.candle_index,
                confirmation_time=bos.candle_time,
                high=high_price,
                low=low_price,
                open_price=cand_candle.open,
                close_price=cand_candle.close,
                displacement=disp,
                bos=bos,
                is_mitigated=is_mitigated,
                invalidation_index=invalidation_index,
                invalidation_time=invalidation_time,
                mitigation_index=mitigation_index,
                mitigation_time=mitigation_time,
            )
        )

    return order_blocks
