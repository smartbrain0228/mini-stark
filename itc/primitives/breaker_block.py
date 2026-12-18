from __future__ import annotations

from market.candles import Candle
from itc.models import (
    Bias,
    BreakerBlock,
    BreakerBlockStatus,
    OrderBlock,
    OrderBlockStatus,
    Pivot,
)
from itc.primitives.bos import find_bos


def find_breaker_block(
    candles: list[Candle],
    source_ob: OrderBlock,
    highs: list[Pivot],
    lows: list[Pivot],
) -> BreakerBlock | None:
    """
    Identifie si un Order Block confirmé qui échoue (invalidation par clôture)
    devient un Breaker Block actif suite à une cassure structurelle opposée (BOS).

    Règles V1 :
    1. OB source préalablement confirmé (source_ob.confirmation_index is not None).
    2. Échec / invalidation de l'OB source par clôture :
       - Bullish OB : clôture sous OB.low (close < low).
       - Bearish OB : clôture au-dessus de OB.high (close > high).
       Une simple mèche ne suffit pas.
    3. BOS opposé :
       - Pour un Bullish OB -> recherche d'un BOS Bearish via find_bos().
       - Pour un Bearish OB -> recherche d'un BOS Bullish via find_bos().
       Le BOS opposé doit être confirmé à ou après l'indice d'invalidation de l'OB.
    4. Zone du Breaker :
       Strictement identique à l'OB source (breaker.low = OB.low, breaker.high = OB.high).
    5. Timing de confirmation :
       Le Breaker devient ACTIVE au timestamp du BOS opposé (T2), jamais avant.
    6. Invalidation du Breaker :
       - Bearish Breaker : clôture au-dessus de breaker.high (close > high).
       - Bullish Breaker : clôture sous breaker.low (close < low).
    """
    if source_ob.confirmation_index is None:
        # Un OB non confirmé ne peut jamais devenir un Breaker
        return None

    # 1. Identifier la bougie d'invalidation de l'OB source
    invalidation_idx = source_ob.invalidation_index

    if invalidation_idx is None:
        # Si non pré-calculé, scanner post-confirmation
        for idx in range(source_ob.confirmation_index + 1, len(candles)):
            c = candles[idx]
            if source_ob.direction == Bias.BULLISH or source_ob.direction == "bullish":
                if c.close < source_ob.low:
                    invalidation_idx = idx
                    break
            else:
                if c.close > source_ob.high:
                    invalidation_idx = idx
                    break

    if invalidation_idx is None:
        # L'OB n'a pas été invalidé -> aucun Breaker possible
        return None

    # 2. Vérifier le BOS opposé
    if source_ob.direction == Bias.BULLISH or source_ob.direction == "bullish":
        opposite_bias = Bias.BEARISH
        breaker_direction = Bias.BEARISH
    else:
        opposite_bias = Bias.BULLISH
        breaker_direction = Bias.BULLISH

    # Pivots de référence formés au plus tard lors de l'invalidation (garantie causale)
    valid_highs = [h for h in highs if h.index <= invalidation_idx]
    valid_lows = [l for l in lows if l.index <= invalidation_idx]

    opposite_bos = find_bos(candles, opposite_bias, valid_highs, valid_lows)

    if opposite_bos is None:
        return None

    if opposite_bos.direction != opposite_bias:
        return None

    # Le BOS opposé doit être confirmé à ou après l'invalidation de l'OB
    if opposite_bos.candle_index < invalidation_idx:
        return None

    # 3. Construction du Breaker Block
    high_price = source_ob.high
    low_price = source_ob.low

    status = BreakerBlockStatus.ACTIVE
    breaker_inv_idx = None
    breaker_inv_time = None
    is_mitigated = False
    breaker_mit_idx = None
    breaker_mit_time = None

    # 4. Cycle de vie post-activation du Breaker
    for post_idx in range(opposite_bos.candle_index + 1, len(candles)):
        post_c = candles[post_idx]

        # Invalidation du Breaker par clôture au-delà de sa zone
        if breaker_direction == Bias.BEARISH:
            if post_c.close > high_price:
                status = BreakerBlockStatus.INVALIDATED
                breaker_inv_idx = post_idx
                breaker_inv_time = post_c.time
                break
        else:
            if post_c.close < low_price:
                status = BreakerBlockStatus.INVALIDATED
                breaker_inv_idx = post_idx
                breaker_inv_time = post_c.time
                break

        # Mitigation du Breaker : premier contact dans la zone post-BOS opposé
        # Le statut structurel ACTIVE est conservé.
        if not is_mitigated:
            if post_c.low <= high_price and post_c.high >= low_price:
                is_mitigated = True
                breaker_mit_idx = post_idx
                breaker_mit_time = post_c.time

    return BreakerBlock(
        direction=breaker_direction,
        status=status,
        source_ob=source_ob,
        confirmation_index=opposite_bos.candle_index,
        confirmation_time=opposite_bos.candle_time,
        high=high_price,
        low=low_price,
        opposite_bos=opposite_bos,
        is_mitigated=is_mitigated,
        invalidation_index=breaker_inv_idx,
        invalidation_time=breaker_inv_time,
        mitigation_index=breaker_mit_idx,
        mitigation_time=breaker_mit_time,
    )
