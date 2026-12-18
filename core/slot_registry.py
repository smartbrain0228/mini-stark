"""Registre structurel immuable des slots du bot."""

from __future__ import annotations

from config.trading_mode import TradingEnvironment
from core.models.slot import Slot


DEMO_SLOTS: tuple[Slot, ...] = tuple(
    Slot(
        slot_id=f"demo-{number:02d}",
        trading_mode=TradingEnvironment.DEMO,
    )
    for number in range(1, 11)
)

LIVE_SLOTS: tuple[Slot, ...] = tuple(
    Slot(
        slot_id=f"live-{number:02d}",
        trading_mode=TradingEnvironment.LIVE,
    )
    for number in range(11, 16)
)

PAPER_SLOTS: tuple[Slot, ...] = tuple(
    Slot(
        slot_id=f"paper-{number:02d}",
        trading_mode=TradingEnvironment.PAPER,
    )
    for number in range(1, 11)
)

ALL_SLOTS: tuple[Slot, ...] = (
    DEMO_SLOTS
    + LIVE_SLOTS
    + PAPER_SLOTS
)

SLOTS_BY_ID: dict[str, Slot] = {
    slot.slot_id: slot
    for slot in ALL_SLOTS
}


def _validate_registry() -> None:
    """Vérifie les invariants structurels du registre."""

    if len(DEMO_SLOTS) != 10:
        raise RuntimeError("Le registre doit contenir 10 slots DEMO.")

    if len(LIVE_SLOTS) != 5:
        raise RuntimeError("Le registre doit contenir 5 slots LIVE.")

    if len(PAPER_SLOTS) != 10:
        raise RuntimeError("Le registre doit contenir 10 slots PAPER.")

    if len(ALL_SLOTS) != 25:
        raise RuntimeError("Le registre doit contenir 25 slots.")

    if len(SLOTS_BY_ID) != len(ALL_SLOTS):
        raise RuntimeError("Les identifiants de slots doivent être uniques.")

    if any(
        slot.trading_mode is not TradingEnvironment.DEMO
        for slot in DEMO_SLOTS
    ):
        raise RuntimeError("Les slots DEMO doivent être en environnement DEMO.")

    if any(
        slot.trading_mode is not TradingEnvironment.LIVE
        for slot in LIVE_SLOTS
    ):
        raise RuntimeError("Les slots LIVE doivent être en environnement LIVE.")

    if any(
        slot.trading_mode is not TradingEnvironment.PAPER
        for slot in PAPER_SLOTS
    ):
        raise RuntimeError("Les slots PAPER doivent être en environnement PAPER.")


def get_slot(
    slot_id: str,
) -> Slot:
    """Retourne un slot structurel à partir de son identifiant."""

    try:
        return SLOTS_BY_ID[slot_id]
    except KeyError as exc:
        raise KeyError(
            f"Identifiant de slot inconnu : {slot_id}"
        ) from exc


def get_slots(
    environment: TradingEnvironment | None = None,
) -> tuple[Slot, ...]:
    """Retourne tous les slots ou ceux d'un environnement donné."""

    if environment is None:
        return ALL_SLOTS

    if environment is TradingEnvironment.DEMO:
        return DEMO_SLOTS

    if environment is TradingEnvironment.LIVE:
        return LIVE_SLOTS

    if environment is TradingEnvironment.PAPER:
        return PAPER_SLOTS

    raise ValueError(
        f"Environnement de trading non pris en charge : {environment}"
    )


_validate_registry()
