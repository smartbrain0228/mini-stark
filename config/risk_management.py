from __future__ import annotations

# ==========================================================
# ATR
# ==========================================================

# Nombre de bougies utilisées pour calculer
# l'Average True Range (ATR).
ATR_PERIOD = 14


# ==========================================================
# VOLATILITÉ
# ==========================================================

# Nombre de bougies utilisées pour calculer
# la volatilité moyenne du marché.
VOLATILITY_PERIOD = 14

# Seuils de classification de la volatilité.
LOW_VOLATILITY_THRESHOLD = 0.8
HIGH_VOLATILITY_THRESHOLD = 1.2

# Multiplicateurs appliqués selon la volatilité.
#
# Marché calme :
# Le Stop Loss suit davantage le prix.
LOW_VOLATILITY_MULTIPLIER = 0.8

# Marché normal.
NORMAL_VOLATILITY_MULTIPLIER = 1.0

# Marché très volatile :
# Le Stop Loss laisse davantage respirer le marché.
HIGH_VOLATILITY_MULTIPLIER = 1.5


# ==========================================================
# STOP LOSS DYNAMIQUE
# ==========================================================

# Active ou désactive le Stop Loss dynamique.
DYNAMIC_STOP_LOSS_ENABLED = True

# Active ou désactive le Break Even.
BREAK_EVEN_ENABLED = True

# RR minimum avant d'activer le Break Even.
BREAK_EVEN_TRIGGER_RR = 1.0

# Protège automatiquement le capital et les frais.
PROTECT_FEES = True


# ==========================================================
# FRAIS DE TRADING
# ==========================================================

# Taux de frais utilisés en mode Démo.
#
# En mode Live, les frais d'entrée sont récupérés
# directement auprès de Binance après l'exécution
# de l'ordre.
#
# Les frais de sortie sont estimés jusqu'à
# l'exécution de l'ordre de clôture.

DEMO_ENTRY_FEE_RATE = 0.001
DEMO_EXIT_FEE_RATE = 0.001


# RR minimum entre deux déplacements du Stop Loss.
SL_UPDATE_STEP_RR = 0.5


# ==========================================================
# PROTECTION DES PROFITS
# ==========================================================

# Déclenchement de la protection des profits.

# RR minimum.
PROFIT_PROTECTION_TRIGGER_RR = 1.0

# Profit minimum (USDT).
PROFIT_PROTECTION_TRIGGER_USDT = 5.0

# Progression minimale avant un nouveau calcul.
PROFIT_PROTECTION_STEP_RR = 0.5

# Progression minimale en profit.
PROFIT_PROTECTION_STEP_USDT = 5.0

# Pourcentage du profit sécurisé
# selon la volatilité.

# Marché calme :
# protège rapidement les gains.
LOW_VOLATILITY_PROFIT_PROTECTION = 0.60

# Marché normal.
NORMAL_VOLATILITY_PROFIT_PROTECTION = 0.50

# Marché très volatile :
# laisse davantage respirer le marché.
HIGH_VOLATILITY_PROFIT_PROTECTION = 0.35

# Le Stop Loss ne peut jamais revenir
# en arrière une fois un profit sécurisé.
LOCK_PROTECTED_PROFITS = True


__all__ = (
    # ATR
    "ATR_PERIOD",

    # Volatilité
    "VOLATILITY_PERIOD",
    "LOW_VOLATILITY_THRESHOLD",
    "HIGH_VOLATILITY_THRESHOLD",
    "LOW_VOLATILITY_MULTIPLIER",
    "NORMAL_VOLATILITY_MULTIPLIER",
    "HIGH_VOLATILITY_MULTIPLIER",

    # Stop Loss dynamique
    "DYNAMIC_STOP_LOSS_ENABLED",
    "BREAK_EVEN_ENABLED",
    "BREAK_EVEN_TRIGGER_RR",
    "PROTECT_FEES",

    # Frais de trading
    "DEMO_ENTRY_FEE_RATE",
    "DEMO_EXIT_FEE_RATE",

    "SL_UPDATE_STEP_RR",

    # Protection des profits
    "PROFIT_PROTECTION_TRIGGER_RR",
    "PROFIT_PROTECTION_TRIGGER_USDT",
    "PROFIT_PROTECTION_STEP_RR",
    "PROFIT_PROTECTION_STEP_USDT",
    "LOW_VOLATILITY_PROFIT_PROTECTION",
    "NORMAL_VOLATILITY_PROFIT_PROTECTION",
    "HIGH_VOLATILITY_PROFIT_PROTECTION",
    "LOCK_PROTECTED_PROFITS",
)