from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# ==========================================================
# CHARGEMENT DU FICHIER .ENV
# ==========================================================

_ENV_PATH: Path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=_ENV_PATH)


def _required(name: str) -> str:
    """
    Retourne une variable d'environnement obligatoire.

    Raises:
        RuntimeError: si la variable est absente ou vide.
    """

    value = os.environ.get(name)

    if not value:
        raise RuntimeError(
            f"La variable d'environnement '{name}' est manquante."
        )

    return value


# ==========================================================
# APPLICATION
# ==========================================================

APP_NAME = os.environ.get(
    "APP_NAME",
    "Trading Bot MVP",
)

APP_ENV = os.environ.get(
    "APP_ENV",
    "development",
)

APP_DEBUG = (
    os.environ.get(
        "APP_DEBUG",
        "False",
    ).lower()
    == "true"
)


# ==========================================================
# EXECUTION EXCHANGE — OKX DEMO
# ==========================================================

SUPPORTED_EXECUTION_EXCHANGES: tuple[str, ...] = ("OKX",)
SUPPORTED_OKX_TD_MODES: tuple[str, ...] = ("isolated", "cross")


def resolve_execution_exchange(raw: str | None = None) -> str:
    """Résout et valide l'exchange d'exécution ('OKX')."""
    value = (raw if raw is not None else os.environ.get("EXECUTION_EXCHANGE", "OKX")).strip().upper()
    if value not in SUPPORTED_EXECUTION_EXCHANGES:
        raise ValueError(
            f"EXECUTION_EXCHANGE invalide '{value}': attendu l'un de {SUPPORTED_EXECUTION_EXCHANGES}."
        )
    return value


def resolve_okx_td_mode(raw: str | None = None) -> str:
    """Résout et valide le mode de marge OKX ('isolated' ou 'cross')."""
    value = (raw if raw is not None else os.environ.get("OKX_TD_MODE", "isolated")).strip().lower()
    if value not in SUPPORTED_OKX_TD_MODES:
        raise ValueError(
            f"OKX_TD_MODE invalide '{value}': attendu l'un de {SUPPORTED_OKX_TD_MODES}."
        )
    return value


def resolve_enable_live_trading(raw: str | None = None) -> bool:
    """Résout le verrou de sécurité ENABLE_LIVE_TRADING (désactivé par défaut)."""
    val = os.environ.get("ENABLE_LIVE_TRADING", "False") if raw is None else raw
    return str(val).strip().lower() in ("1", "true", "yes")


EXECUTION_EXCHANGE: str = resolve_execution_exchange()
ENABLE_LIVE_TRADING: bool = resolve_enable_live_trading()

# Configuration centralisée OKX (noms officiels .env + compatibilité interne OKX_DEMO_*)
OKX_API_KEY: str = (
    os.environ.get("OKX_API_KEY", "").strip()
    or os.environ.get("OKX_DEMO_API_KEY", "").strip()
)
OKX_SECRET_KEY: str = (
    os.environ.get("OKX_SECRET_KEY", "").strip()
    or os.environ.get("OKX_DEMO_API_SECRET", "").strip()
)
OKX_PASSPHRASE: str = (
    os.environ.get("OKX_PASSPHRASE", "").strip()
    or os.environ.get("OKX_DEMO_PASSPHRASE", "").strip()
)
OKX_DEMO_API_KEY: str = OKX_API_KEY
OKX_DEMO_API_SECRET: str = OKX_SECRET_KEY
OKX_DEMO_PASSPHRASE: str = OKX_PASSPHRASE

OKX_DEMO_TRADING: bool = (
    os.environ.get("OKX_DEMO_TRADING", "1").strip().lower() in ("1", "true", "yes")
)
OKX_REST_URL: str = (
    os.environ.get("OKX_REST_URL", "https://www.okx.com").strip()
    or "https://www.okx.com"
)
OKX_PUBLIC_WS_URL: str = (
    os.environ.get("OKX_PUBLIC_WS_URL", "wss://ws.okx.com:8443/ws/v5/public").strip()
    or "wss://ws.okx.com:8443/ws/v5/public"
)
OKX_BUSINESS_WS_URL: str = (
    os.environ.get("OKX_BUSINESS_WS_URL", "wss://ws.okx.com:8443/ws/v5/business").strip()
    or "wss://ws.okx.com:8443/ws/v5/business"
)
OKX_PRIVATE_WS_URL: str = (
    os.environ.get(
        "OKX_PRIVATE_WS_URL",
        "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999",
    ).strip()
    or "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999"
)
OKX_TD_MODE: str = resolve_okx_td_mode()


# ==========================================================
# TRADING ENVIRONMENT & PAPER TRADING
# ==========================================================

from config.trading_mode import TradingEnvironment, resolve_trading_environment

TRADING_ENVIRONMENT: TradingEnvironment = resolve_trading_environment(
    os.environ.get("TRADING_ENVIRONMENT", "PAPER")
)

def resolve_enable_paper_persistence(raw: str | None = None) -> bool:
    """Résout le flag ENABLE_PAPER_PERSISTENCE (activé par défaut, désactivable via .env)."""
    val = os.environ.get("ENABLE_PAPER_PERSISTENCE", "True") if raw is None else raw
    return str(val).strip().lower() in ("1", "true", "yes")


PAPER_INITIAL_BALANCE = float(os.environ.get("PAPER_INITIAL_BALANCE", "1000.0"))
ENABLE_PAPER_PERSISTENCE: bool = resolve_enable_paper_persistence()
PAPER_SQLITE_PATH: str = (
    os.environ.get("PAPER_SQLITE_PATH", "data/paper_trading.db").strip() or "data/paper_trading.db"
)
PAPER_SQLITE_BUSY_TIMEOUT_MS: int = int(os.environ.get("PAPER_SQLITE_BUSY_TIMEOUT_MS", "5000"))
PAPER_SQLITE_BATCH_SIZE: int = int(os.environ.get("PAPER_SQLITE_BATCH_SIZE", "100"))
ENABLE_LOCAL_SLOT_CONFIGS: bool = (
    os.environ.get("ENABLE_LOCAL_SLOT_CONFIGS", "True").strip().lower() in ("1", "true", "yes")
)
SLOT_CONFIG_SQLITE_PATH: str = (
    os.environ.get("SLOT_CONFIG_SQLITE_PATH", "data/slot_configs.db").strip() or "data/slot_configs.db"
)
SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS: int = int(os.environ.get("SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS", "5000"))

TRADING_STATE_SQLITE_PATH: str = (
    os.environ.get("TRADING_STATE_SQLITE_PATH", "data/trading_state.db").strip() or "data/trading_state.db"
)
TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS: int = int(os.environ.get("TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS", "5000"))


# ==========================================================
# TELEGRAM
# ==========================================================

TELEGRAM_BOT_TOKEN: str = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID: str = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

SUPPORTED_TELEGRAM_MODES: tuple[str, ...] = ("polling", "webhook")


def resolve_telegram_mode(raw: str | None = None) -> str:
    """Résout le mode Telegram ('polling' par défaut ou 'webhook' pour Render Free)."""
    value = (
        raw if raw is not None else os.environ.get("TELEGRAM_MODE", "polling")
    ).strip().lower()
    if value not in SUPPORTED_TELEGRAM_MODES:
        raise ValueError(
            f"TELEGRAM_MODE invalide '{value}' : attendu l'un de {SUPPORTED_TELEGRAM_MODES}."
        )
    return value


def validate_telegram_webhook_config(
    *,
    mode: str,
    webhook_url: str,
    webhook_secret: str,
) -> None:
    """Valide strictement la configuration webhook sans jamais afficher le secret."""
    if mode != "webhook":
        return
    clean_url = str(webhook_url or "").strip()
    if not clean_url.startswith("https://") or len(clean_url) <= len("https://"):
        raise ValueError(
            "TELEGRAM_WEBHOOK_URL invalide : une URL HTTPS complète est obligatoire en mode webhook."
        )
    clean_secret = str(webhook_secret or "").strip()
    if not clean_secret or len(clean_secret) < 16:
        raise ValueError(
            "TELEGRAM_WEBHOOK_SECRET invalide ou manquant : un secret d'au moins 16 caractères est obligatoire en mode webhook."
        )


TELEGRAM_MODE: str = resolve_telegram_mode()
TELEGRAM_WEBHOOK_URL: str = os.environ.get("TELEGRAM_WEBHOOK_URL", "").strip()
TELEGRAM_WEBHOOK_SECRET: str = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "").strip()


# ==========================================================
# MARKET DATA PROVIDER (OKX_PYTHON)
# ==========================================================


def resolve_market_data_provider(raw: str | None = None) -> str:
    value = (raw if raw is not None else os.environ.get("MARKET_DATA_PROVIDER", "OKX_PYTHON")).strip().upper()
    if value != "OKX_PYTHON":
        raise ValueError(
            f"MARKET_DATA_PROVIDER invalide '{value}': attendu 'OKX_PYTHON'."
        )
    return value


MARKET_DATA_PROVIDER: str = resolve_market_data_provider()
ENABLE_ADVANCED_MARKET_DATA: bool = (
    os.environ.get("ENABLE_ADVANCED_MARKET_DATA", "False").strip().lower() in ("1", "true", "yes")
)
ENABLE_ADVANCED_PERSISTENCE: bool = (
    os.environ.get("ENABLE_ADVANCED_PERSISTENCE", "False").strip().lower() in ("1", "true", "yes")
)
ADVANCED_SQLITE_PATH: str = (
    os.environ.get("ADVANCED_SQLITE_PATH", "data/advanced_market.db").strip() or "data/advanced_market.db"
)
ADVANCED_OI_PERSIST_INTERVAL_SEC: int = int(os.environ.get("ADVANCED_OI_PERSIST_INTERVAL_SEC", "30"))
ADVANCED_RETENTION_DAYS: int = int(os.environ.get("ADVANCED_RETENTION_DAYS", "7"))
ADVANCED_PERSISTENCE_QUEUE_SIZE: int = int(os.environ.get("ADVANCED_PERSISTENCE_QUEUE_SIZE", "2048"))


# ==========================================================
# SLIPPAGE GUARD (OKX DEMO MARKET ORDERS)
# ==========================================================


def resolve_max_entry_slippage_pct(raw: str | None = None) -> float:
    """
    Seuil maximal de déviation (%) entre le prix d'entrée prévu et le dernier prix
    marché avant soumission d'un ordre Market OKX Demo (strictement positif et fini).
    """
    import math

    raw_val = (
        raw if raw is not None else os.environ.get("MAX_ENTRY_SLIPPAGE_PCT", "0.5")
    ).strip()
    try:
        value = float(raw_val)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"MAX_ENTRY_SLIPPAGE_PCT invalide '{raw_val}' : nombre strictement positif attendu."
        ) from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(
            f"MAX_ENTRY_SLIPPAGE_PCT invalide '{raw_val}' : doit être fini et strictement positif."
        )
    return value


MAX_ENTRY_SLIPPAGE_PCT: float = resolve_max_entry_slippage_pct()


# ==========================================================
# LOGGING
# ==========================================================

LOG_LEVEL = os.environ.get(
    "LOG_LEVEL",
    "INFO",
)

