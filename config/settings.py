from __future__ import annotations

import os

from dotenv import load_dotenv

# ==========================================================
# CHARGEMENT DU FICHIER .ENV
# ==========================================================

load_dotenv()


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
# EXECUTION EXCHANGE, BYBIT & OKX DEMO
# ==========================================================

SUPPORTED_EXECUTION_EXCHANGES: tuple[str, ...] = ("BYBIT", "OKX")
SUPPORTED_OKX_TD_MODES: tuple[str, ...] = ("isolated", "cross")


def resolve_execution_exchange(raw: str | None = None) -> str:
    """Résout et valide l'exchange d'exécution ('BYBIT' ou 'OKX')."""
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

BYBIT_DEMO_API_KEY = os.environ.get("BYBIT_DEMO_API_KEY", "").strip()
BYBIT_DEMO_API_SECRET = os.environ.get("BYBIT_DEMO_API_SECRET", "").strip()

BYBIT_LIVE_API_KEY = os.environ.get("BYBIT_LIVE_API_KEY", "").strip()
BYBIT_LIVE_API_SECRET = os.environ.get("BYBIT_LIVE_API_SECRET", "").strip()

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
ENABLE_PAPER_JOURNAL_SYNC: bool = (
    os.environ.get("ENABLE_PAPER_JOURNAL_SYNC", "False").strip().lower() in ("1", "true", "yes")
)
PAPER_JOURNAL_SYNC_INTERVAL_SEC: float = float(
    os.environ.get("PAPER_JOURNAL_SYNC_INTERVAL_SEC", "10.0")
)
PAPER_JOURNAL_SYNC_BATCH_SIZE: int = int(
    os.environ.get("PAPER_JOURNAL_SYNC_BATCH_SIZE", "50")
)
ENABLE_LOCAL_SLOT_CONFIGS: bool = (
    os.environ.get("ENABLE_LOCAL_SLOT_CONFIGS", "False").strip().lower() in ("1", "true", "yes")
)
SLOT_CONFIG_SQLITE_PATH: str = (
    os.environ.get("SLOT_CONFIG_SQLITE_PATH", "data/slot_configs.db").strip() or "data/slot_configs.db"
)
SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS: int = int(os.environ.get("SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS", "5000"))


# ==========================================================
# SUPABASE
# ==========================================================

SUPABASE_URL: str = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_PUBLISHABLE_KEY: str = os.environ.get("SUPABASE_PUBLISHABLE_KEY", "").strip()
SUPABASE_SECRET_KEY: str = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
DATABASE_URL: str = os.environ.get("DATABASE_URL", "").strip()
SUPABASE_KEY: str = (
    SUPABASE_SECRET_KEY
    or SUPABASE_PUBLISHABLE_KEY
    or os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    or os.environ.get("SUPABASE_ANON_KEY", "").strip()
    or os.environ.get("SUPABASE_KEY", "").strip()
)


# ==========================================================
# TELEGRAM
# ==========================================================

TELEGRAM_BOT_TOKEN: str = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID: str = os.environ.get("TELEGRAM_CHAT_ID", "").strip()


# ==========================================================
# MARKET DATA PROVIDER (BYBIT_PYTHON | OKX_PYTHON)
# ==========================================================


def resolve_market_data_provider(raw: str | None = None) -> str:
    value = (raw if raw is not None else os.environ.get("MARKET_DATA_PROVIDER", "OKX_PYTHON")).strip().upper()
    if value not in ("BYBIT_PYTHON", "OKX_PYTHON"):
        raise ValueError(
            f"MARKET_DATA_PROVIDER invalide '{value}': attendu 'BYBIT_PYTHON' ou 'OKX_PYTHON'."
        )
    return value


MARKET_DATA_PROVIDER: str = resolve_market_data_provider()
ENABLE_ADVANCED_MARKET_DATA: bool = (
    os.environ.get("ENABLE_ADVANCED_MARKET_DATA", "False").strip().lower() in ("1", "true", "yes")
)
ENABLE_ADVANCED_PERSISTENCE: bool = (
    os.environ.get("ENABLE_ADVANCED_PERSISTENCE", "False").strip().lower() in ("1", "true", "yes")
)
ENABLE_ADVANCED_SUPABASE_SYNC: bool = (
    os.environ.get("ENABLE_ADVANCED_SUPABASE_SYNC", "False").strip().lower() in ("1", "true", "yes")
)
ADVANCED_SQLITE_PATH: str = (
    os.environ.get("ADVANCED_SQLITE_PATH", "data/advanced_market.db").strip() or "data/advanced_market.db"
)
ADVANCED_OI_PERSIST_INTERVAL_SEC: int = int(os.environ.get("ADVANCED_OI_PERSIST_INTERVAL_SEC", "30"))
ADVANCED_RETENTION_DAYS: int = int(os.environ.get("ADVANCED_RETENTION_DAYS", "7"))
ADVANCED_PERSISTENCE_QUEUE_SIZE: int = int(os.environ.get("ADVANCED_PERSISTENCE_QUEUE_SIZE", "2048"))


# ==========================================================
# LOGGING
# ==========================================================

LOG_LEVEL = os.environ.get(
    "LOG_LEVEL",
    "INFO",
)


# ==========================================================
# FASTAPI SERVER & SÉCURITÉ API (LOT E6 — DÉSACTIVÉ PAR DÉFAUT)
# ==========================================================

ENABLE_FASTAPI_SERVER: bool = (
    os.environ.get("ENABLE_FASTAPI_SERVER", "False").strip().lower() in ("1", "true", "yes")
)
FASTAPI_HOST: str = os.environ.get("FASTAPI_HOST", "127.0.0.1").strip() or "127.0.0.1"
FASTAPI_PORT: int = int(os.environ.get("FASTAPI_PORT", "8000"))
FASTAPI_OPERATOR_API_KEY: str = os.environ.get("FASTAPI_OPERATOR_API_KEY", "").strip()
FASTAPI_TOKEN_SECRET: str = os.environ.get("FASTAPI_TOKEN_SECRET", "").strip()
FASTAPI_TOKEN_TTL_SEC: int = int(os.environ.get("FASTAPI_TOKEN_TTL_SEC", "28800"))
FASTAPI_CORS_ORIGINS: tuple[str, ...] = tuple(
    origin.strip()
    for origin in os.environ.get(
        "FASTAPI_CORS_ORIGINS",
        "http://localhost:5173,http://127.0.0.1:5173",
    ).split(",")
    if origin.strip()
)
FASTAPI_READ_TIMEOUT_SEC: float = float(
    os.environ.get("FASTAPI_READ_TIMEOUT_SEC", "8.0")
)
FASTAPI_DASHBOARD_CACHE_TTL_SEC: float = float(
    os.environ.get("FASTAPI_DASHBOARD_CACHE_TTL_SEC", "2.0")
)
FASTAPI_AUTH_RATE_LIMIT_MAX: int = int(
    os.environ.get("FASTAPI_AUTH_RATE_LIMIT_MAX", "5")
)
FASTAPI_AUTH_RATE_LIMIT_WINDOW_SEC: float = float(
    os.environ.get("FASTAPI_AUTH_RATE_LIMIT_WINDOW_SEC", "60.0")
)
FASTAPI_API_RATE_LIMIT_MAX: int = int(
    os.environ.get("FASTAPI_API_RATE_LIMIT_MAX", "120")
)
FASTAPI_API_RATE_LIMIT_WINDOW_SEC: float = float(
    os.environ.get("FASTAPI_API_RATE_LIMIT_WINDOW_SEC", "60.0")
)
FASTAPI_MAX_CONCURRENT_IO_READS: int = int(
    os.environ.get("FASTAPI_MAX_CONCURRENT_IO_READS", "4")
)
FASTAPI_MAX_WAITING_IO_READS: int = int(
    os.environ.get("FASTAPI_MAX_WAITING_IO_READS", "16")
)
