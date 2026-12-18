-- STARK Lot D1.5 : Advanced Market Data Storage & History (PostgreSQL / Supabase)
-- À appliquer manuellement dans Supabase SQL Editor. Ne pas exécuter automatiquement.

-- 1. Open Interest (OKX open-interest)
CREATE TABLE IF NOT EXISTS advanced_open_interest (
    id BIGSERIAL PRIMARY KEY,
    market_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    instrument_id TEXT NOT NULL DEFAULT '',
    oi_contracts DOUBLE PRECISION NOT NULL,
    oi_ccy DOUBLE PRECISION NOT NULL,
    oi_usd DOUBLE PRECISION NULL,
    exchange_ts_ms BIGINT NOT NULL,
    received_ts_ms BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_advanced_open_interest_key UNIQUE (market_type, symbol, exchange_ts_ms)
);

CREATE INDEX IF NOT EXISTS idx_adv_oi_symbol_ts
    ON advanced_open_interest (symbol, exchange_ts_ms DESC);

-- 2. Funding Rate (OKX funding-rate)
CREATE TABLE IF NOT EXISTS advanced_funding_rates (
    id BIGSERIAL PRIMARY KEY,
    market_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    instrument_id TEXT NOT NULL DEFAULT '',
    funding_rate DOUBLE PRECISION NOT NULL,
    next_funding_rate DOUBLE PRECISION NULL,
    funding_time_ms BIGINT NOT NULL,
    next_funding_time_ms BIGINT NULL,
    min_funding_rate DOUBLE PRECISION NULL,
    max_funding_rate DOUBLE PRECISION NULL,
    interest_rate DOUBLE PRECISION NULL,
    method TEXT NULL,
    exchange_ts_ms BIGINT NOT NULL,
    received_ts_ms BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_advanced_funding_rates_key UNIQUE (market_type, symbol, exchange_ts_ms, funding_time_ms)
);

CREATE INDEX IF NOT EXISTS idx_adv_fr_symbol_ft
    ON advanced_funding_rates (symbol, funding_time_ms DESC);

-- 3. Liquidations (OKX liquidation-orders)
CREATE TABLE IF NOT EXISTS advanced_liquidations (
    id BIGSERIAL PRIMARY KEY,
    market_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    instrument_id TEXT NOT NULL DEFAULT '',
    side TEXT NOT NULL,
    pos_side TEXT NULL,
    bankruptcy_price DOUBLE PRECISION NOT NULL,
    size DOUBLE PRECISION NOT NULL,
    bankruptcy_loss DOUBLE PRECISION NULL,
    exchange_ts_ms BIGINT NOT NULL,
    received_ts_ms BIGINT NOT NULL,
    event_fingerprint CHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_advanced_liquidations_fingerprint UNIQUE (event_fingerprint)
);

CREATE INDEX IF NOT EXISTS idx_adv_liq_symbol_ts
    ON advanced_liquidations (symbol, exchange_ts_ms DESC);

-- ============================================================================
-- Politique de rétention cible Supabase (90 jours) - exécution manuelle uniquement :
-- DELETE FROM advanced_open_interest WHERE created_at < NOW() - INTERVAL '90 days';
-- DELETE FROM advanced_funding_rates WHERE created_at < NOW() - INTERVAL '90 days';
-- DELETE FROM advanced_liquidations WHERE created_at < NOW() - INTERVAL '90 days';
-- ============================================================================
