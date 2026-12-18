-- ==============================================================================
-- Stark Lot E5-B.1 : Migration Supabase non destructive
-- 1. Enrichissement de la table opérationnelle `trades` (DEMO / LIVE uniquement)
-- 2. Création de la table centralisée `trade_journal` (PAPER / DEMO / LIVE)
-- ==============================================================================

-- 1. Rendre `fees` nullable et sans valeur par défaut trompeuse (NULL != 0)
ALTER TABLE public.trades
    ALTER COLUMN fees DROP NOT NULL,
    ALTER COLUMN fees DROP DEFAULT;

-- 2. Colonnes financières E5-A / E5-A.5 sur `trades`
ALTER TABLE public.trades
    ADD COLUMN IF NOT EXISTS gross_pnl NUMERIC NULL,
    ADD COLUMN IF NOT EXISTS net_pnl NUMERIC NULL,
    ADD COLUMN IF NOT EXISTS roe_percent NUMERIC NULL,
    ADD COLUMN IF NOT EXISTS entry_fee NUMERIC NULL,
    ADD COLUMN IF NOT EXISTS exit_fee NUMERIC NULL,
    ADD COLUMN IF NOT EXISTS exit_reason TEXT NULL,
    ADD COLUMN IF NOT EXISTS pnl_source TEXT NULL,
    ADD COLUMN IF NOT EXISTS exchange_order_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS exchange_close_order_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS exchange_position_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS client_trade_uid TEXT NULL,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE UNIQUE INDEX IF NOT EXISTS uq_trades_mode_client_uid
    ON public.trades (trading_mode, client_trade_uid)
    WHERE client_trade_uid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_trades_mode_status_closed
    ON public.trades (trading_mode, status, closed_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_trades_slot_closed
    ON public.trades (slot_id, closed_at DESC, id DESC);

-- 3. Table centralisée du journal de trading (historique PAPER, DEMO et LIVE)
CREATE TABLE IF NOT EXISTS public.trade_journal (
    id TEXT PRIMARY KEY DEFAULT (gen_random_uuid()::text),
    trading_mode TEXT NOT NULL CHECK (trading_mode IN ('paper', 'demo', 'live')),
    source_trade_id TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    exchange TEXT NOT NULL,
    market_type TEXT NOT NULL DEFAULT 'FUTURES',
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    strategy TEXT NULL,
    entry_price NUMERIC NOT NULL,
    exit_price NUMERIC NULL,
    quantity NUMERIC NOT NULL,
    leverage INTEGER NULL,
    initial_stop_loss NUMERIC NULL,
    final_stop_loss NUMERIC NULL,
    take_profit NUMERIC NULL,
    entry_fee NUMERIC NULL,
    exit_fee NUMERIC NULL,
    fees NUMERIC NULL,
    gross_pnl NUMERIC NULL,
    net_pnl NUMERIC NULL,
    pnl_percent NUMERIC NULL,
    roe_percent NUMERIC NULL,
    risk_reward NUMERIC NULL,
    exit_reason TEXT NULL,
    pnl_source TEXT NULL,
    result TEXT NULL CHECK (result IS NULL OR result IN ('WIN', 'LOSS', 'BREAKEVEN')),
    opened_at TIMESTAMPTZ NULL,
    closed_at TIMESTAMPTZ NULL,
    trade_duration_sec DOUBLE PRECISION NULL,
    exchange_order_id TEXT NULL,
    exchange_close_order_id TEXT NULL,
    exchange_position_id TEXT NULL,
    client_trade_uid TEXT NULL,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_trade_journal_mode_source UNIQUE (trading_mode, source_trade_id)
);

CREATE INDEX IF NOT EXISTS idx_trade_journal_mode_closed
    ON public.trade_journal (trading_mode, closed_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_trade_journal_slot_closed
    ON public.trade_journal (slot_id, closed_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_trade_journal_symbol_closed
    ON public.trade_journal (symbol, closed_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_trade_journal_strategy_closed
    ON public.trade_journal (strategy, closed_at DESC, id DESC);

-- 4. Fonction RPC PostgreSQL atomique de protection financière & idempotence
CREATE OR REPLACE FUNCTION public.upsert_trade_journal_safe(payload JSONB)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_mode TEXT;
    v_source_id TEXT;
    v_new_source TEXT;
    v_new_rank INTEGER;
    v_row public.trade_journal%ROWTYPE;
BEGIN
    v_mode := NULLIF(BTRIM(payload->>'trading_mode'), '');
    v_source_id := NULLIF(BTRIM(payload->>'source_trade_id'), '');

    IF v_mode IS NULL OR v_mode NOT IN ('paper', 'demo', 'live') THEN
        RAISE EXCEPTION 'trading_mode invalide : %', v_mode;
    END IF;
    IF v_source_id IS NULL THEN
        RAISE EXCEPTION 'source_trade_id obligatoire';
    END IF;

    v_new_source := NULLIF(BTRIM(payload->>'pnl_source'), '');
    IF v_mode = 'paper' THEN
        IF v_new_source IS NOT NULL AND v_new_source <> 'PAPER_SIMULATED' THEN
            RAISE EXCEPTION 'pnl_source invalide pour mode paper : %', v_new_source;
        END IF;
        v_new_source := 'PAPER_SIMULATED';
    ELSE
        IF v_new_source = 'PAPER_SIMULATED' THEN
            RAISE EXCEPTION 'pnl_source PAPER_SIMULATED interdit pour mode %', v_mode;
        END IF;
    END IF;

    v_new_rank := CASE v_new_source
        WHEN 'EXCHANGE_CONFIRMED' THEN 3
        WHEN 'PAPER_SIMULATED' THEN 3
        WHEN 'ESTIMATED_GROSS' THEN 2
        WHEN 'INCOMPLETE' THEN 1
        ELSE 0
    END;

    INSERT INTO public.trade_journal (
        trading_mode,
        source_trade_id,
        slot_id,
        exchange,
        market_type,
        symbol,
        side,
        strategy,
        entry_price,
        exit_price,
        quantity,
        leverage,
        initial_stop_loss,
        final_stop_loss,
        take_profit,
        entry_fee,
        exit_fee,
        fees,
        gross_pnl,
        net_pnl,
        pnl_percent,
        roe_percent,
        risk_reward,
        exit_reason,
        pnl_source,
        result,
        opened_at,
        closed_at,
        trade_duration_sec,
        exchange_order_id,
        exchange_close_order_id,
        exchange_position_id,
        client_trade_uid,
        synced_at,
        updated_at
    ) VALUES (
        v_mode,
        v_source_id,
        payload->>'slot_id',
        COALESCE(NULLIF(payload->>'exchange', ''), 'BYBIT'),
        COALESCE(NULLIF(payload->>'market_type', ''), 'FUTURES'),
        payload->>'symbol',
        payload->>'side',
        NULLIF(payload->>'strategy', ''),
        (payload->>'entry_price')::NUMERIC,
        (payload->>'exit_price')::NUMERIC,
        (payload->>'quantity')::NUMERIC,
        (payload->>'leverage')::INTEGER,
        (payload->>'initial_stop_loss')::NUMERIC,
        (payload->>'final_stop_loss')::NUMERIC,
        (payload->>'take_profit')::NUMERIC,
        (payload->>'entry_fee')::NUMERIC,
        (payload->>'exit_fee')::NUMERIC,
        (payload->>'fees')::NUMERIC,
        (payload->>'gross_pnl')::NUMERIC,
        (payload->>'net_pnl')::NUMERIC,
        (payload->>'pnl_percent')::NUMERIC,
        (payload->>'roe_percent')::NUMERIC,
        (payload->>'risk_reward')::NUMERIC,
        NULLIF(payload->>'exit_reason', ''),
        v_new_source,
        NULLIF(payload->>'result', ''),
        (payload->>'opened_at')::TIMESTAMPTZ,
        (payload->>'closed_at')::TIMESTAMPTZ,
        (payload->>'trade_duration_sec')::DOUBLE PRECISION,
        NULLIF(payload->>'exchange_order_id', ''),
        NULLIF(payload->>'exchange_close_order_id', ''),
        NULLIF(payload->>'exchange_position_id', ''),
        NULLIF(payload->>'client_trade_uid', ''),
        COALESCE((payload->>'synced_at')::TIMESTAMPTZ, now()),
        now()
    )
    ON CONFLICT (trading_mode, source_trade_id) DO UPDATE SET
        slot_id = COALESCE(EXCLUDED.slot_id, public.trade_journal.slot_id),
        strategy = COALESCE(EXCLUDED.strategy, public.trade_journal.strategy),
        leverage = COALESCE(EXCLUDED.leverage, public.trade_journal.leverage),
        final_stop_loss = COALESCE(EXCLUDED.final_stop_loss, public.trade_journal.final_stop_loss),
        take_profit = COALESCE(EXCLUDED.take_profit, public.trade_journal.take_profit),
        risk_reward = COALESCE(EXCLUDED.risk_reward, public.trade_journal.risk_reward),
        opened_at = COALESCE(EXCLUDED.opened_at, public.trade_journal.opened_at),
        exchange_order_id = COALESCE(EXCLUDED.exchange_order_id, public.trade_journal.exchange_order_id),
        exchange_close_order_id = COALESCE(EXCLUDED.exchange_close_order_id, public.trade_journal.exchange_close_order_id),
        exchange_position_id = COALESCE(EXCLUDED.exchange_position_id, public.trade_journal.exchange_position_id),
        client_trade_uid = COALESCE(EXCLUDED.client_trade_uid, public.trade_journal.client_trade_uid),
        -- Protection atomique : ne jamais rétrograder EXCHANGE_CONFIRMED ni remplacer par NULL
        exit_price = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.exit_price
            ELSE COALESCE(EXCLUDED.exit_price, public.trade_journal.exit_price)
        END,
        entry_fee = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.entry_fee
            ELSE COALESCE(EXCLUDED.entry_fee, public.trade_journal.entry_fee)
        END,
        exit_fee = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.exit_fee
            ELSE COALESCE(EXCLUDED.exit_fee, public.trade_journal.exit_fee)
        END,
        fees = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.fees
            ELSE COALESCE(EXCLUDED.fees, public.trade_journal.fees)
        END,
        gross_pnl = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.gross_pnl
            ELSE COALESCE(EXCLUDED.gross_pnl, public.trade_journal.gross_pnl)
        END,
        net_pnl = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.net_pnl
            ELSE COALESCE(EXCLUDED.net_pnl, public.trade_journal.net_pnl)
        END,
        pnl_percent = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.pnl_percent
            ELSE COALESCE(EXCLUDED.pnl_percent, public.trade_journal.pnl_percent)
        END,
        roe_percent = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.roe_percent
            ELSE COALESCE(EXCLUDED.roe_percent, public.trade_journal.roe_percent)
        END,
        exit_reason = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.exit_reason
            ELSE COALESCE(EXCLUDED.exit_reason, public.trade_journal.exit_reason)
        END,
        pnl_source = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.pnl_source
            ELSE COALESCE(EXCLUDED.pnl_source, public.trade_journal.pnl_source)
        END,
        result = CASE
            WHEN (CASE public.trade_journal.pnl_source WHEN 'EXCHANGE_CONFIRMED' THEN 3 WHEN 'PAPER_SIMULATED' THEN 3 WHEN 'ESTIMATED_GROSS' THEN 2 WHEN 'INCOMPLETE' THEN 1 ELSE 0 END) > v_new_rank
                THEN public.trade_journal.result
            ELSE COALESCE(EXCLUDED.result, public.trade_journal.result)
        END,
        closed_at = COALESCE(EXCLUDED.closed_at, public.trade_journal.closed_at),
        trade_duration_sec = COALESCE(EXCLUDED.trade_duration_sec, public.trade_journal.trade_duration_sec),
        synced_at = now(),
        updated_at = now()
    RETURNING * INTO v_row;

    RETURN to_jsonb(v_row);
END;
$$;
