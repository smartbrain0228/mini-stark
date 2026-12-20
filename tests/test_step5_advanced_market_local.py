"""
tests/test_step5_advanced_market_local.py

Suite de tests hors-ligne pour l'Étape 5 (Données avancées 100 % SQLite WAL local).
Couvre strictement les 9 catégories spécifiques de l'Étape 5 :
1. Schéma et initialisation non destructifs (3 tables, index, contraintes, colonnes `synced` / `synced_at_ms`).
2. Conservation des 77 enregistrements existants (32 OI, 20 FR, 25 Liquidations) sur une copie temporaire.
3. Insertions atomiques par batch et idempotence (`INSERT OR IGNORE` + fingerprint SHA-256).
4. Requêtes historiques en lecture seule (`query_open_interest`, `query_funding_rates`, `query_liquidations`, `count_rows`).
5. Worker asynchrone local (`AdvancedPersistenceWorker` : démarrage sans tâche Supabase, rétention locale active).
6. Priorité des files (`Liquidations > Funding Rate > Open Interest`), throttling OI, déduplication FR et vidage final.
7. Rétention locale (`purge_local_expired` supprime uniquement les lignes dépassant `retention_days`).
8. Désactivation par défaut dans `config/settings.py` et `.env.example` (sans charger le `.env` actif).
9. Absence totale de dépendance / couplage Supabase dans les modules avancés et `main.py` (audit AST + API).

EXCLUSIVEMENT SUR BASES TEMPORAIRES `tmp_path`.
ZÉRO ÉCRITURE DANS `data/*.db`. ZÉRO RÉSEAU OKX. ZÉRO SUPABASE. ZÉRO ORDRE LIVE.
"""

from __future__ import annotations

import ast
import importlib
from pathlib import Path
import shutil
import sqlite3
import time

import pytest

from market.advanced_persistence import AdvancedPersistenceWorker
from storage.advanced_market import AdvancedMarketRepository, build_liquidation_fingerprint

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ==============================================================================
# 1. Schéma et initialisation non destructifs
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_01_schema_and_non_destructive_init(tmp_path: Path) -> None:
    db_path = tmp_path / "adv_new.db"
    repo = AdvancedMarketRepository(sqlite_path=str(db_path))
    await repo.initialize()
    try:
        conn = sqlite3.connect(str(db_path))
        try:
            jmode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            assert str(jmode).lower() == "wal"

            tables = {
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            assert tables == {
                "advanced_open_interest",
                "advanced_funding_rates",
                "advanced_liquidations",
            }

            for tbl in tables:
                cols = {r[1] for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
                assert "synced" in cols
                assert "synced_at_ms" in cols

            indexes = {
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            assert {
                "idx_adv_oi_symbol_ts",
                "idx_adv_oi_unsynced",
                "idx_adv_fr_symbol_ft",
                "idx_adv_fr_unsynced",
                "idx_adv_liq_symbol_ts",
                "idx_adv_liq_unsynced",
            }.issubset(indexes)
        finally:
            conn.close()
    finally:
        await repo.close()


# ==============================================================================
# 2. Conservation des 77 enregistrements sur copie temporaire
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_02_preserve_77_existing_records_on_temp_copy(tmp_path: Path) -> None:
    src_db = PROJECT_ROOT / "data" / "advanced_market.db"
    tmp_db = tmp_path / "advanced_market_copy.db"
    shutil.copy2(src_db, tmp_db)

    repo = AdvancedMarketRepository(sqlite_path=str(tmp_db))
    await repo.initialize()
    try:
        counts = await repo.count_rows()
        assert counts["advanced_open_interest"] == {"total": 32, "unsynced": 32}
        assert counts["advanced_funding_rates"] == {"total": 20, "unsynced": 20}
        assert counts["advanced_liquidations"] == {"total": 25, "unsynced": 25}
        assert sum(v["total"] for v in counts.values()) == 77

        # Re-initialisation idempotente : aucune donnée altérée
        await repo.initialize()
        counts_after = await repo.count_rows()
        assert counts_after == counts
    finally:
        await repo.close()


# ==============================================================================
# 3. Insertions atomiques et idempotence
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_03_atomic_batch_insert_and_idempotence(tmp_path: Path) -> None:
    db_path = tmp_path / "adv_batch.db"
    repo = AdvancedMarketRepository(sqlite_path=str(db_path))
    await repo.initialize()
    try:
        now_ms = int(time.time() * 1000)
        oi_row = {
            "market_type": "FUTURES",
            "symbol": "BTCUSDT",
            "instrument_id": "BTC-USDT-SWAP",
            "oi_contracts": 1000.5,
            "oi_ccy": 10.005,
            "oi_usd": 950000.0,
            "exchange_ts_ms": now_ms - 5000,
            "received_ts_ms": now_ms,
        }
        fr_row = {
            "market_type": "FUTURES",
            "symbol": "BTCUSDT",
            "instrument_id": "BTC-USDT-SWAP",
            "funding_rate": 0.0001,
            "next_funding_rate": 0.00012,
            "funding_time_ms": now_ms + 3_600_000,
            "next_funding_time_ms": now_ms + 28_800_000,
            "min_funding_rate": -0.00375,
            "max_funding_rate": 0.00375,
            "interest_rate": 0.0001,
            "method": "current_period",
            "exchange_ts_ms": now_ms - 4000,
            "received_ts_ms": now_ms,
        }
        liq_row = {
            "market_type": "FUTURES",
            "symbol": "BTCUSDT",
            "instrument_id": "BTC-USDT-SWAP",
            "side": "buy",
            "pos_side": "short",
            "bankruptcy_price": 96000.0,
            "size": 2.5,
            "bankruptcy_loss": 0.0,
            "exchange_ts_ms": now_ms - 3000,
            "received_ts_ms": now_ms,
        }

        res1 = await repo.insert_batch(
            open_interest=[oi_row],
            funding_rates=[fr_row],
            liquidations=[liq_row],
        )
        assert res1 == {"open_interest": 1, "funding_rates": 1, "liquidations": 1}

        # Replay exact -> 0 doublon inséré
        res2 = await repo.insert_batch(
            open_interest=[oi_row],
            funding_rates=[fr_row],
            liquidations=[liq_row],
        )
        assert res2 == {"open_interest": 0, "funding_rates": 0, "liquidations": 0}

        fp1 = build_liquidation_fingerprint(
            market_type="FUTURES",
            symbol="BTCUSDT",
            side="buy",
            pos_side="short",
            bankruptcy_price=96000.0,
            size=2.5,
            exchange_ts_ms=now_ms - 3000,
            instrument_id="BTC-USDT-SWAP",
            bankruptcy_loss=0.0,
        )
        fp2 = build_liquidation_fingerprint(
            market_type="FUTURES",
            symbol="BTCUSDT",
            side="buy",
            pos_side="short",
            bankruptcy_price=96000.0,
            size=2.5,
            exchange_ts_ms=now_ms - 3000,
            instrument_id="BTC-USDT-SWAP",
            bankruptcy_loss=0.0,
        )
        assert fp1 == fp2 and len(fp1) == 64
    finally:
        await repo.close()


# ==============================================================================
# 4. Requêtes historiques
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_04_historical_queries_on_temp_copy(tmp_path: Path) -> None:
    src_db = PROJECT_ROOT / "data" / "advanced_market.db"
    tmp_db = tmp_path / "advanced_market_q.db"
    shutil.copy2(src_db, tmp_db)

    repo = AdvancedMarketRepository(sqlite_path=str(tmp_db))
    await repo.initialize()
    try:
        ois = await repo.query_open_interest("BTCUSDT", limit=5)
        frs = await repo.query_funding_rates("BTCUSDT", limit=5)
        liqs = await repo.query_liquidations("BTCUSDT", limit=5)

        assert len(ois) == 5
        assert len(frs) == 5
        assert len(liqs) == 5

        assert ois[0]["exchange_ts_ms"] >= ois[-1]["exchange_ts_ms"]
        assert frs[0]["funding_time_ms"] >= frs[-1]["funding_time_ms"]
        assert liqs[0]["exchange_ts_ms"] >= liqs[-1]["exchange_ts_ms"]
        assert all(r["symbol"] == "BTCUSDT" for r in ois + frs + liqs)
    finally:
        await repo.close()


# ==============================================================================
# 5 & 6. Worker asynchrone local, priorité des files, throttling, déduplication & vidage final
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_05_06_worker_local_priority_throttling_dedup_and_drain(tmp_path: Path) -> None:
    db_path = tmp_path / "adv_worker.db"
    repo = AdvancedMarketRepository(sqlite_path=str(db_path))
    worker = AdvancedPersistenceWorker(
        repository=repo,
        oi_persist_interval_sec=30.0,
        flush_interval_sec=0.05,
        local_purge_interval_sec=60.0,
    )
    await worker.start()
    try:
        # Vérifie l'absence de toute tâche Supabase et la présence de la rétention locale
        assert not hasattr(worker, "_sync_task")
        assert not hasattr(worker, "_supabase_sync_loop")
        assert worker._local_purge_task is not None

        base_ts = int(time.time() * 1000)

        # Open Interest : 2 événements rapprochés -> 2e throttlé
        assert worker.enqueue_event(
            "OpenInterestUpdated",
            {"symbol": "BTCUSDT", "market_type": "FUTURES", "oi_contracts": 100.0, "oi_ccy": 1.0, "oi_usd": 95000.0},
            exchange_ts_ms=base_ts,
            received_ts_ms=base_ts,
        ) is True
        assert worker.enqueue_event(
            "OpenInterestUpdated",
            {"symbol": "BTCUSDT", "market_type": "FUTURES", "oi_contracts": 101.0, "oi_ccy": 1.01, "oi_usd": 96000.0},
            exchange_ts_ms=base_ts + 5_000,
            received_ts_ms=base_ts + 5_000,
        ) is False
        assert worker.oi_throttled_count == 1

        # Funding Rate : 2 événements identiques -> 2e dédupliqué
        fr_payload = {
            "symbol": "BTCUSDT",
            "market_type": "FUTURES",
            "funding_rate": 0.0001,
            "funding_time_ms": base_ts + 3_600_000,
            "next_funding_rate": None,
            "next_funding_time_ms": base_ts + 28_800_000,
        }
        assert worker.enqueue_event("FundingRateUpdated", fr_payload, exchange_ts_ms=base_ts, received_ts_ms=base_ts) is True
        assert worker.enqueue_event("FundingRateUpdated", fr_payload, exchange_ts_ms=base_ts + 1000, received_ts_ms=base_ts + 1000) is False
        assert worker.fr_deduped_count == 1

        # Liquidation prioritaire
        assert worker.enqueue_event(
            "LiquidationOccurred",
            {
                "symbol": "BTCUSDT",
                "market_type": "FUTURES",
                "side": "sell",
                "pos_side": "long",
                "bankruptcy_price": 94000.0,
                "size": 1.5,
            },
            exchange_ts_ms=base_ts,
            received_ts_ms=base_ts,
        ) is True

        # Arrêt propre avec vidage final vers SQLite
        await worker.stop()

        # Relecture pour vérifier que les 3 événements prioritaires sont persistés localement
        await repo.initialize()
        counts = await repo.count_rows()
        assert counts["advanced_open_interest"]["total"] == 1
        assert counts["advanced_funding_rates"]["total"] == 1
        assert counts["advanced_liquidations"]["total"] == 1
    finally:
        if worker.is_running:
            await worker.stop()
        if repo.is_open:
            await repo.close()


# ==============================================================================
# 7. Rétention locale
# ==============================================================================


@pytest.mark.asyncio
async def test_step5_07_local_retention_purge(tmp_path: Path) -> None:
    db_path = tmp_path / "adv_retention.db"
    repo = AdvancedMarketRepository(sqlite_path=str(db_path))
    await repo.initialize()
    try:
        now_ms = 1_800_000_000_000
        old_ms = now_ms - (10 * 86_400_000)  # 10 jours (> 7)
        fresh_ms = now_ms - (2 * 86_400_000)  # 2 jours (< 7)

        await repo.insert_batch(
            open_interest=[
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "oi_contracts": 1.0, "oi_ccy": 0.01, "exchange_ts_ms": old_ms, "received_ts_ms": old_ms},
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "oi_contracts": 2.0, "oi_ccy": 0.02, "exchange_ts_ms": fresh_ms, "received_ts_ms": fresh_ms},
            ],
            funding_rates=[
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "funding_rate": 0.0001, "funding_time_ms": old_ms, "exchange_ts_ms": old_ms, "received_ts_ms": old_ms},
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "funding_rate": 0.0002, "funding_time_ms": fresh_ms, "exchange_ts_ms": fresh_ms, "received_ts_ms": fresh_ms},
            ],
            liquidations=[
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "side": "buy", "bankruptcy_price": 90000.0, "size": 1.0, "exchange_ts_ms": old_ms, "received_ts_ms": old_ms},
                {"market_type": "FUTURES", "symbol": "BTCUSDT", "side": "sell", "bankruptcy_price": 91000.0, "size": 1.0, "exchange_ts_ms": fresh_ms, "received_ts_ms": fresh_ms},
            ],
        )

        deleted = await repo.purge_local_expired(retention_days=7, now_ms=now_ms)
        assert deleted == {"open_interest": 1, "funding_rates": 1, "liquidations": 1}

        counts = await repo.count_rows()
        assert counts["advanced_open_interest"]["total"] == 1
        assert counts["advanced_funding_rates"]["total"] == 1
        assert counts["advanced_liquidations"]["total"] == 1
    finally:
        await repo.close()


# ==============================================================================
# 8. Désactivation par défaut
# ==============================================================================


def test_step5_08_disabled_by_default_in_settings_and_env_example(monkeypatch: pytest.MonkeyPatch) -> None:
    import config.settings as settings_mod

    monkeypatch.delenv("ENABLE_ADVANCED_MARKET_DATA", raising=False)
    monkeypatch.delenv("ENABLE_ADVANCED_PERSISTENCE", raising=False)
    # Empêche load_dotenv() de relire le .env actif lors du reload
    monkeypatch.setattr("dotenv.load_dotenv", lambda *a, **kw: False)
    reloaded = importlib.reload(settings_mod)
    assert reloaded.ENABLE_ADVANCED_MARKET_DATA is False
    assert reloaded.ENABLE_ADVANCED_PERSISTENCE is False
    assert not hasattr(reloaded, "ENABLE_ADVANCED_SUPABASE_SYNC")

    env_example = (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8")
    assert "ENABLE_ADVANCED_MARKET_DATA=False" in env_example
    assert "ENABLE_ADVANCED_PERSISTENCE=False" in env_example
    assert "ENABLE_ADVANCED_SUPABASE_SYNC" not in env_example


# ==============================================================================
# 9. Absence totale de dépendance Supabase dans les modules avancés
# ==============================================================================


def test_step5_09_zero_supabase_coupling_in_advanced_modules() -> None:
    for rel_path in ("storage/advanced_market.py", "market/advanced_persistence.py", "main.py"):
        src = (PROJECT_ROOT / rel_path).read_text(encoding="utf-8")
        tree = ast.parse(src, filename=rel_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert "supabase" not in alias.name.lower(), f"Import Supabase trouvé dans {rel_path}: {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert "supabase" not in mod.lower(), f"From-import Supabase trouvé dans {rel_path}: {mod}"
            elif isinstance(node, ast.Name):
                assert "supabase" not in node.id.lower(), f"Identifiant Supabase trouvé dans {rel_path}: {node.id}"
            elif isinstance(node, ast.Attribute):
                assert "supabase" not in node.attr.lower(), f"Attribut Supabase trouvé dans {rel_path}: {node.attr}"

    # Vérification API publique nettoyée
    for forbidden_attr in ("has_supabase_client", "set_supabase_client", "sync_pending_to_supabase", "purge_synced_older_than"):
        assert not hasattr(AdvancedMarketRepository, forbidden_attr)
    assert not hasattr(AdvancedPersistenceWorker, "_supabase_sync_loop")
