from __future__ import annotations

import asyncio
from decimal import Decimal
import json
import os
import signal
from typing import Any
from dotenv import load_dotenv

from config.settings import (
    ADVANCED_OI_PERSIST_INTERVAL_SEC,
    ADVANCED_PERSISTENCE_QUEUE_SIZE,
    ADVANCED_RETENTION_DAYS,
    ADVANCED_SQLITE_PATH,
    ENABLE_ADVANCED_MARKET_DATA,
    ENABLE_ADVANCED_PERSISTENCE,
    ENABLE_LIVE_TRADING,
    ENABLE_PAPER_PERSISTENCE,
    MARKET_DATA_PROVIDER,
    EXECUTION_EXCHANGE,
    OKX_BUSINESS_WS_URL,
    OKX_DEMO_API_KEY,
    OKX_DEMO_API_SECRET,
    OKX_DEMO_PASSPHRASE,
    OKX_DEMO_TRADING,
    OKX_PRIVATE_WS_URL,
    OKX_PUBLIC_WS_URL,
    OKX_REST_URL,
    OKX_TD_MODE,
    PAPER_INITIAL_BALANCE,
    PAPER_SQLITE_BUSY_TIMEOUT_MS,
    PAPER_SQLITE_PATH,
    SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
    SLOT_CONFIG_SQLITE_PATH,
    TRADING_ENVIRONMENT,
    TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS,
    TRADING_STATE_SQLITE_PATH,
)
from config.trading_mode import TradingEnvironment
from market.advanced_persistence import AdvancedPersistenceWorker
from storage.advanced_market import AdvancedMarketRepository
from paper import (
    InMemoryPaperRepository,
    PaperExecutionEngine,
    SqlitePaperRepository,
    VirtualBalance,
)
from core.read_service import (
    DemoReadAdapter,
    LiveReadAdapter,
    PaperReadAdapter,
    TradingReadService,
)
from core.slot_orchestrator import (
    SlotOrchestrator,
    SlotRuntimeState,
)
from core.startup import resync_open_positions
from execution import (
    ExecutionEngine,
    PositionManager,
    RiskManager,
    TradeManager,
)
from execution.capital_service import CapitalReportService
from market import (
    AdvancedMarketCache,
    CandleStore,
    MarketCandleEvent,
    MarketStrategyWorker,
    MarketSubscriptionRegistry,
    MarketType,
    OkxPythonMarketDataClient,
    OkxPythonWsAdapter,
    OkxRestCandleClient,
    PriceCache,
)
from strategy.strategy_engine import StrategyEngine
from storage import (
    LogManager,
    SignalRepository,
    SqliteSlotConfigRepository,
    TradeRepository,
)
from telegram import (
    CommandManager,
    NotificationManager,
    TelegramBot,
)
from utils import configure_logger


load_dotenv()


async def main() -> None:
    """
    Point d'entrée principal du Trading Bot.
    """

    configure_logger()

    logger = LogManager()

    logger.info(
        "===== Démarrage du Trading Bot MVP ====="
    )

    # ==========================================================
    # 1. STORAGE (100% SQLite WAL Local)
    # ==========================================================
    logger.info("Initialisation du stockage SQLite WAL local...")

    trade_repository = TradeRepository(
        sqlite_path=TRADING_STATE_SQLITE_PATH,
        busy_timeout_ms=TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS,
    )
    await trade_repository.initialize()

    signal_repository = SignalRepository(
        sqlite_path=TRADING_STATE_SQLITE_PATH,
        busy_timeout_ms=TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS,
    )
    await signal_repository.initialize()

    logger.info(f"Initialisation du SqliteSlotConfigRepository ({SLOT_CONFIG_SQLITE_PATH})...")
    slot_config_repository = SqliteSlotConfigRepository(
        sqlite_path=SLOT_CONFIG_SQLITE_PATH,
        busy_timeout_ms=SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
    )
    await slot_config_repository.initialize()

    # ==========================================================
    # 2. MARKET & GATEWAYS
    # ==========================================================
    logger.info("Initialisation du marché et des caches...")

    spot_gateway = None
    demo_gateway = None
    live_gateway = None

    candle_store = CandleStore()
    price_cache = PriceCache()
    advanced_cache = AdvancedMarketCache()

    # ==========================================================
    # 3. EXECUTION (Séparation stricte PAPER / DEMO / LIVE)
    # ==========================================================
    logger.info("Initialisation du moteur d'exécution...")

    if ENABLE_LIVE_TRADING or TRADING_ENVIRONMENT == TradingEnvironment.LIVE:
        raise RuntimeError(
            "SÉCURITÉ ABORT : Le mode LIVE est strictement désactivé (ENABLE_LIVE_TRADING=False)."
        )

    position_manager = PositionManager()
    risk_manager = RiskManager()

    okx_gateway = None
    okx_lifecycle = None
    okx_private_ws = None
    okx_adapter = None
    okx_sizing_adapter = None

    if TRADING_ENVIRONMENT == TradingEnvironment.DEMO:
        if not OKX_DEMO_TRADING:
            raise RuntimeError("OKX_DEMO_TRADING=1 est obligatoire en mode DEMO ; LIVE est bloqué.")

        from execution.okx_account_preflight import OkxAccountPreflightValidator
        from execution.okx_demo_execution_adapter import OkxDemoExecutionAdapter
        from execution.okx_sizing_adapter import OkxRiskSizingAdapter
        from market.okx_execution_lifecycle_service import OkxExecutionLifecycleService
        from market.okx_futures_gateway import OkxFuturesGateway
        from market.okx_private_ws import OkxPrivateWebSocketClient

        okx_gateway = OkxFuturesGateway(
            api_key=OKX_DEMO_API_KEY,
            api_secret=OKX_DEMO_API_SECRET,
            passphrase=OKX_DEMO_PASSPHRASE,
            base_url=OKX_REST_URL,
            demo=True,
            environment=TradingEnvironment.DEMO,
            simulated_trading=OKX_DEMO_TRADING,
        )
        okx_lifecycle = OkxExecutionLifecycleService(
            trading_mode=TradingEnvironment.DEMO,
            exchange="OKX",
        )
        okx_sizing_adapter = OkxRiskSizingAdapter()
        okx_private_ws = OkxPrivateWebSocketClient(
            api_key=OKX_DEMO_API_KEY,
            api_secret=OKX_DEMO_API_SECRET,
            passphrase=OKX_DEMO_PASSPHRASE,
            url=OKX_PRIVATE_WS_URL,
            prefer_port_443=True,
            demo=True,
            environment=TradingEnvironment.DEMO,
            lifecycle=okx_lifecycle,
            gateway=okx_gateway,
        )
        okx_adapter = OkxDemoExecutionAdapter(
            gateway=okx_gateway,
            lifecycle=okx_lifecycle,
            preflight=OkxAccountPreflightValidator(),
            sizing_adapter=okx_sizing_adapter,
            private_ws=okx_private_ws,
            default_td_mode=OKX_TD_MODE,
            price_cache=price_cache,
        )
        await okx_adapter.initialize(refresh_instruments=True, start_private_ws=False)
        demo_gateway = okx_gateway

    trade_manager = TradeManager(
        exchange_adapter=okx_adapter,
    )

    execution_engine = ExecutionEngine(
        position_manager=position_manager,
        risk_manager=risk_manager,
        trade_manager=trade_manager,
        trade_repository=trade_repository,
        exchange_adapter=okx_adapter,
        okx_adapter=okx_adapter,
        okx_sizing_adapter=okx_sizing_adapter,
        okx_td_mode=OKX_TD_MODE,
        execution_exchange=EXECUTION_EXCHANGE,
    )

    if okx_private_ws is not None and okx_adapter is not None:
        async def _on_okx_ws_reconnect_resync() -> None:
            await okx_adapter.reconcile_pending_orders()
            await execution_engine.reconcile_okx_pending()

        okx_private_ws._on_order_update = execution_engine.on_private_ws_order_update
        okx_private_ws._on_reconnect_resync = _on_okx_ws_reconnect_resync

    # ==========================================================
    # 4. TELEGRAM
    # ==========================================================
    logger.info("Initialisation de Telegram...")

    telegram_bot = TelegramBot()

    command_manager = CommandManager(
        application=telegram_bot.application,
    )
    command_manager.register()

    notification_manager = NotificationManager(
        bot=telegram_bot.bot,
        chat_id=telegram_bot.chat_id,
    )

    # ==========================================================
    # 4bis. PAPER TRADING ENGINE (Purement Virtuel)
    # ==========================================================
    logger.info(f"Initialisation du Paper Engine (Capital initial : {PAPER_INITIAL_BALANCE} USDT)...")

    paper_balance = VirtualBalance(
        account_id="paper-main",
        initial_balance=Decimal(str(PAPER_INITIAL_BALANCE)),
    )
    paper_repository: InMemoryPaperRepository | SqlitePaperRepository
    if ENABLE_PAPER_PERSISTENCE:
        logger.info(f"Initialisation du SqlitePaperRepository ({PAPER_SQLITE_PATH})...")
        paper_repository = SqlitePaperRepository(
            balance=paper_balance,
            sqlite_path=PAPER_SQLITE_PATH,
            busy_timeout_ms=PAPER_SQLITE_BUSY_TIMEOUT_MS,
        )
        await paper_repository.initialize()
    else:
        paper_repository = InMemoryPaperRepository(balance=paper_balance)
    paper_execution_engine = PaperExecutionEngine(
        repository=paper_repository,
    )

    # ==========================================================
    # 5. CORE / SLOT ORCHESTRATOR & CHARGEMENT DES SLOTS
    # ==========================================================
    logger.info("Initialisation de l'orchestrateur de slots...")

    slot_orchestrator = SlotOrchestrator(
        demo_gateway=demo_gateway,
        live_gateway=None,
        execution_engine=execution_engine,
        notification_manager=notification_manager,
        slot_config_repository=slot_config_repository,
        position_manager=position_manager,
        trade_repository=trade_repository,
        signal_repository=signal_repository,
        paper_engine=paper_execution_engine,
        risk_manager=risk_manager,
        price_cache=price_cache,
        advanced_cache=advanced_cache,
        market_data_provider=MARKET_DATA_PROVIDER,
        execution_exchange=EXECUTION_EXCHANGE,
        okx_gateway=okx_gateway,
        exchange_adapter=okx_adapter,
    )
    execution_engine.set_orchestrator(slot_orchestrator)

    logger.info("Chargement des configurations de slots persistées...")
    loaded_states = await slot_orchestrator.load_all_configured_slots(
        slot_config_repository=slot_config_repository
    )
    configured_count = sum(
        1 for st in loaded_states.values() if st == SlotRuntimeState.WAITING_DATA
    )
    logger.info(
        f"Slots configurés chargés en mémoire : {configured_count} / {len(loaded_states)}"
    )

    command_manager.set_orchestrator(slot_orchestrator)
    telegram_bot.register_orchestrator(slot_orchestrator)

    capital_report_service = CapitalReportService(
        orchestrator=slot_orchestrator,
        position_manager=position_manager,
        trade_repository=trade_repository,
        exchange_adapter=okx_adapter,
        demo_gateway=demo_gateway,
        live_gateway=None,
    )
    command_manager.set_capital_service(capital_report_service)

    trading_read_service = TradingReadService(
        paper_adapter=PaperReadAdapter(
            paper_repository=paper_repository,
            paper_engine=paper_execution_engine,
            price_cache=price_cache,
            orchestrator=slot_orchestrator,
        ),
        demo_adapter=DemoReadAdapter(
            demo_gateway=demo_gateway,
            exchange_adapter=okx_adapter,
            position_manager=position_manager,
            trade_repository=trade_repository,
            price_cache=price_cache,
            orchestrator=slot_orchestrator,
        ),
        live_adapter=LiveReadAdapter(
            live_gateway=None,
            position_manager=position_manager,
            trade_repository=trade_repository,
            price_cache=price_cache,
            orchestrator=slot_orchestrator,
        ),
    )
    command_manager.set_trading_read_service(trading_read_service)

    # ==========================================================
    # 5bis. MARKET SUBSCRIPTIONS & WEBSOCKETS MULTIPLEXÉS
    # ==========================================================
    logger.info("Initialisation du registre des flux marché...")
    market_subscription_registry = MarketSubscriptionRegistry()

    loaded_slots = slot_orchestrator.get_loaded_slots()
    for sid, ctx in loaded_slots.items():
        market_subscription_registry.add_slot(ctx.slot, ctx.config)

    spot_streams = market_subscription_registry.get_stream_names(MarketType.SPOT)
    futures_streams = market_subscription_registry.get_stream_names(MarketType.FUTURES)
    logger.info(
        f"[MARKET] Registre initialisé pour {len(loaded_slots)} slots configurés."
    )
    logger.info(f"[SPOT WS] {len(spot_streams)} stream(s) requis : {spot_streams}")
    logger.info(f"[FUTURES WS] {len(futures_streams)} stream(s) requis : {futures_streams}")

    # Initialisation du StrategyEngine et du MarketStrategyWorker
    strategy_engine = StrategyEngine()
    market_strategy_worker = MarketStrategyWorker(
        candle_store=candle_store,
        strategy_engine=strategy_engine,
        orchestrator=slot_orchestrator,
        spot_gateway=spot_gateway,
        futures_gateway=live_gateway,
        market_data_provider=MARKET_DATA_PROVIDER,
        advanced_cache=advanced_cache,
    )
    market_strategy_worker.register_slots(loaded_slots.values())

    async def on_market_candle(event: MarketCandleEvent) -> None:
        """
        Sink central des bougies clôturées OKX Python.
        Transmet directement l'événement au MarketStrategyWorker via sa file asynchrone.
        """
        await market_strategy_worker.enqueue_candle(event)

    logger.info("[MARKET] Mode OKX_PYTHON natif sélectionné.")
    okx_python_client = OkxPythonMarketDataClient(
        registry=market_subscription_registry,
        price_cache=price_cache,
        candle_store=candle_store,
        advanced_cache=advanced_cache,
        event_callback=on_market_candle,
        rest_client=OkxRestCandleClient(base_url=OKX_REST_URL),
        business_url=OKX_BUSINESS_WS_URL,
        public_url=OKX_PUBLIC_WS_URL,
    )
    slot_orchestrator.set_market_data_client(okx_python_client)
    market_strategy_worker.set_market_data_client(okx_python_client)
    spot_ws = OkxPythonWsAdapter(okx_python_client, MarketType.SPOT)
    futures_ws = OkxPythonWsAdapter(okx_python_client, MarketType.FUTURES)
    market_data_client: Any = okx_python_client
    advanced_persistence_worker: AdvancedPersistenceWorker | None = None
    if ENABLE_ADVANCED_MARKET_DATA:
        if ENABLE_ADVANCED_PERSISTENCE:
            adv_repo = AdvancedMarketRepository(
                sqlite_path=ADVANCED_SQLITE_PATH,
            )
            advanced_persistence_worker = AdvancedPersistenceWorker(
                repository=adv_repo,
                queue_size=ADVANCED_PERSISTENCE_QUEUE_SIZE,
                oi_persist_interval_sec=float(ADVANCED_OI_PERSIST_INTERVAL_SEC),
                retention_days=ADVANCED_RETENTION_DAYS,
            )
        okx_python_client.set_advanced_event_callback(
            advanced_persistence_worker.enqueue_event
            if advanced_persistence_worker is not None
            else None
        )

    command_manager.set_dependencies(
        orchestrator=slot_orchestrator,
        execution_engine=execution_engine,
        position_manager=position_manager,
        trade_repository=trade_repository,
        signal_repository=signal_repository,
        capital_service=capital_report_service,
        demo_gateway=demo_gateway,
        live_gateway=live_gateway,
        spot_gateway=spot_gateway,
        spot_ws=spot_ws,
        futures_ws=futures_ws,
        registry=market_subscription_registry,
        worker=market_strategy_worker,
    )

    # ==========================================================
    # 6. RESYNCHRONISATION DES POSITIONS OUVERTES
    # ==========================================================
    logger.info("Vérification et resynchronisation des positions...")

    restored_count = await resync_open_positions(
        trade_repository=trade_repository,
        position_manager=position_manager,
        exchange_adapter=okx_adapter,
        orchestrator=slot_orchestrator,
        demo_gateway=demo_gateway,
        live_gateway=None,
    )
    logger.info(f"Positions ouvertes restaurées : {restored_count}")

    # ==========================================================
    # 7. DÉMARRAGE DES SERVICES & BOUCLE ACTIVE
    # ==========================================================
    if okx_private_ws is not None:
        logger.info("Démarrage du WebSocket privé OKX Demo (account, positions, orders)...")
        ws_ready = await okx_private_ws.start(wait_ready_timeout=12.0)
        if ws_ready:
            logger.info("WebSocket privé OKX Demo authentifié et souscriptions actives.")
        else:
            logger.warning(
                "WebSocket privé OKX Demo en attente de reconnexion arrière-plan — "
                "réconciliation REST complémentaire active."
            )

    logger.info("Démarrage du MarketStrategyWorker...")
    await market_strategy_worker.start()

    logger.info("Démarrage du client natif de données OKX...")
    await market_data_client.start()
    if advanced_persistence_worker is not None:
        logger.info(f"Démarrage du AdvancedPersistenceWorker (SQLite={ADVANCED_SQLITE_PATH})...")
        await advanced_persistence_worker.start()
    ticker_instruments = [
        {"market_type": sub.market_type.value, "symbol": sub.symbol}
        for sub in market_subscription_registry.get_required_subscriptions()
    ]
    # Dédupliquer les instruments ticker
    seen_tkr: set[tuple[str, str]] = set()
    unique_tkr: list[dict[str, str]] = []
    for item in ticker_instruments:
        k = (item["market_type"], item["symbol"])
        if k not in seen_tkr:
            seen_tkr.add(k)
            unique_tkr.append(item)
    if unique_tkr:
        await market_data_client.sync_ticker_subscriptions(unique_tkr)
    await market_data_client.sync_subscriptions()
    if ENABLE_ADVANCED_MARKET_DATA:
        await market_data_client.sync_advanced_subscriptions(
            sorted({item["symbol"] for item in unique_tkr})
        )

    logger.info("Démarrage de Telegram...")
    await telegram_bot.start()

    health_server: _MinimalHealthServer | None = None
    raw_port = os.environ.get("PORT", "").strip()
    if raw_port:
        health_port = _parse_render_port(raw_port)
        health_server = await _start_health_server(port=health_port, host="0.0.0.0")
        logger.info(f"Serveur HTTP de santé démarré sur http://0.0.0.0:{health_port} (/ et /health).")

    logger.info(
        "===== Trading Bot MVP opérationnel et en écoute ====="
    )

    stop_event = asyncio.Event()
    _register_shutdown_signals(stop_event, logger)
    shutdown_done = False

    try:
        await stop_event.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        logger.info("Signal d'arrêt reçu.")
    finally:
        if not shutdown_done:
            shutdown_done = True
            logger.info("Arrêt des services...")
            shutdown_steps: list[tuple[str, Any, str]] = [
                ("Arrêt du serveur HTTP de santé", health_server, "stop"),
                ("Arrêt de Telegram", telegram_bot, "stop"),
                (
                    "Arrêt du AdvancedPersistenceWorker",
                    advanced_persistence_worker,
                    "stop",
                ),
                (
                    "Arrêt du client natif de données OKX",
                    market_data_client,
                    "stop",
                ),
                ("Arrêt de MarketStrategyWorker", market_strategy_worker, "stop"),
                (
                    "Fermeture du SqlitePaperRepository",
                    paper_repository if isinstance(paper_repository, SqlitePaperRepository) else None,
                    "close",
                ),
                ("Fermeture du SqliteSlotConfigRepository", slot_config_repository, "close"),
                ("Fermeture du SignalRepository SQLite", signal_repository, "close"),
                ("Fermeture du TradeRepository SQLite", trade_repository, "close"),
            ]
            if okx_adapter is not None:
                shutdown_steps.append(
                    ("Fermeture de l'adaptateur OKX Demo et du WebSocket privé", okx_adapter, "close")
                )
            else:
                shutdown_steps.extend(
                    [
                        ("Arrêt du WebSocket privé OKX Demo", okx_private_ws, "stop"),
                        ("Fermeture du service lifecycle OKX Demo", okx_lifecycle, "close"),
                        ("Fermeture de la passerelle OKX Demo", okx_gateway, "close"),
                    ]
                )
            await _safe_shutdown_sequence(shutdown_steps, logger)
            logger.info("===== Arrêt propre du Trading Bot MVP terminé =====")


async def _safe_shutdown_sequence(
    steps: list[tuple[str, Any, str]],
    logger: Any,
) -> list[tuple[str, Exception]]:
    """
    Exécute séquentiellement les étapes d'arrêt/fermeture en isolant chaque erreur.
    Évite les doubles fermetures sur un même objet et journalise chaque exception.
    """
    import inspect

    closed_keys: set[tuple[int, str]] = set()
    errors: list[tuple[str, Exception]] = []
    for label, target, method_name in steps:
        if target is None:
            continue
        key = (id(target), method_name)
        if key in closed_keys:
            continue
        closed_keys.add(key)
        method = getattr(target, method_name, None)
        if method is None:
            continue
        try:
            logger.info(f"{label}...")
            result = method()
            if inspect.isawaitable(result):
                await result
        except Exception as exc:
            errors.append((label, exc))
            logger.error(f"Erreur pendant '{label}' : {exc}", exc_info=True)
    return errors


def _parse_render_port(raw_port: str) -> int:
    """Valide le port TCP fourni par la variable d'environnement PORT."""
    try:
        port = int(str(raw_port).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Variable PORT invalide : {raw_port!r}") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"Variable PORT hors plage [1, 65535] : {port}")
    return port


class _MinimalHealthServer:
    """Serveur HTTP minimal stdlib (`asyncio.start_server`) pour Render Web Service."""

    def __init__(self, server: asyncio.AbstractServer, host: str, port: int) -> None:
        self._server = server
        self.host = host
        self.port = port
        self._stopped = False

    async def stop(self) -> None:
        """Arrête proprement le serveur HTTP une seule fois."""
        if self._stopped:
            return
        self._stopped = True
        self._server.close()
        await self._server.wait_closed()


async def _start_health_server(
    *,
    port: int,
    host: str = "0.0.0.0",
) -> _MinimalHealthServer:
    """Démarre un endpoint HTTP non bloquant répondant 200 OK sur `/` et `/health`."""

    async def _handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not raw_line:
                return
            parts = raw_line.decode("ascii", errors="replace").strip().split()
            method = parts[0].upper() if len(parts) >= 1 else "GET"
            raw_path = parts[1].split("?", 1)[0] if len(parts) >= 2 else "/"

            # Consomme les headers restants sans bloquer.
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                if not line or line in (b"\r\n", b"\n"):
                    break

            if raw_path == "/":
                status_line = "HTTP/1.1 200 OK"
                payload = {"status": "ok", "service": "mini-stark"}
            elif raw_path == "/health":
                status_line = "HTTP/1.1 200 OK"
                payload = {"status": "alive", "process": "running"}
            else:
                status_line = "HTTP/1.1 404 Not Found"
                payload = {"status": "not_found"}

            body = json.dumps(payload).encode("utf-8")
            response_head = (
                f"{status_line}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(response_head)
            if method != "HEAD":
                writer.write(body)
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(_handle_client, host=host, port=port)
    bound_port = server.sockets[0].getsockname()[1] if server.sockets else port
    return _MinimalHealthServer(server=server, host=host, port=bound_port)


def _register_shutdown_signals(stop_event: asyncio.Event, logger: Any) -> None:
    """Branche SIGTERM et SIGINT sur `stop_event.set()` (compatible Linux et Windows)."""
    loop = asyncio.get_running_loop()

    def _trigger(sig_name: str) -> None:
        if not stop_event.is_set():
            logger.info(f"Signal système reçu ({sig_name}) — arrêt propre demandé.")
            stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _trigger, sig.name)
        except NotImplementedError:
            # Windows : add_signal_handler n'est pas implémenté.
            def _win_handler(_signum: int, _frame: Any, _name: str = sig.name) -> None:
                loop.call_soon_threadsafe(_trigger, _name)

            try:
                signal.signal(sig, _win_handler)
            except (ValueError, OSError):
                pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
