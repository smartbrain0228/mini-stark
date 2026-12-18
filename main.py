from __future__ import annotations

import asyncio
from decimal import Decimal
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
    ENABLE_ADVANCED_SUPABASE_SYNC,
    ENABLE_FASTAPI_SERVER,
    ENABLE_LIVE_TRADING,
    ENABLE_LOCAL_SLOT_CONFIGS,
    ENABLE_PAPER_JOURNAL_SYNC,
    ENABLE_PAPER_PERSISTENCE,
    FASTAPI_HOST,
    FASTAPI_PORT,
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
    PAPER_JOURNAL_SYNC_BATCH_SIZE,
    PAPER_JOURNAL_SYNC_INTERVAL_SEC,
    PAPER_SQLITE_BUSY_TIMEOUT_MS,
    PAPER_SQLITE_PATH,
    SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
    SLOT_CONFIG_SQLITE_PATH,
    TRADING_ENVIRONMENT,
)
from config.trading_mode import TradingEnvironment
from market.advanced_persistence import AdvancedPersistenceWorker
from storage.advanced_market import AdvancedMarketRepository
from paper import (
    InMemoryPaperRepository,
    PaperExecutionEngine,
    PaperJournalSyncWorker,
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
    OrderManager,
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
    TradeRepository,
)
from storage.slot_configs import SlotConfigRepository
from storage.supabase import SUPABASE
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
    # 1. STORAGE
    # ==========================================================
    logger.info("Initialisation du stockage...")

    supabase_available = False
    try:
        await SUPABASE.connect()
        supabase_available = await SUPABASE.health_check()
    except Exception as exc:
        logger.warning(f"Connexion à Supabase impossible : {exc}")
        supabase_available = False

    if not supabase_available:
        if ENABLE_PAPER_PERSISTENCE or TRADING_ENVIRONMENT == TradingEnvironment.PAPER:
            logger.warning(
                "Supabase indisponible — poursuite du démarrage en mode Paper Trading local sans Supabase."
            )
        else:
            raise RuntimeError("Connexion à Supabase impossible.")
    else:
        logger.info("Connexion à Supabase établie.")

    trade_repository = TradeRepository()
    signal_repository = SignalRepository()

    from storage.exchange_outbox import ExchangeOutboxRepository, ExchangeSyncWorker

    exchange_outbox = ExchangeOutboxRepository(sqlite_path="data/exchange_journal_outbox.db")
    await exchange_outbox.initialize()
    trade_repository.set_outbox(exchange_outbox)
    exchange_sync_worker: ExchangeSyncWorker | None = None
    if supabase_available:
        exchange_sync_worker = ExchangeSyncWorker(
            outbox=exchange_outbox,
            trade_repository=trade_repository,
        )
        await exchange_sync_worker.start()
    use_local_slot_configs = ENABLE_LOCAL_SLOT_CONFIGS or (
        not supabase_available and (ENABLE_PAPER_PERSISTENCE or TRADING_ENVIRONMENT == TradingEnvironment.PAPER)
    )
    slot_config_repository: SlotConfigRepository | SqliteSlotConfigRepository
    if use_local_slot_configs:
        from storage.sqlite_slot_configs import SqliteSlotConfigRepository

        logger.info(f"Initialisation du SqliteSlotConfigRepository ({SLOT_CONFIG_SQLITE_PATH})...")
        slot_config_repository = SqliteSlotConfigRepository(
            sqlite_path=SLOT_CONFIG_SQLITE_PATH,
            busy_timeout_ms=SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
        )
        await slot_config_repository.initialize()
    else:
        slot_config_repository = SlotConfigRepository()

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
    order_manager = OrderManager(
        demo_gateway=None,
        live_gateway=None,
    )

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
        )
        await okx_adapter.initialize(refresh_instruments=True, start_private_ws=False)
        demo_gateway = okx_gateway

    trade_manager = TradeManager(
        order_manager=order_manager,
        exchange_adapter=okx_adapter,
    )

    execution_engine = ExecutionEngine(
        order_manager=order_manager,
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
    paper_journal_sync_worker: PaperJournalSyncWorker | None = None
    if (
        ENABLE_PAPER_PERSISTENCE
        and ENABLE_PAPER_JOURNAL_SYNC
        and supabase_available
        and isinstance(paper_repository, SqlitePaperRepository)
    ):
        logger.info("Démarrage du PaperJournalSyncWorker...")
        paper_journal_sync_worker = PaperJournalSyncWorker(
            repository=paper_repository,
            interval_sec=PAPER_JOURNAL_SYNC_INTERVAL_SEC,
            batch_size=PAPER_JOURNAL_SYNC_BATCH_SIZE,
        )
        await paper_journal_sync_worker.start()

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

    if slot_config_repository is not None:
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
    else:
        logger.info("Chargement des slots Supabase ignoré (Supabase non connecté en mode Paper local).")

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
                supabase_client=(SUPABASE.client if ENABLE_ADVANCED_SUPABASE_SYNC else None),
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

    api_container = None
    fastapi_server = None
    if ENABLE_FASTAPI_SERVER:
        from api.container import ApiRuntimeContainer
        from api.server import FastApiServerRunner

        logger.info(
            f"Démarrage du serveur FastAPI Read-Only sur http://{FASTAPI_HOST}:{FASTAPI_PORT}..."
        )
        api_container = ApiRuntimeContainer.build(
            trading_read_service=trading_read_service,
            supabase_manager=SUPABASE,
            paper_sqlite_repo=(
                paper_repository if isinstance(paper_repository, SqlitePaperRepository) else None
            ),
            paper_sync_worker=paper_journal_sync_worker,
            exchange_outbox_repo=exchange_outbox,
            exchange_sync_worker=exchange_sync_worker,
            market_data_client=market_data_client,
            spot_ws=spot_ws,
            futures_ws=futures_ws,
            active_environment=TRADING_ENVIRONMENT,
            market_data_provider=MARKET_DATA_PROVIDER,
        )
        fastapi_server = FastApiServerRunner(
            container=api_container,
            host=FASTAPI_HOST,
            port=FASTAPI_PORT,
        )
        await fastapi_server.start()

    logger.info(
        "===== Trading Bot MVP opérationnel et en écoute ====="
    )

    stop_event = asyncio.Event()

    try:
        await stop_event.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        logger.info("Signal d'arrêt reçu.")
    finally:
        logger.info("Arrêt des services...")
        if fastapi_server is not None:
            logger.info("Arrêt du serveur FastAPI Read-Only...")
            await fastapi_server.stop()
        elif api_container is not None:
            await api_container.aclose()
        await telegram_bot.stop()
        if advanced_persistence_worker is not None:
            logger.info("Arrêt du AdvancedPersistenceWorker...")
            await advanced_persistence_worker.stop()
        if market_data_client is not None:
            logger.info("Arrêt du client natif de données OKX...")
            await market_data_client.stop()
        logger.info("Arrêt de MarketStrategyWorker...")
        await market_strategy_worker.stop()
        if exchange_sync_worker is not None:
            logger.info("Arrêt de ExchangeSyncWorker...")
            await exchange_sync_worker.stop()
        elif exchange_outbox.is_open:
            await exchange_outbox.close()
        if paper_journal_sync_worker is not None:
            logger.info("Arrêt du PaperJournalSyncWorker...")
            await paper_journal_sync_worker.stop()
        if isinstance(paper_repository, SqlitePaperRepository):
            logger.info("Fermeture du SqlitePaperRepository...")
            await paper_repository.close()
        if hasattr(slot_config_repository, "close"):
            logger.info("Fermeture du SqliteSlotConfigRepository...")
            await slot_config_repository.close()
        if okx_adapter is not None:
            logger.info("Fermeture de l'adaptateur OKX Demo et du WebSocket privé...")
            await okx_adapter.close()
        else:
            if okx_private_ws is not None:
                await okx_private_ws.stop()
            if okx_lifecycle is not None:
                await okx_lifecycle.close()
            if okx_gateway is not None:
                await okx_gateway.close()
        logger.info("===== Arrêt propre du Trading Bot MVP terminé =====")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
