from __future__ import annotations

import asyncio
from collections import deque
import logging
from typing import Any

from telegram import Bot, Update
from telegram.error import (
    BadRequest,
    Conflict,
    InvalidToken,
    NetworkError,
    RetryAfter,
    TimedOut,
)
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ContextTypes,
)
from telegram.request import HTTPXRequest

from config.settings import (
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    TELEGRAM_MODE,
    TELEGRAM_WEBHOOK_SECRET,
    TELEGRAM_WEBHOOK_URL,
    validate_telegram_webhook_config,
)

logger = logging.getLogger(__name__)



class TelegramBot:
    """
    Centre de contrôle Telegram.

    Responsable de :
    - configurer le transport HTTP robuste (HTTPXRequest) ;
    - créer l'Application et le Bot Telegram partagé ;
    - enregistrer un error handler global pour isoler les erreurs réseau ;
    - gérer le cycle de vie du polling et les callbacks.
    """

    def __init__(
        self,
        *,
        connect_timeout: float = 15.0,
        read_timeout: float = 15.0,
        write_timeout: float = 15.0,
        pool_timeout: float = 10.0,
        polling_timeout: int = 15,
        init_max_attempts: int = 3,
        mode: str | None = None,
        webhook_url: str | None = None,
        webhook_secret: str | None = None,
        dedup_max_size: int = 500,
        pending_queue_max_size: int = 100,
        concurrent_updates: int | bool = 8,
        drain_timeout: float = 10.0,
        active_tasks_timeout: float = 10.0,
    ) -> None:

        self._chat_id = TELEGRAM_CHAT_ID
        self._mode = (mode if mode is not None else TELEGRAM_MODE).strip().lower()
        if self._mode not in ("polling", "webhook"):
            raise ValueError(f"Mode Telegram invalide : {self._mode!r} (attendu 'polling' ou 'webhook').")
        self._webhook_url = (webhook_url if webhook_url is not None else TELEGRAM_WEBHOOK_URL).strip()
        self._webhook_secret = (webhook_secret if webhook_secret is not None else TELEGRAM_WEBHOOK_SECRET).strip()
        self._polling_timeout = max(5, int(polling_timeout))
        self._init_max_attempts = max(1, int(init_max_attempts))
        self._initialized = False
        self._polling_active = False
        self._webhook_ready = False
        self._dedup_max_size = max(10, int(dedup_max_size))
        self._seen_update_ids: set[int] = set()
        self._seen_update_order: deque[int] = deque()
        self._pending_updates: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=max(1, int(pending_queue_max_size))
        )
        # Tampon de sécurité uniquement pour une update déjà dépilée si la file est pleine à l'annulation.
        self._requeue_buffer: deque[dict[str, Any]] = deque()
        self._drain_timeout = max(0.05, float(drain_timeout))
        self._active_tasks_timeout = max(0.05, float(active_tasks_timeout))
        if isinstance(concurrent_updates, bool):
            self._max_concurrent_updates = 8 if concurrent_updates else 1
            ptb_concurrent: int | bool = self._max_concurrent_updates if concurrent_updates else False
        else:
            self._max_concurrent_updates = max(1, int(concurrent_updates))
            ptb_concurrent = self._max_concurrent_updates
        self._webhook_semaphore = asyncio.Semaphore(self._max_concurrent_updates)
        self._webhook_worker_task: asyncio.Task[None] | None = None
        self._active_update_tasks: set[asyncio.Task[Any]] = set()
        self._webhook_stopping = False

        # Pool dédié aux appels API et notifications sortantes (send_message, edit_message, get_me)
        self._request = HTTPXRequest(
            connection_pool_size=16,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            write_timeout=write_timeout,
            pool_timeout=pool_timeout,
        )

        # Pool dédié au long-polling entrant (Updater / getUpdates).
        # Sans get_updates_request explicite, python-telegram-bot crée un second HTTPXRequest
        # avec connect_timeout=5.0s / read_timeout=5.0s par défaut, ce qui échoue lorsque la
        # résolution DNS + handshake TLS vers api.telegram.org dépasse 5s (~12-18s observés).
        self._get_updates_request = HTTPXRequest(
            connection_pool_size=4,
            connect_timeout=max(connect_timeout, 20.0),
            read_timeout=max(read_timeout, float(self._polling_timeout) + 15.0),
            write_timeout=max(write_timeout, 20.0),
            pool_timeout=pool_timeout,
        )

        self.application = (
            Application.builder()
            .token(TELEGRAM_BOT_TOKEN)
            .request(self._request)
            .get_updates_request(self._get_updates_request)
            .concurrent_updates(ptb_concurrent)
            .build()
        )

        # Instance Bot partagée avec le pool sortant
        self.bot = self.application.bot

        # Enregistrement de l'error handler global
        self.application.add_error_handler(self._global_error_handler)

    @property
    def is_initialized(self) -> bool:
        return self._initialized

    @property
    def mode(self) -> str:
        return self._mode

    @property
    def is_webhook_ready(self) -> bool:
        return self._webhook_ready

    @property
    def is_polling(self) -> bool:
        return bool(
            self._polling_active
            and self.application.updater is not None
            and self.application.updater.running
        )

    def _is_duplicate_update(self, update_id: int | None) -> bool:
        if update_id is None:
            return False
        if update_id in self._seen_update_ids:
            return True
        if len(self._seen_update_order) >= self._dedup_max_size:
            oldest = self._seen_update_order.popleft()
            self._seen_update_ids.discard(oldest)
        self._seen_update_order.append(update_id)
        self._seen_update_ids.add(update_id)
        return False

    async def process_webhook_update(self, payload: dict[str, Any]) -> bool:
        """Traite une update JSON Telegram via l'Application existante."""
        if not isinstance(payload, dict):
            return False
        update = Update.de_json(payload, self.bot)
        if update is None:
            return False
        await self.application.process_update(update)
        return True

    async def enqueue_webhook_update(self, payload: dict[str, Any]) -> str:
        """
        Point d'entrée PASSIF du webhook HTTP :
        - ne traite JAMAIS la commande en ligne ;
        - déduplique `update_id` de façon bornée ;
        - place la mise à jour dans la file asynchrone bornée FIFO en mémoire ;
        - retourne immédiatement 'duplicate', 'queued' ou 'queue_full' (HTTP 503).

        NOTE : la file est en mémoire vive (sans broker externe) : un HTTP 200 confirme
        l'acceptation en mémoire et ne garantit pas la persistance face à un crash brutal / SIGKILL.
        """
        raw_uid = payload.get("update_id") if isinstance(payload, dict) else None
        update_id: int | None = raw_uid if isinstance(raw_uid, int) and not isinstance(raw_uid, bool) else None
        if self._is_duplicate_update(update_id):
            logger.debug("Telegram webhook update dupliquée ignorée (update_id=%s).", update_id)
            return "duplicate"

        try:
            self._pending_updates.put_nowait(payload)
            return "queued"
        except asyncio.QueueFull:
            # Libère l'update_id pour permettre un retry ultérieur par Telegram.
            if update_id is not None:
                self._seen_update_ids.discard(update_id)
                try:
                    self._seen_update_order.remove(update_id)
                except ValueError:
                    pass
            logger.warning("Telegram webhook queue saturée : retour 503 demandé pour retry.")
            return "queue_full"

    async def _run_single_update(self, payload: dict[str, Any]) -> None:
        """Exécute une update en tâche bornée par le sémaphore de concurrence."""
        try:
            await self.process_webhook_update(payload)
        except Exception as exc:
            logger.error("Erreur lors du traitement d'une update Telegram : %s", exc, exc_info=True)
        finally:
            self._webhook_semaphore.release()

    def _spawn_update_task(self, payload: dict[str, Any]) -> asyncio.Task[None]:
        task = asyncio.create_task(self._run_single_update(payload))
        self._active_update_tasks.add(task)
        task.add_done_callback(self._active_update_tasks.discard)
        return task

    async def _webhook_worker_loop(self) -> None:
        """Worker asynchrone indépendant qui dépile la file webhook en FIFO."""
        while not self._webhook_stopping:
            from_buffer = False
            if self._requeue_buffer:
                payload = self._requeue_buffer.popleft()
                from_buffer = True
            else:
                try:
                    payload = await self._pending_updates.get()
                except asyncio.CancelledError:
                    break
            try:
                await self._webhook_semaphore.acquire()
                self._spawn_update_task(payload)
            except asyncio.CancelledError:
                # Préserve l'update déjà dépilée même si la file est strictement pleine (100/100)
                if from_buffer:
                    self._requeue_buffer.appendleft(payload)
                else:
                    try:
                        self._pending_updates.put_nowait(payload)
                    except asyncio.QueueFull:
                        self._requeue_buffer.appendleft(payload)
                        logger.warning(
                            "File webhook pleine à l'annulation : update préservée dans le tampon de réinsertion."
                        )
                raise
            finally:
                if not from_buffer:
                    self._pending_updates.task_done()

    def start_webhook_worker(self) -> None:
        """Démarre le worker asynchrone indépendant s'il n'est pas déjà actif."""
        if self._webhook_worker_task is None or self._webhook_worker_task.done():
            self._webhook_stopping = False
            self._webhook_worker_task = asyncio.create_task(self._webhook_worker_loop())

    async def drain_pending_updates(self) -> int:
        """Traite dans l'ordre FIFO les updates du tampon de réinsertion puis de la file."""
        processed = 0
        while self._requeue_buffer:
            payload = self._requeue_buffer.popleft()
            try:
                await self.process_webhook_update(payload)
                processed += 1
            except asyncio.CancelledError:
                self._requeue_buffer.appendleft(payload)
                raise
            except Exception as exc:
                logger.error("Erreur lors du traitement d'une update réinsérée : %s", exc, exc_info=True)
        while not self._pending_updates.empty():
            payload = self._pending_updates.get_nowait()
            try:
                await self.process_webhook_update(payload)
                processed += 1
            except asyncio.CancelledError:
                self._requeue_buffer.appendleft(payload)
                raise
            except Exception as exc:
                logger.error("Erreur lors du traitement d'une update en file : %s", exc, exc_info=True)
            finally:
                self._pending_updates.task_done()
        return processed

    async def start(
        self,
    ) -> None:
        """
        Démarre le bot Telegram en mode `polling` (défaut local) ou `webhook` (Render Free).
        En mode webhook, ne lance pas `start_polling()` et valide URL + secret avant tout enregistrement.
        """
        if self._mode == "webhook":
            validate_telegram_webhook_config(
                mode=self._mode,
                webhook_url=self._webhook_url,
                webhook_secret=self._webhook_secret,
            )

        if self._initialized and self.application.running:
            if self._mode == "webhook" and not self._webhook_ready:
                await self.bot.set_webhook(
                    url=self._webhook_url,
                    secret_token=self._webhook_secret,
                    drop_pending_updates=False,
                )
                self._webhook_ready = True
                await self.drain_pending_updates()
            return

        last_exc: Exception | None = None
        for attempt in range(1, self._init_max_attempts + 1):
            try:
                if not getattr(self.application, "_initialized", False):
                    await asyncio.wait_for(self.application.initialize(), timeout=40.0)
                self._initialized = True
                break
            except InvalidToken:
                raise
            except (TimedOut, NetworkError, asyncio.TimeoutError) as exc:
                last_exc = exc
                logger.warning(
                    "Telegram initialize() tentative %d/%d échouée (%s: %s)",
                    attempt,
                    self._init_max_attempts,
                    type(exc).__name__,
                    exc,
                )
                if attempt < self._init_max_attempts:
                    await asyncio.sleep(min(2.0 * attempt, 5.0))

        if not self._initialized:
            logger.error(
                "Telegram non initialisé après %d tentatives (%s). Notifications sortantes conservées.",
                self._init_max_attempts,
                last_exc,
            )
            return

        if not self.application.running:
            await asyncio.wait_for(self.application.start(), timeout=15.0)

        if self._mode == "webhook":
            try:
                await asyncio.wait_for(
                    self.bot.set_webhook(
                        url=self._webhook_url,
                        secret_token=self._webhook_secret,
                        drop_pending_updates=False,
                    ),
                    timeout=30.0,
                )
                self._webhook_ready = True
                self.start_webhook_worker()
                logger.info(
                    "Telegram webhook enregistré (worker indépendant démarré, file=%d).",
                    self._pending_updates.qsize(),
                )
            except (TimedOut, NetworkError, asyncio.TimeoutError) as exc:
                self._webhook_ready = False
                logger.error(
                    "Échec d'enregistrement du webhook Telegram : %s",
                    type(exc).__name__,
                )
            return

        if self.application.updater is not None and not self.application.updater.running:
            try:
                await asyncio.wait_for(
                    self.application.updater.start_polling(
                        timeout=self._polling_timeout,
                        bootstrap_retries=2,
                    ),
                    timeout=45.0,
                )
                self._polling_active = self.application.updater.running
                logger.info(
                    "Telegram polling entrant démarré (@%s).",
                    getattr(self.bot, "username", "unknown"),
                )
            except Conflict as exc:
                self._polling_active = False
                logger.error(
                    "Telegram polling non démarré (conflit d'instance active) : %s",
                    exc,
                )
            except (TimedOut, NetworkError, asyncio.TimeoutError) as exc:
                self._polling_active = False
                logger.error(
                    "Telegram polling entrant en timeout au démarrage : %s (%s)",
                    type(exc).__name__,
                    exc,
                )

    async def stop_accepting_updates(self) -> None:
        """
        Arrête le worker webhook, draine les updates acceptées en file/tampon et termine
        ou annule explicitement toutes les tâches actives AVANT fermeture de l'Application/HTTPX.
        """
        self._webhook_stopping = True
        self._webhook_ready = False

        if self._webhook_worker_task is not None and not self._webhook_worker_task.done():
            self._webhook_worker_task.cancel()
            try:
                await asyncio.wait_for(self._webhook_worker_task, timeout=5.0)
            except asyncio.CancelledError:
                pass
            except asyncio.TimeoutError:
                logger.warning("Timeout lors de l'arrêt du worker webhook Telegram.")
            except Exception as exc:
                logger.warning("Erreur lors de l'arrêt du worker webhook Telegram : %s", exc)
        self._webhook_worker_task = None

        # Drainage FIFO des mises à jour déjà acceptées (tampon de réinsertion + file mémoire)
        if self._mode == "webhook" and (self._requeue_buffer or not self._pending_updates.empty()):
            try:
                await asyncio.wait_for(self.drain_pending_updates(), timeout=self._drain_timeout)
            except asyncio.TimeoutError:
                remaining_count = len(self._requeue_buffer) + self._pending_updates.qsize()
                logger.warning(
                    "Timeout (%.2fs) lors du drainage Telegram : %d update(s) en attente non traitée(s).",
                    self._drain_timeout,
                    remaining_count,
                )
            except Exception as exc:
                logger.warning("Erreur lors du drainage final des updates Telegram : %s", exc)

        # Attente bornée des tâches actives puis annulation explicite si timeout dépassé
        if self._active_update_tasks:
            pending_tasks = list(self._active_update_tasks)
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(*pending_tasks, return_exceptions=True),
                    timeout=self._active_tasks_timeout,
                )
                for res in results:
                    if isinstance(res, Exception) and not isinstance(res, asyncio.CancelledError):
                        logger.warning("Tâche callback Telegram terminée avec erreur : %s", res)
            except asyncio.TimeoutError:
                still_running = [t for t in pending_tasks if not t.done()]
                logger.warning(
                    "Timeout (%.2fs) : annulation explicite de %d tâche(s) Telegram encore active(s).",
                    self._active_tasks_timeout,
                    len(still_running),
                )
                for task in still_running:
                    task.cancel()
                cancel_results = await asyncio.gather(*still_running, return_exceptions=True)
                for res in cancel_results:
                    if isinstance(res, Exception) and not isinstance(res, asyncio.CancelledError):
                        logger.warning("Erreur pendant l'annulation d'une tâche Telegram : %s", res)

    async def stop(
        self,
    ) -> None:
        """
        Arrête proprement l'écoute et l'application Telegram sans bloquer.
        """
        await self.stop_accepting_updates()

        try:
            if (
                self.application.updater is not None
                and self.application.updater.running
            ):
                await asyncio.wait_for(self.application.updater.stop(), timeout=15.0)
        except Exception as exc:
            logger.warning("Erreur lors de l'arrêt de Telegram Updater : %s", exc)
        finally:
            self._polling_active = False

        try:
            if self.application.running:
                await asyncio.wait_for(self.application.stop(), timeout=10.0)
        except Exception as exc:
            logger.warning("Erreur lors de l'arrêt de Telegram Application : %s", exc)

        try:
            if getattr(self.application, "_initialized", False):
                await asyncio.wait_for(self.application.shutdown(), timeout=10.0)
        except Exception as exc:
            logger.warning("Erreur lors du shutdown de Telegram Application : %s", exc)
        finally:
            self._initialized = False
            self._webhook_ready = False
            # IMPORTANT : ne jamais appeler delete_webhook() en mode webhook,
            # sinon Render Free ne pourra plus recevoir de requête Telegram pour se réveiller.


    async def get_me(
        self,
    ):
        """
        Vérifie que le bot Telegram est accessible.
        """

        return await self.bot.get_me()

    @property
    def chat_id(
        self,
    ) -> str:
        """
        Retourne le Chat ID Telegram.
        """

        return self._chat_id

    def register_orchestrator(self, orchestrator: Any) -> None:
        """
        Associe le SlotOrchestrator pour traiter les callbacks d'exécution manuelle.
        """
        from telegram.auth import is_authorized, require_auth
        from telegram.ext import CallbackQueryHandler

        self.orchestrator = orchestrator
        self.application.add_handler(
            CallbackQueryHandler(require_auth(self._handle_manual_callback), pattern="^manual_")
        )

    async def _handle_manual_callback(self, update: Any, context: Any) -> None:
        """
        Traite la réponse de l'utilisateur sur un signal MANUAL (CONFIRMER ou REJETER).
        """
        from telegram.auth import is_authorized

        query = update.callback_query
        if query is None or query.data is None:
            return

        # Sécurité : vérification centralisée que l'expéditeur est l'utilisateur autorisé
        if not is_authorized(update, self._chat_id):
            await query.answer("Accès non autorisé.", show_alert=True)
            return

        data = query.data
        orchestrator = getattr(self, "orchestrator", None)

        if orchestrator is None:
            await query.answer("Orchestrateur indisponible.", show_alert=True)
            return

        if data.startswith("manual_confirm:"):
            pending_id = data.split(":", 1)[1]
            # Acquittement immédiat du clic Telegram AVANT l'exécution métier
            try:
                await query.answer("⏳ Traitement de votre confirmation…")
            except Exception:
                pass
            try:
                outcome = await orchestrator.confirm_manual_signal(pending_id)
            except Exception:
                logger.exception(
                    f"Erreur non récupérable lors de confirm_manual_signal(pending_id={pending_id})."
                )
                if query.message:
                    try:
                        await query.edit_message_text(
                            text=(
                                f"{query.message.text}\n\n"
                                "⚠️ <b>Erreur technique — l'entrée n'a PAS été envoyée.</b>"
                            ),
                            parse_mode="HTML",
                            reply_markup=None,
                        )
                    except Exception:
                        pass
                return

            has_message = bool(getattr(outcome, "message", None))
            if bool(outcome):
                if query.message:
                    try:
                        await query.edit_message_text(
                            text=f"{query.message.text}\n\n✅ <b>SIGNAL CONFIRMÉ ET EXÉCUTÉ</b>",
                            parse_mode="HTML",
                            reply_markup=None,
                        )
                    except Exception as exc:
                        logger.error(f"Erreur lors de l'édition du message Telegram confirmé : {exc}")
            elif has_message:
                outcome_message = outcome.message  # type: ignore[union-attr]
                if query.message:
                    try:
                        await query.edit_message_text(
                            text=outcome_message,
                            parse_mode="HTML",
                            reply_markup=None,
                        )
                    except Exception as exc:
                        logger.error(f"Erreur lors de l'édition du message Telegram de refus capital : {exc}")
            else:
                if query.message:
                    try:
                        await query.edit_message_text(
                            text=(
                                f"{query.message.text}\n\n"
                                f"⚠️ <b>SIGNAL MANUAL INVALIDÉ</b>\n"
                                f"Le signal n'est plus valide au moment de la confirmation.\n"
                                f"Aucune position n'a été ouverte."
                            ),
                            parse_mode="HTML",
                            reply_markup=None,
                        )
                    except Exception as exc:
                        logger.error(f"Erreur lors de l'invalidation du message Telegram : {exc}")

        elif data.startswith("manual_reject:"):
            pending_id = data.split(":", 1)[1]
            try:
                await query.answer("⏳ Rejet en cours…")
            except Exception:
                pass
            rejected = await orchestrator.reject_manual_signal(pending_id)
            if rejected:
                if query.message:
                    try:
                        await query.edit_message_text(
                            text=f"{query.message.text}\n\n❌ <b>SIGNAL REJETÉ PAR L'UTILISATEUR</b>",
                            parse_mode="HTML",
                            reply_markup=None,
                        )
                    except Exception as exc:
                        logger.error(f"Erreur lors de l'édition du message Telegram rejeté : {exc}")
            else:
                if query.message:
                    try:
                        await query.edit_message_reply_markup(reply_markup=None)
                    except Exception:
                        pass

    async def _global_error_handler(
        self,
        update: object,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Gestionnaire d'erreurs global Telegram :
        - isole les erreurs réseau/timeouts transitoires pour éviter les plantages ;
        - journalise précisément la nature de l'incident sans exposer de données sensibles.
        """
        error = context.error
        if error is None:
            return

        if isinstance(error, (TimedOut, NetworkError)):
            logger.warning(
                f"Telegram [Réseau/Timeout transitoire] : {error.__class__.__name__} ({error})"
            )
            return

        if isinstance(error, BadRequest):
            if "Message is not modified" in str(error):
                return
            logger.warning(f"Telegram [BadRequest] : {error}")
            return

        if isinstance(error, RetryAfter):
            logger.warning(
                f"Telegram [Flood Control] : Attente requise de {error.retry_after}s ({error})"
            )
            return

        if isinstance(error, Conflict):
            logger.error(
                f"Telegram [Conflit] : Une autre instance du bot tourne déjà ({error})."
            )
            return

        if isinstance(error, InvalidToken):
            logger.critical(f"Telegram [Token Invalide] : {error}")
            return

        logger.error(
            f"Telegram [Erreur non gérée] : {error.__class__.__name__}: {error}",
            exc_info=error,
        )
