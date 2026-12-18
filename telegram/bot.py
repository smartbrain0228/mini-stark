from __future__ import annotations

import asyncio
import logging
from typing import Any

from telegram import Bot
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
        connect_timeout: float = 30.0,
        read_timeout: float = 30.0,
        write_timeout: float = 30.0,
        pool_timeout: float = 15.0,
        polling_timeout: int = 15,
        init_max_attempts: int = 3,
    ) -> None:

        self._chat_id = TELEGRAM_CHAT_ID
        self._polling_timeout = max(5, int(polling_timeout))
        self._init_max_attempts = max(1, int(init_max_attempts))
        self._initialized = False
        self._polling_active = False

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
            connect_timeout=connect_timeout,
            read_timeout=max(read_timeout, float(self._polling_timeout) + 15.0),
            write_timeout=write_timeout,
            pool_timeout=pool_timeout,
        )

        self.application = (
            Application.builder()
            .token(TELEGRAM_BOT_TOKEN)
            .request(self._request)
            .get_updates_request(self._get_updates_request)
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
    def is_polling(self) -> bool:
        return bool(
            self._polling_active
            and self.application.updater is not None
            and self.application.updater.running
        )

    async def start(
        self,
    ) -> None:
        """
        Démarre le bot Telegram et lance l'écoute des messages (polling)
        avec gestion bornée des timeouts et nouvelles tentatives contrôlées.
        """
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

    async def stop(
        self,
    ) -> None:
        """
        Arrête proprement l'écoute et l'application Telegram sans bloquer.
        """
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
            try:
                outcome = await orchestrator.confirm_manual_signal(pending_id)
            except Exception:
                logger.exception(
                    f"Erreur non récupérable lors de confirm_manual_signal(pending_id={pending_id})."
                )
                try:
                    await query.answer(
                        "⚠️ Erreur technique — l'entrée n'a PAS été envoyée.",
                        show_alert=True,
                    )
                except Exception:
                    pass
                if query.message:
                    try:
                        await query.edit_message_reply_markup(reply_markup=None)
                    except Exception:
                        pass
                return

            has_message = bool(getattr(outcome, "message", None))
            if bool(outcome):
                await query.answer("✅ Signal confirmé et exécuté !")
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
                await query.answer(
                    "⚠️ Entrée refusée — capital insuffisant ou nul.",
                    show_alert=True,
                )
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
                await query.answer("⚠️ Entrée non valide — le signal n'est plus exécutable.", show_alert=True)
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
            rejected = await orchestrator.reject_manual_signal(pending_id)
            if rejected:
                await query.answer("❌ Signal rejeté.")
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
                await query.answer("⚠️ Signal introuvable ou déjà expiré.", show_alert=True)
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
