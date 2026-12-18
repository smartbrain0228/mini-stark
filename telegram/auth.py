"""
telegram/auth.py

Mécanisme centralisé d'authentification et d'autorisation Telegram.
Garantit que seul le Chat ID autorisé (TELEGRAM_CHAT_ID) peut interagir
avec le bot (commandes, callbacks, messages).
"""

from __future__ import annotations

import functools
import logging
from typing import Any, Callable

from config.settings import TELEGRAM_CHAT_ID

logger = logging.getLogger(__name__)


def is_authorized(
    update: Any,
    authorized_chat_id: str | int | None = None,
) -> bool:
    """
    Vérifie si l'update Telegram provient du chat autorisé.

    Supporte indifféremment :
    - update.effective_chat.id (Messages, Commandes, Statut)
    - update.callback_query.message.chat.id
    - update.effective_user.id (fallback utilisateur)
    """
    if update is None:
        return False

    target_id = str(authorized_chat_id if authorized_chat_id is not None else TELEGRAM_CHAT_ID).strip()
    if not target_id:
        return False

    # 1. Vérification via effective_chat (canal canonique pour messages et callbacks)
    effective_chat = getattr(update, "effective_chat", None)
    if effective_chat is not None and getattr(effective_chat, "id", None) is not None:
        return str(effective_chat.id).strip() == target_id

    # 2. Vérification via callback_query.message.chat si effective_chat non résolu
    callback_query = getattr(update, "callback_query", None)
    if callback_query is not None:
        message = getattr(callback_query, "message", None)
        if message is not None:
            chat = getattr(message, "chat", None)
            if chat is not None and getattr(chat, "id", None) is not None:
                return str(chat.id).strip() == target_id

    # 3. Vérification de secours via effective_user
    effective_user = getattr(update, "effective_user", None)
    if effective_user is not None and getattr(effective_user, "id", None) is not None:
        return str(effective_user.id).strip() == target_id

    return False


def require_auth(handler_func: Callable) -> Callable:
    """
    Décorateur d'autorisation Telegram centralisé.
    Intercepte toute commande, message ou callback_query non autorisé
    avant l'exécution de la logique métier.
    """

    @functools.wraps(handler_func)
    async def wrapper(update: Any, context: Any, *args: Any, **kwargs: Any) -> Any:
        if not is_authorized(update):
            chat_id = "Inconnu"
            effective_chat = getattr(update, "effective_chat", None)
            if effective_chat is not None and getattr(effective_chat, "id", None) is not None:
                chat_id = str(effective_chat.id)
            elif getattr(update, "effective_user", None) is not None:
                chat_id = str(update.effective_user.id)

            logger.warning(
                f"Telegram Security : Accès non autorisé rejeté pour chat_id={chat_id}"
            )

            # Rejet propre du callback query (toast / alert sans exposer d'informations sensibles)
            callback_query = getattr(update, "callback_query", None)
            if callback_query is not None:
                try:
                    await callback_query.answer("Accès non autorisé.", show_alert=True)
                except Exception:
                    pass
                return None

            # Rejet propre du message / commande texte
            message = getattr(update, "message", None)
            if message is not None:
                try:
                    await message.reply_text("⛔ Accès non autorisé.")
                except Exception:
                    pass
                return None

            return None

        return await handler_func(update, context, *args, **kwargs)

    return wrapper
