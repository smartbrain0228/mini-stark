from __future__ import annotations

import importlib.util
import os
import sys

# 1. Localiser la bibliothèque tierce python-telegram-bot dans site-packages
_site_telegram_path = None
_local_dir = os.path.dirname(os.path.abspath(__file__))
_project_root = os.path.abspath(os.path.join(_local_dir, ".."))

for _p in sys.path:
    if _p:
        _abs_p = os.path.abspath(_p)
        if _abs_p not in (_local_dir, _project_root):
            _cand = os.path.join(_p, "telegram")
            if os.path.isdir(_cand) and os.path.isfile(
                os.path.join(_cand, "__init__.py")
            ):
                _site_telegram_path = _cand
                break

# 2. Étendre les emplacements de recherche pour supporter à la fois les modules locaux et python-telegram-bot (telegram.ext, etc.)
if _site_telegram_path:
    if _site_telegram_path not in __path__:
        __path__.insert(0, _site_telegram_path)
    if _local_dir not in __path__:
        __path__.append(_local_dir)

    # 3. Exécuter l'initialisation de python-telegram-bot dans l'espace de nom
    _spec = importlib.util.spec_from_file_location(
        "telegram",
        os.path.join(_site_telegram_path, "__init__.py"),
        submodule_search_locations=__path__,
    )
    if _spec and _spec.loader:
        _spec.loader.exec_module(sys.modules[__name__])

# 4. Charger et exposer les composants Telegram locaux du projet
from .admin_commands import AdminCommands
from .auth import is_authorized, require_auth
from .bot import TelegramBot
from .commands import CommandManager
from .config_commands import ConfigCommands
from .menus import TelegramMenus
from .notifications import NotificationManager
from .statistics_commands import StatisticsCommands
from .system_commands import SystemCommands
from .trading_commands import TradingCommands

__all__ = [
    "TelegramBot",
    "CommandManager",
    "SystemCommands",
    "TradingCommands",
    "ConfigCommands",
    "StatisticsCommands",
    "AdminCommands",
    "NotificationManager",
    "TelegramMenus",
    "is_authorized",
    "require_auth",
]