"""
tests/conftest.py

Isolation globale SQLite pour la suite de tests pytest :
redirige automatiquement les chemins SQLite (`TRADING_STATE_SQLITE_PATH`,
`PAPER_SQLITE_PATH`, `SLOT_CONFIG_SQLITE_PATH`, `ADVANCED_SQLITE_PATH`)
vers un répertoire temporaire `tmp_path` propre à chaque test.

Garantit qu'aucun test ne peut lire ou modifier accidentellement les bases
réelles dans `data/*.db`, sans altérer le comportement de production.
"""

from __future__ import annotations

from pathlib import Path
import sys

import pytest


_SQLITE_ENV_FILES = {
    "TRADING_STATE_SQLITE_PATH": "trading_state.db",
    "PAPER_SQLITE_PATH": "paper_trading.db",
    "SLOT_CONFIG_SQLITE_PATH": "slot_configs.db",
    "ADVANCED_SQLITE_PATH": "advanced_market.db",
}

_MODULE_BINDINGS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("config.settings", tuple(_SQLITE_ENV_FILES.keys())),
    ("storage.trades", ("TRADING_STATE_SQLITE_PATH",)),
    ("storage.signals", ("TRADING_STATE_SQLITE_PATH",)),
    ("telegram.config_commands", ("SLOT_CONFIG_SQLITE_PATH",)),
    (
        "telegram.dashboard_manager",
        (
            "TRADING_STATE_SQLITE_PATH",
            "PAPER_SQLITE_PATH",
            "SLOT_CONFIG_SQLITE_PATH",
        ),
    ),
    ("main", tuple(_SQLITE_ENV_FILES.keys())),
)


@pytest.fixture(autouse=True)
def _isolate_sqlite_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Isole chaque test sur ses propres fichiers SQLite temporaires dans `tmp_path`."""
    isolated_dir = tmp_path / "isolated_data"
    isolated_dir.mkdir(parents=True, exist_ok=True)
    targets = {
        env_name: str(isolated_dir / filename)
        for env_name, filename in _SQLITE_ENV_FILES.items()
    }

    # 1. Variables d'environnement (pour les imports ultérieurs ou lectures dynamiques).
    for env_name, target_path in targets.items():
        monkeypatch.setenv(env_name, target_path)

    # 2. Constantes déjà liées au niveau des modules chargés dans sys.modules.
    for module_name, attr_names in _MODULE_BINDINGS:
        module = sys.modules.get(module_name)
        if module is None:
            continue
        for attr_name in attr_names:
            if hasattr(module, attr_name):
                monkeypatch.setattr(module, attr_name, targets[attr_name])
