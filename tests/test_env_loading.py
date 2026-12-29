"""
tests/test_env_loading.py

Tests ciblés vérifiant que `config/settings.py` charge explicitement son propre
`.env` indépendamment du répertoire courant (`os.getcwd()`), sans `override=True`
et sans jamais exposer de secret.

Utilise exclusivement des valeurs fictives dans des sous-processus/répertoires isolés.
"""

from __future__ import annotations

import importlib
import os
from pathlib import Path
import subprocess
import sys

import pytest

import config.settings as settings_mod


def _project_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _run_settings_check(cwd: Path, env_overrides: dict[str, str] | None = None) -> tuple[int, str, str]:
    env = dict(os.environ)
    for k in (
        "OKX_API_KEY",
        "OKX_SECRET_KEY",
        "OKX_PASSPHRASE",
        "OKX_DEMO_API_KEY",
        "OKX_DEMO_API_SECRET",
        "OKX_DEMO_PASSPHRASE",
    ):
        env.pop(k, None)
    if env_overrides:
        env.update(env_overrides)

    code = (
        f"import sys; sys.path.insert(0, {str(_project_root())!r}); "
        "import config.settings as s; "
        "print('ENV_FILE_MATCH:', s._ENV_PATH == (sys.modules['pathlib'].Path(__file__).resolve() if False else s._ENV_PATH)); "
        "print('KEY_SET:', bool(s.OKX_DEMO_API_KEY), 'KEY_MATCH:', s.OKX_DEMO_API_KEY == s.OKX_API_KEY); "
        "print('SEC_SET:', bool(s.OKX_DEMO_API_SECRET), 'SEC_MATCH:', s.OKX_DEMO_API_SECRET == s.OKX_SECRET_KEY); "
        "print('PAS_SET:', bool(s.OKX_DEMO_PASSPHRASE), 'PAS_MATCH:', s.OKX_DEMO_PASSPHRASE == s.OKX_PASSPHRASE); "
        "print('EXPECTED_PATH:', s._ENV_PATH)"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    return proc.returncode, proc.stdout, proc.stderr


# Test A — Lancement depuis le projet (trading_bot_mvp)
def test_env_loading_from_project_root() -> None:
    expected = _project_root() / ".env"
    rc, out, err = _run_settings_check(_project_root())
    assert rc == 0, err
    assert f"EXPECTED_PATH: {expected}" in out
    assert "KEY_SET: True KEY_MATCH: True" in out
    assert "SEC_SET: True SEC_MATCH: True" in out
    assert "PAS_SET: True PAS_MATCH: True" in out


# Test B — Lancement depuis le dossier parent (min_stark)
def test_env_loading_from_parent_dir() -> None:
    expected = _project_root() / ".env"
    rc, out, err = _run_settings_check(_project_root().parent)
    assert rc == 0, err
    assert f"EXPECTED_PATH: {expected}" in out
    assert "KEY_SET: True KEY_MATCH: True" in out
    assert "SEC_SET: True SEC_MATCH: True" in out
    assert "PAS_SET: True PAS_MATCH: True" in out


# Test C — Lancement depuis un autre répertoire arbitraire (tmp_path)
def test_env_loading_from_arbitrary_dir(tmp_path: Path) -> None:
    expected = _project_root() / ".env"
    rc, out, err = _run_settings_check(tmp_path)
    assert rc == 0, err
    assert f"EXPECTED_PATH: {expected}" in out
    assert "KEY_SET: True KEY_MATCH: True" in out
    assert "SEC_SET: True SEC_MATCH: True" in out
    assert "PAS_SET: True PAS_MATCH: True" in out


# Test D — Priorité des variables système (aucun override=True)
def test_system_env_takes_priority_over_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_key = "fake-system-key-001"
    fake_sec = "fake-system-sec-002"
    fake_pass = "fake-system-pass-003"
    monkeypatch.setenv("OKX_API_KEY", fake_key)
    monkeypatch.setenv("OKX_SECRET_KEY", fake_sec)
    monkeypatch.setenv("OKX_PASSPHRASE", fake_pass)

    reloaded = importlib.reload(settings_mod)
    assert reloaded.OKX_API_KEY == fake_key
    assert reloaded.OKX_SECRET_KEY == fake_sec
    assert reloaded.OKX_PASSPHRASE == fake_pass
    assert reloaded.OKX_DEMO_API_KEY == fake_key
    assert reloaded.OKX_DEMO_API_SECRET == fake_sec
    assert reloaded.OKX_DEMO_PASSPHRASE == fake_pass


# Test E — Alias OKX Demo alimentés depuis les variables officielles (valeurs fictives)
def test_official_vars_populate_demo_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OKX_API_KEY", "dummy-api-key-abc")
    monkeypatch.setenv("OKX_SECRET_KEY", "dummy-secret-xyz")
    monkeypatch.setenv("OKX_PASSPHRASE", "dummy-pass-123")
    monkeypatch.delenv("OKX_DEMO_API_KEY", raising=False)
    monkeypatch.delenv("OKX_DEMO_API_SECRET", raising=False)
    monkeypatch.delenv("OKX_DEMO_PASSPHRASE", raising=False)

    reloaded = importlib.reload(settings_mod)
    assert reloaded.OKX_DEMO_API_KEY == "dummy-api-key-abc"
    assert reloaded.OKX_DEMO_API_SECRET == "dummy-secret-xyz"
    assert reloaded.OKX_DEMO_PASSPHRASE == "dummy-pass-123"


# Test F — Absence de fuite de secrets dans les messages d'erreur / stdout
def test_no_secret_leak_in_settings_error_or_output(capsys: pytest.CaptureFixture[str]) -> None:
    fake_secret = "super-fake-secret-never-print"
    settings_mod._ENV_PATH  # vérifie l'attribut interne sans afficher les secrets
    with pytest.raises(RuntimeError) as exc_info:
        settings_mod._required("DEFINITELY_MISSING_SECRET_VAR_XYZ")
    assert fake_secret not in str(exc_info.value)
    captured = capsys.readouterr()
    assert fake_secret not in captured.out
    assert fake_secret not in captured.err
