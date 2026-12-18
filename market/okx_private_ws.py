"""
market/okx_private_ws.py

Client WebSocket privé OKX V5 Demo (`wspap.okx.com` sur le port standard TLS 443).

Fonctionnalités :
- Verrouillage strict DEMO-only (`wspap.okx.com` + `brokerId=9999`, refus immédiat de toute URL LIVE).
- Migration transparente du port `:8443` vers le port standard `443` (`normalize_okx_demo_private_ws_url`).
- Gestion native des trames serveur `event="notice"` (notamment `code="64010"` avant/pendant `login`).
- Authentification HMAC-SHA256 Base64 (`timestamp + "GET" + "/users/self/verify"`), sans jamais journaliser
  les secrets (`apiKey`, `secret`, `passphrase`, `sign`, `uid`).
- Souscriptions aux 3 canaux privés : `account`, `positions` (`SWAP`), `orders` (`SWAP`).
- Traitement en `Decimal` pur des snapshots initiaux et des mises à jour incrémentales.
- Déduplication bornée (LRU) des événements WebSocket + propagation directe des événements `orders`
  (et de leurs fills embarqués) vers `OkxExecutionLifecycleService` / SQLite.
- Heartbeat applicatif OKX (`"ping"` -> `"pong"`), détection de connexion morte, reconnexion automatique
  avec backoff exponentiel + jitter, callback de resynchronisation REST après reconnexion et arrêt propre.
"""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import hmac
import json
import logging
import random
import time
from typing import Any, Mapping
from urllib.parse import parse_qs, urlparse, urlunparse

import websockets

from config.trading_mode import TradingEnvironment
from market.okx_execution_lifecycle_service import (
    OkxExecutionLifecycleService,
    OrderExecutionIntegrationResult,
)
from market.okx_futures_gateway import (
    OkxAuthError,
    OkxDemoConfigError,
    OkxFuturesGateway,
    OkxLiveModeForbiddenError,
)
from market.okx_models import (
    OkxFillData,
    OkxOrderData,
    OkxPositionData,
    _parse_okx_decimal_opt,
    _parse_okx_ts_ms_opt,
)

logger = logging.getLogger(__name__)

# Endpoint WebSocket privé OKX Demo officiel sur le port standard TLS 443
DEFAULT_OKX_DEMO_PRIVATE_WS_URL = "wss://wspap.okx.com/ws/v5/private?brokerId=9999"
EXPECTED_DEMO_PRIVATE_WS_HOST = "wspap.okx.com"
EXPECTED_DEMO_PRIVATE_WS_PATH = "/ws/v5/private"


def normalize_okx_demo_private_ws_url(
    raw_url: str | None = None,
    *,
    prefer_port_443: bool = True,
) -> str:
    """
    Valide et normalise l'URL du WebSocket privé OKX Demo :
    - Impose le schéma `wss://`, l'hôte Demo `wspap.okx.com`, le chemin `/ws/v5/private`
      et le paramètre `brokerId=9999` (refuse toute URL LIVE `ws.okx.com`).
    - Si `prefer_port_443=True` (défaut), migre automatiquement `wspap.okx.com:8443`
      vers `wspap.okx.com` (port 443) conformément à l'avis OKX `64010`.
    """
    candidate = (raw_url or DEFAULT_OKX_DEMO_PRIVATE_WS_URL).strip()
    if not candidate:
        candidate = DEFAULT_OKX_DEMO_PRIVATE_WS_URL

    parsed = urlparse(candidate)
    if parsed.scheme.lower() != "wss":
        raise OkxDemoConfigError(
            f"Schéma WebSocket privé OKX invalide '{parsed.scheme}' (attendu 'wss')."
        )

    hostname = (parsed.hostname or "").strip().lower()
    if hostname in ("ws.okx.com", "wsaws.okx.com"):
        raise OkxLiveModeForbiddenError(
            f"SÉCURITÉ ABORT : Hôte WebSocket privé LIVE interdit ('{hostname}'). "
            f"Seul '{EXPECTED_DEMO_PRIVATE_WS_HOST}' (Demo) est autorisé."
        )
    if hostname != EXPECTED_DEMO_PRIVATE_WS_HOST:
        raise OkxDemoConfigError(
            f"Hôte WebSocket privé OKX Demo non autorisé '{hostname}' "
            f"(attendu '{EXPECTED_DEMO_PRIVATE_WS_HOST}')."
        )

    clean_path = parsed.path.rstrip("/")
    if clean_path != EXPECTED_DEMO_PRIVATE_WS_PATH:
        raise OkxDemoConfigError(
            f"Chemin WebSocket privé OKX invalide '{parsed.path}' "
            f"(attendu '{EXPECTED_DEMO_PRIVATE_WS_PATH}')."
        )

    qs = parse_qs(parsed.query)
    broker_ids = qs.get("brokerId", [])
    if "9999" not in broker_ids:
        raise OkxDemoConfigError(
            "SÉCURITÉ ABORT : Le WebSocket privé OKX Demo exige 'brokerId=9999' dans l'URL."
        )

    port = parsed.port
    if port not in (None, 443, 8443):
        raise OkxDemoConfigError(f"Port WebSocket privé OKX non supporté : {port}")

    if prefer_port_443 or port in (None, 443):
        netloc = EXPECTED_DEMO_PRIVATE_WS_HOST
    else:
        netloc = f"{EXPECTED_DEMO_PRIVATE_WS_HOST}:{port}"

    return urlunparse(("wss", netloc, EXPECTED_DEMO_PRIVATE_WS_PATH, "", parsed.query, ""))


@dataclass(frozen=True, slots=True)
class OkxWsNotice:
    """Trame d'information serveur reçue sur le WebSocket privé OKX (`event='notice'`)."""

    code: str
    message: str
    conn_id: str
    received_at_ms: int


@dataclass(frozen=True, slots=True)
class OkxWsCurrencyBalance:
    """Détail `Decimal` d'une devise dans un événement `account` du WebSocket privé OKX."""

    currency: str
    equity: Decimal | None
    cash_balance: Decimal | None
    available_balance: Decimal | None
    available_equity: Decimal | None
    frozen_margin: Decimal | None
    unrealized_pnl: Decimal | None


@dataclass(frozen=True, slots=True)
class OkxWsAccountSnapshot:
    """Snapshot ou mise à jour `Decimal` du canal privé `account` (sans `uid` exposé)."""

    total_equity_usd: Decimal | None
    updated_at_ms: int | None
    currencies: dict[str, OkxWsCurrencyBalance]


AccountEventCallback = Callable[[OkxWsAccountSnapshot], Awaitable[Any] | Any]
PositionsEventCallback = Callable[[tuple[OkxPositionData, ...]], Awaitable[Any] | Any]
OrderEventCallback = Callable[
    [OkxOrderData, OrderExecutionIntegrationResult | None], Awaitable[Any] | Any
]
ReconnectSyncCallback = Callable[[], Awaitable[Any] | Any]


class OkxPrivateWebSocketClient:
    """
    Client WebSocket privé OKX V5 Demo résilient, connecté au cycle de vie SQLite
    (`OkxExecutionLifecycleService`) et maintenant un cache en mémoire des derniers
    états `account` et `positions`.
    """

    def __init__(
        self,
        *,
        api_key: str,
        api_secret: str,
        passphrase: str,
        url: str | None = None,
        prefer_port_443: bool = True,
        demo: bool = True,
        environment: TradingEnvironment = TradingEnvironment.DEMO,
        lifecycle: OkxExecutionLifecycleService | None = None,
        gateway: OkxFuturesGateway | None = None,
        inst_type: str = "SWAP",
        heartbeat_interval_sec: float = 20.0,
        pong_timeout_sec: float = 10.0,
        open_timeout_sec: float = 10.0,
        close_timeout_sec: float = 5.0,
        reconnect_initial_delay_sec: float = 1.0,
        reconnect_max_delay_sec: float = 30.0,
        max_dedup_entries: int = 4096,
        on_account_update: AccountEventCallback | None = None,
        on_positions_update: PositionsEventCallback | None = None,
        on_order_update: OrderEventCallback | None = None,
        on_reconnect_resync: ReconnectSyncCallback | None = None,
    ) -> None:
        if demo is False or environment == TradingEnvironment.LIVE:
            raise OkxLiveModeForbiddenError(
                "SÉCURITÉ ABORT : OkxPrivateWebSocketClient interdit formellement le mode LIVE."
            )
        if type(demo) is not bool or demo is not True or environment is not TradingEnvironment.DEMO:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : OkxPrivateWebSocketClient exige demo=True et TradingEnvironment.DEMO."
            )
        if not isinstance(api_key, str) or not api_key.strip():
            raise OkxDemoConfigError("Clé API OKX Demo manquante pour OkxPrivateWebSocketClient.")
        if not isinstance(api_secret, str) or not api_secret.strip():
            raise OkxDemoConfigError("Secret API OKX Demo manquant pour OkxPrivateWebSocketClient.")
        if not isinstance(passphrase, str) or not passphrase.strip():
            raise OkxDemoConfigError("Passphrase API OKX Demo manquante pour OkxPrivateWebSocketClient.")

        self._url = normalize_okx_demo_private_ws_url(url, prefer_port_443=prefer_port_443)
        self._api_key = api_key.strip()
        self._api_secret = api_secret.strip()
        self._passphrase = passphrase.strip()
        self._demo = True
        self._environment = TradingEnvironment.DEMO
        self._inst_type = (inst_type or "SWAP").strip().upper()

        self._lifecycle = lifecycle
        self._gateway = gateway

        self._heartbeat_interval_sec = max(5.0, float(heartbeat_interval_sec))
        self._pong_timeout_sec = max(2.0, float(pong_timeout_sec))
        self._open_timeout_sec = max(2.0, float(open_timeout_sec))
        self._close_timeout_sec = max(1.0, float(close_timeout_sec))
        self._reconnect_initial_delay_sec = max(0.2, float(reconnect_initial_delay_sec))
        self._reconnect_max_delay_sec = max(
            self._reconnect_initial_delay_sec, float(reconnect_max_delay_sec)
        )
        self._max_dedup_entries = max(128, int(max_dedup_entries))

        self._on_account_update = on_account_update
        self._on_positions_update = on_positions_update
        self._on_order_update = on_order_update
        self._on_reconnect_resync = on_reconnect_resync

        self._ws: Any | None = None
        self._run_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._ready_event = asyncio.Event()

        self._connected = False
        self._authenticated = False
        self._subscribed_channels: set[str] = set()
        self._reconnect_count = 0
        self._has_connected_once = False
        self._last_message_monotonic = 0.0
        self._awaiting_pong_since: float | None = None

        self._dedup_cache: OrderedDict[tuple[Any, ...], int] = OrderedDict()
        self._notices: deque[OkxWsNotice] = deque(maxlen=32)
        self._latest_account: OkxWsAccountSnapshot | None = None
        self._latest_positions: dict[tuple[str, str, str], OkxPositionData] = {}
        self._last_error: str | None = None

    def __repr__(self) -> str:
        return (
            f"<OkxPrivateWebSocketClient url='{self._url}' demo={self._demo} "
            f"connected={self._connected} authenticated={self._authenticated} "
            f"channels={sorted(self._subscribed_channels)}>"
        )

    __str__ = __repr__

    # --------------------------------------------------------------------------
    # Propriétés d'observabilité (zéro secret exposé)
    # --------------------------------------------------------------------------

    @property
    def url(self) -> str:
        return self._url

    @property
    def is_demo(self) -> bool:
        return self._demo

    @property
    def environment(self) -> TradingEnvironment:
        return self._environment

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def is_authenticated(self) -> bool:
        return self._authenticated

    @property
    def subscribed_channels(self) -> tuple[str, ...]:
        return tuple(sorted(self._subscribed_channels))

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def notices(self) -> tuple[OkxWsNotice, ...]:
        return tuple(self._notices)

    @property
    def latest_account(self) -> OkxWsAccountSnapshot | None:
        return self._latest_account

    @property
    def latest_positions(self) -> tuple[OkxPositionData, ...]:
        return tuple(self._latest_positions.values())

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def _sanitize(self, text: Any) -> str:
        out = str(text)
        for secret in (self._api_key, self._api_secret, self._passphrase):
            if secret and secret in out:
                out = out.replace(secret, "[REDACTED]")
        return out

    # --------------------------------------------------------------------------
    # Signature HMAC-SHA256 Base64 pour Login WebSocket OKX V5
    # --------------------------------------------------------------------------

    def build_login_signature(self, timestamp_sec: str) -> str:
        """Calcule `Base64(HMAC_SHA256(secret, f'{timestamp_sec}GET/users/self/verify'))`."""
        prehash = f"{timestamp_sec}GET/users/self/verify"
        digest = hmac.new(
            self._api_secret.encode("utf-8"),
            prehash.encode("utf-8"),
            hashlib.sha256,
        ).digest()
        return base64.b64encode(digest).decode("ascii")

    def _build_login_frame(self, timestamp_sec: str | None = None) -> dict[str, Any]:
        ts = timestamp_sec if timestamp_sec is not None else str(int(time.time()))
        return {
            "op": "login",
            "args": [
                {
                    "apiKey": self._api_key,
                    "passphrase": self._passphrase,
                    "timestamp": ts,
                    "sign": self.build_login_signature(ts),
                }
            ],
        }

    def _build_subscribe_frame(self) -> dict[str, Any]:
        return {
            "op": "subscribe",
            "args": [
                {"channel": "account"},
                {"channel": "positions", "instType": self._inst_type},
                {"channel": "orders", "instType": self._inst_type},
            ],
        }

    # --------------------------------------------------------------------------
    # Déduplication bornée
    # --------------------------------------------------------------------------

    def _is_duplicate_and_record(self, key: tuple[Any, ...]) -> bool:
        if key in self._dedup_cache:
            self._dedup_cache.move_to_end(key)
            return True
        self._dedup_cache[key] = int(time.time() * 1000)
        while len(self._dedup_cache) > self._max_dedup_entries:
            self._dedup_cache.popitem(last=False)
        return False

    # --------------------------------------------------------------------------
    # Démarrage & Arrêt supervisés
    # --------------------------------------------------------------------------

    async def start(self, *, wait_ready_timeout: float | None = None) -> bool:
        """Démarre la boucle de supervision WebSocket privée en tâche de fond."""
        if self._run_task is not None and not self._run_task.done():
            return self._authenticated

        self._stop_event.clear()
        self._ready_event.clear()
        self._run_task = asyncio.create_task(self._supervise_loop(), name="okx-private-ws")

        if wait_ready_timeout is not None and wait_ready_timeout > 0:
            try:
                await asyncio.wait_for(self._ready_event.wait(), timeout=float(wait_ready_timeout))
            except asyncio.TimeoutError:
                return False
        return self._authenticated

    async def stop(self) -> None:
        """Arrête proprement la tâche de supervision et ferme la connexion WebSocket."""
        self._stop_event.set()
        ws = self._ws
        if ws is not None:
            try:
                await asyncio.wait_for(ws.close(), timeout=self._close_timeout_sec)
            except Exception:
                pass
        task = self._run_task
        self._run_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=self._close_timeout_sec + 2.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass
        self._connected = False
        self._authenticated = False
        self._subscribed_channels.clear()

    # --------------------------------------------------------------------------
    # Boucle de connexion, authentification, heartbeat et reconnexion
    # --------------------------------------------------------------------------

    async def _supervise_loop(self) -> None:
        attempt = 0
        while not self._stop_event.is_set():
            try:
                await self._run_single_session()
                attempt = 0
            except OkxAuthError as exc:
                safe_msg = self._sanitize(exc)
                self._last_error = safe_msg
                logger.error("[OKX PrivateWS] Échec d'authentification critique (arrêt boucle) : %s", safe_msg)
                self._ready_event.set()
                break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                safe_msg = self._sanitize(exc)
                self._last_error = safe_msg
                logger.warning("[OKX PrivateWS] Session interrompue (%s). Reconnexion programmée.", safe_msg)

            if self._stop_event.is_set():
                break

            attempt += 1
            self._reconnect_count += 1
            base_delay = min(
                self._reconnect_max_delay_sec,
                self._reconnect_initial_delay_sec * (2 ** min(attempt - 1, 6)),
            )
            jitter = base_delay * random.uniform(0.0, 0.25)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=base_delay + jitter)
            except asyncio.TimeoutError:
                continue

    async def _run_single_session(self) -> None:
        is_reconnection = self._has_connected_once
        ws = await websockets.connect(
            self._url,
            open_timeout=self._open_timeout_sec,
            close_timeout=self._close_timeout_sec,
            ping_interval=None,  # Heartbeat applicatif OKX "ping"/"pong" explicite
        )
        self._ws = ws
        self._connected = True
        self._authenticated = False
        self._subscribed_channels.clear()
        self._last_message_monotonic = time.monotonic()
        self._awaiting_pong_since = None

        try:
            await self._authenticate_session(ws)
            self._has_connected_once = True
            await ws.send(json.dumps(self._build_subscribe_frame()))

            if is_reconnection and self._on_reconnect_resync is not None:
                await self._invoke_callback_safely(self._on_reconnect_resync)

            await self._consume_with_heartbeat(ws)
        finally:
            self._connected = False
            self._authenticated = False
            self._subscribed_channels.clear()
            self._ws = None
            try:
                await asyncio.wait_for(ws.close(), timeout=self._close_timeout_sec)
            except Exception:
                pass

    async def _authenticate_session(self, ws: Any) -> None:
        await ws.send(json.dumps(self._build_login_frame()))
        deadline = time.monotonic() + self._open_timeout_sec
        while time.monotonic() < deadline:
            remaining = max(0.1, deadline - time.monotonic())
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            self._last_message_monotonic = time.monotonic()
            if raw == "pong":
                continue
            frame = json.loads(raw)
            ev = frame.get("event")
            if ev == "notice":
                self._record_notice(frame)
                continue
            if ev == "login":
                code = str(frame.get("code", ""))
                if code == "0":
                    self._authenticated = True
                    logger.info("[OKX PrivateWS] Authentification Demo réussie sur %s.", self._url)
                    return
                msg = self._sanitize(frame.get("msg", "Login WebSocket refusé"))
                raise OkxAuthError(
                    code=code or "WS_LOGIN_ERROR",
                    message=f"Login WebSocket OKX Demo refusé (code={code}) : {msg}",
                    path=EXPECTED_DEMO_PRIVATE_WS_PATH,
                )
            if ev == "error":
                code = str(frame.get("code", ""))
                msg = self._sanitize(frame.get("msg", "Erreur WebSocket OKX"))
                raise OkxAuthError(
                    code=code or "WS_ERROR",
                    message=f"Erreur lors du login WebSocket OKX (code={code}) : {msg}",
                    path=EXPECTED_DEMO_PRIVATE_WS_PATH,
                )
        raise TimeoutError("Délai dépassé lors de l'attente de l'accusé 'login' OKX Private WS.")

    async def _consume_with_heartbeat(self, ws: Any) -> None:
        while not self._stop_event.is_set():
            now = time.monotonic()
            if self._awaiting_pong_since is not None:
                wait_left = self._pong_timeout_sec - (now - self._awaiting_pong_since)
                if wait_left <= 0:
                    raise TimeoutError("Connexion WebSocket privée OKX morte (absence de 'pong').")
                recv_timeout = min(wait_left, 1.0)
            else:
                idle_left = self._heartbeat_interval_sec - (now - self._last_message_monotonic)
                if idle_left <= 0:
                    await ws.send("ping")
                    self._awaiting_pong_since = time.monotonic()
                    recv_timeout = min(self._pong_timeout_sec, 1.0)
                else:
                    recv_timeout = min(idle_left, 1.0)

            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(0.05, recv_timeout))
            except asyncio.TimeoutError:
                continue

            self._last_message_monotonic = time.monotonic()
            self._awaiting_pong_since = None

            if raw == "pong":
                continue

            await self._handle_raw_message(raw)

    # --------------------------------------------------------------------------
    # Décodage et distribution des trames OKX V5
    # --------------------------------------------------------------------------

    def _record_notice(self, frame: Mapping[str, Any]) -> None:
        code = str(frame.get("code", ""))
        msg = self._sanitize(frame.get("msg", ""))
        conn_id = str(frame.get("connId", ""))
        notice = OkxWsNotice(
            code=code,
            message=msg,
            conn_id=conn_id,
            received_at_ms=int(time.time() * 1000),
        )
        self._notices.append(notice)
        logger.info("[OKX PrivateWS] Notice serveur (code=%s) : %s", code, msg)

    async def _handle_raw_message(self, raw: str | bytes) -> None:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        frame = json.loads(text)
        if not isinstance(frame, Mapping):
            return

        ev = frame.get("event")
        if ev == "notice":
            self._record_notice(frame)
            return
        if ev == "subscribe":
            arg = frame.get("arg")
            if isinstance(arg, Mapping):
                ch = str(arg.get("channel", "")).strip()
                if ch:
                    self._subscribed_channels.add(ch)
                    if {"account", "positions", "orders"}.issubset(self._subscribed_channels):
                        self._ready_event.set()
            return
        if ev == "error":
            self._last_error = f"code={frame.get('code')}: {self._sanitize(frame.get('msg'))}"
            logger.warning("[OKX PrivateWS] Erreur canal reçue : %s", self._last_error)
            return

        arg = frame.get("arg")
        data = frame.get("data")
        if not isinstance(arg, Mapping) or not isinstance(data, list):
            return

        channel = str(arg.get("channel", "")).strip().lower()
        if channel == "account":
            await self._handle_account_data(data)
        elif channel == "positions":
            await self._handle_positions_data(data)
        elif channel == "orders":
            await self._handle_orders_data(data)

    async def _handle_account_data(self, items: list[Any]) -> None:
        if not items or not isinstance(items[0], Mapping):
            return
        acct = items[0]
        u_time_ms = _parse_okx_ts_ms_opt(acct.get("uTime"), "ws.account.uTime")
        total_eq = _parse_okx_decimal_opt(acct.get("totalEq"), "ws.account.totalEq")
        raw_details = acct.get("details") if isinstance(acct.get("details"), list) else []

        currencies: dict[str, OkxWsCurrencyBalance] = {}
        sig_parts: list[tuple[str, str, str]] = []
        for det in raw_details:
            if not isinstance(det, Mapping):
                continue
            ccy = str(det.get("ccy", "")).strip().upper()
            if not ccy:
                continue
            eq = _parse_okx_decimal_opt(det.get("eq"), f"ws.account.{ccy}.eq")
            cash = _parse_okx_decimal_opt(det.get("cashBal"), f"ws.account.{ccy}.cashBal")
            avail_bal = _parse_okx_decimal_opt(det.get("availBal"), f"ws.account.{ccy}.availBal")
            avail_eq = _parse_okx_decimal_opt(det.get("availEq"), f"ws.account.{ccy}.availEq")
            frozen = _parse_okx_decimal_opt(det.get("ordFrozen"), f"ws.account.{ccy}.ordFrozen")
            upl = _parse_okx_decimal_opt(det.get("upl"), f"ws.account.{ccy}.upl")
            currencies[ccy] = OkxWsCurrencyBalance(
                currency=ccy,
                equity=eq,
                cash_balance=cash,
                available_balance=avail_bal,
                available_equity=avail_eq,
                frozen_margin=frozen,
                unrealized_pnl=upl,
            )
            sig_parts.append((ccy, str(cash), str(avail_eq)))

        dedup_key = ("account", u_time_ms, str(total_eq), tuple(sorted(sig_parts)))
        if self._is_duplicate_and_record(dedup_key):
            return

        snapshot = OkxWsAccountSnapshot(
            total_equity_usd=total_eq,
            updated_at_ms=u_time_ms,
            currencies=currencies,
        )
        self._latest_account = snapshot
        if self._on_account_update is not None:
            await self._invoke_callback_safely(self._on_account_update, snapshot)

    async def _handle_positions_data(self, items: list[Any]) -> None:
        parsed_batch: list[OkxPositionData] = []
        for raw_item in items:
            if not isinstance(raw_item, Mapping):
                continue
            pos = OkxPositionData.from_okx_dict(raw_item)
            dedup_key = (
                "positions",
                pos.inst_id,
                pos.pos_side,
                pos.mgn_mode,
                str(pos.pos),
                str(pos.avg_px),
                pos.u_time_ms,
            )
            if self._is_duplicate_and_record(dedup_key):
                continue
            pos_key = (pos.inst_id, pos.pos_side, pos.mgn_mode)
            if pos.pos == Decimal("0"):
                self._latest_positions.pop(pos_key, None)
            else:
                self._latest_positions[pos_key] = pos
            parsed_batch.append(pos)

        if parsed_batch and self._on_positions_update is not None:
            await self._invoke_callback_safely(self._on_positions_update, tuple(parsed_batch))

    async def _handle_orders_data(self, items: list[Any]) -> None:
        for raw_item in items:
            if not isinstance(raw_item, Mapping):
                continue
            order = OkxOrderData.from_okx_dict(raw_item)
            trade_id = str(raw_item.get("tradeId", "")).strip()
            dedup_key = (
                "orders",
                order.inst_id,
                order.ord_id,
                order.cl_ord_id,
                order.state,
                str(order.acc_fill_sz),
                trade_id,
                order.u_time_ms,
            )
            if self._is_duplicate_and_record(dedup_key):
                continue

            integration_res = await self._forward_order_to_lifecycle(order, raw_item)
            if self._on_order_update is not None:
                await self._invoke_callback_safely(self._on_order_update, order, integration_res)

    async def _forward_order_to_lifecycle(
        self,
        order: OkxOrderData,
        raw_item: Mapping[str, Any],
    ) -> OrderExecutionIntegrationResult | None:
        """
        Relie les événements temps réel `orders` du WebSocket privé à
        `OkxExecutionLifecycleService` (machine à états + persistance SQLite).
        """
        if self._lifecycle is None:
            return None

        # Vérifier si l'ordre est déjà suivi par Stark (en mémoire ou dans SQLite)
        tracked = self._lifecycle.get_memory_snapshot(
            inst_id=order.inst_id,
            ord_id=order.ord_id,
            cl_ord_id=order.cl_ord_id,
        )
        if tracked is None and order.cl_ord_id:
            ckpt = await self._lifecycle.repository.get_order_checkpoint_by_client_id(
                inst_id=order.inst_id,
                cl_ord_id=order.cl_ord_id,
                trading_mode=self._lifecycle.trading_mode,
                exchange=self._lifecycle.exchange,
            )
            if ckpt is None:
                return None
        elif tracked is None:
            return None

        # S'assurer que les métadonnées de l'instrument sont enregistrées dans lifecycle
        try:
            self._lifecycle.get_instrument(order.inst_id)
        except Exception:
            if self._gateway is not None:
                inst = await self._gateway.get_swap_instrument(order.inst_id)
                self._lifecycle.register_instrument(inst)
            else:
                return None

        # Extraire un éventuel fill embarqué dans la trame WS `orders` (tradeId + fillSz + fillPx)
        inline_fills: list[OkxFillData] = []
        trade_id = str(raw_item.get("tradeId", "")).strip()
        fill_sz_raw = raw_item.get("fillSz")
        fill_px_raw = raw_item.get("fillPx")
        if (
            trade_id
            and fill_sz_raw not in (None, "", "0")
            and fill_px_raw not in (None, "", "0")
        ):
            try:
                inline_fill = OkxFillData.from_okx_dict(
                    {
                        "instType": order.inst_type or "SWAP",
                        "instId": order.inst_id,
                        "tradeId": trade_id,
                        "ordId": order.ord_id,
                        "clOrdId": order.cl_ord_id,
                        "billId": str(raw_item.get("billId", "")),
                        "subType": str(raw_item.get("subType", "")),
                        "tag": order.tag,
                        "side": order.side,
                        "posSide": order.pos_side,
                        "execType": str(raw_item.get("execType", "")),
                        "fillPx": str(fill_px_raw),
                        "fillSz": str(fill_sz_raw),
                        "fillPnl": str(raw_item.get("fillPnl", "") or raw_item.get("pnl", "")),
                        "fee": str(raw_item.get("fillFee", "") or raw_item.get("fee", "")),
                        "feeCcy": str(raw_item.get("fillFeeCcy", "") or raw_item.get("feeCcy", "")),
                        "ts": str(raw_item.get("fillTime", "") or raw_item.get("uTime", "")),
                        "fillTime": str(raw_item.get("fillTime", "")),
                    }
                )
                inline_fills.append(inline_fill)
            except Exception as exc:
                logger.debug("[OKX PrivateWS] Fill embarqué ignoré sur ordId=%s : %s", order.ord_id, exc)

        try:
            return await self._lifecycle.ingest_order_event(
                order,
                fills=inline_fills if inline_fills else None,
                expect_complete_fills=False,
                auto_register_unknown=False,
            )
        except Exception as exc:
            logger.warning(
                "[OKX PrivateWS] Échec synchronisation lifecycle sur ordId=%s clOrdId=%s : %s",
                order.ord_id,
                order.cl_ord_id,
                self._sanitize(exc),
            )
            return None

    async def _invoke_callback_safely(self, cb: Callable[..., Any], *args: Any) -> None:
        try:
            res = cb(*args)
            if asyncio.iscoroutine(res) or isinstance(res, Awaitable):
                await res
        except Exception as exc:
            logger.warning("[OKX PrivateWS] Erreur dans callback utilisateur : %s", self._sanitize(exc))
