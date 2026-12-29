"""
market/okx_futures_gateway.py

Gateway REST privé asynchrone pour OKX V5 — Environnement DEMO exclusivement (Lot OKX B1).

Responsabilités (Lot B1 — Fondations & Lecture seule) :
- Validation stricte des identifiants API OKX Demo (API Key, Secret Key, Passphrase).
- Protection structurelle contre toute requête LIVE :
  * `demo=True` exigé à la construction (refus de `demo=False` ou de toute valeur ambiguë).
  * Domaine REST validé (`https://www.okx.com`).
  * Injection systématique et non contournable du header `x-simulated-trading: 1`.
  * Blocage structurel des endpoints d'écriture/trading (`/api/v5/trade/*`) durant B1.
- Authentification officielle OKX V5 :
  * Timestamp ISO-8601 UTC à la milliseconde (`YYYY-MM-DDTHH:MM:SS.sssZ`), rejet des datetimes naïfs.
  * `prehash = timestamp + METHOD + requestPath + body`
  * `signature = Base64(HMAC-SHA256(api_secret, prehash))`
- Gestion explicite des erreurs HTTP, réseau, timeout, JSON invalide et codes d'erreur OKX (`code != "0"`),
  sans aucun retry automatique et sans aucune fuite de secrets dans les logs ou exceptions.
"""

from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import logging
import re
from typing import Any, Mapping, Sequence
from urllib.parse import urlencode

import httpx

from config.trading_mode import TradingEnvironment

logger = logging.getLogger(__name__)

EXPECTED_OKX_REST_BASE_URL = "https://www.okx.com"
SIMULATED_TRADING_HEADER_VALUE = "1"
OKX_MAX_PAGE_LIMIT = 100
_OKX_TIMESTAMP_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", re.ASCII)
SUPPORTED_OKX_INST_TYPES: frozenset[str] = frozenset(
    {"SPOT", "MARGIN", "SWAP", "FUTURES", "OPTION", "EVENTS"}
)
SUPPORTED_OKX_ALGO_ORD_TYPES: frozenset[str] = frozenset(
    {"conditional", "oco", "trigger", "move_order_stop", "iceberg", "twap", "chase"}
)

# Liste blanche stricte des routes GET en lecture seule autorisées (B1 à B2.4.2).
ALLOWED_READONLY_GET_PATHS: frozenset[str] = frozenset(
    {
        "/api/v5/public/time",
        "/api/v5/public/instruments",
        "/api/v5/account/config",
        "/api/v5/account/balance",
        "/api/v5/account/leverage-info",
        "/api/v5/account/positions",
        "/api/v5/account/positions-history",
        "/api/v5/trade/orders-pending",
        "/api/v5/trade/order",
        "/api/v5/trade/orders-history",
        "/api/v5/trade/orders-history-archive",
        "/api/v5/trade/orders-algo-pending",
        "/api/v5/trade/orders-algo-history",
        "/api/v5/trade/fills",
        "/api/v5/trade/fills-history",
    }
)

# Liste blanche fermée des routes POST Demo autorisées (B2.4.2 + Phase 3 OKX Execution).
ALLOWED_DEMO_POST_PATHS: frozenset[str] = frozenset(
    {
        "/api/v5/account/set-leverage",
        "/api/v5/trade/order",
        "/api/v5/trade/amend-order",
        "/api/v5/trade/cancel-order",
        "/api/v5/trade/order-algo",
        "/api/v5/trade/amend-algos",
        "/api/v5/trade/cancel-algos",
    }
)

# Codes d'erreur OKX V5 liés à l'authentification, la signature, le timestamp,
# la passphrase ou l'incompatibilité d'environnement Demo/Live (50101).
OKX_AUTH_ERROR_CODES: frozenset[str] = frozenset(
    {
        "50101",  # APIKey does not match current environment
        "50102",  # Timestamp request expired
        "50103",  # Request header "OK-ACCESS-KEY" cannot be empty
        "50104",  # Request header "OK-ACCESS-PASSPHRASE" cannot be empty
        "50105",  # Request header "OK-ACCESS-PASSPHRASE" incorrect
        "50111",  # Invalid OK-ACCESS-KEY
        "50112",  # Invalid OK-ACCESS-TIMESTAMP
        "50113",  # Invalid signature
        "50114",  # Authorization failed
        "50115",  # Invalid request method
        "50119",  # API key doesn't exist
    }
)

OKX_SIGNATURE_ERROR_CODES: frozenset[str] = frozenset(
    {
        "50102",  # Timestamp request expired
        "50112",  # Invalid OK-ACCESS-TIMESTAMP
        "50113",  # Invalid signature
    }
)


# ==============================================================================
# Hiérarchie d'exceptions typées OKX (B1 + B2.4.2)
# ==============================================================================


class OkxGatewayError(RuntimeError):
    """Exception de base pour toutes les erreurs du gateway OKX."""


class OkxConfigurationError(OkxGatewayError, ValueError):
    """Configuration invalide, identifiants incomplets ou violation de sécurité Demo/Live."""


class OkxDemoConfigError(OkxConfigurationError):
    """Configuration DEMO invalide ou incomplète (ex. simulated_trading absent ou header manquant)."""


class OkxLiveModeForbiddenError(OkxConfigurationError):
    """Tentative explicite ou implicite d'utilisation de l'environnement LIVE interdite."""


class OkxUnauthorizedEndpointError(OkxConfigurationError):
    """Tentative d'appel vers un chemin REST ou une méthode HTTP hors liste blanche."""


class OkxSignatureError(OkxGatewayError):
    """Erreur liée à la signature HMAC-SHA256 ou au timestamp OKX (locale ou distante)."""


class OkxLocalSignatureError(OkxSignatureError, OkxConfigurationError):
    """Paramètres locaux de signature ou de timestamp invalides avant envoi réseau."""


class OkxNetworkError(OkxGatewayError):
    """Erreur réseau ou déconnexion lors d'une requête vers OKX."""


class OkxTimeoutError(OkxNetworkError):
    """Expiration du délai d'attente (timeout) lors d'une requête vers OKX."""


class OkxHttpError(OkxGatewayError):
    """Réponse HTTP non-2xx retournée par OKX."""

    def __init__(self, status_code: int, message: str) -> None:
        self.status_code = int(status_code)
        super().__init__(f"Erreur HTTP OKX ({self.status_code}) : {message}")


class OkxHttpClientError(OkxHttpError):
    """Réponse HTTP 4xx retournée par OKX."""


class OkxHttpServerError(OkxHttpError):
    """Réponse HTTP 5xx retournée par OKX (aucun retry automatique)."""


class OkxInvalidResponseError(OkxGatewayError):
    """Réponse non-JSON ou enveloppe JSON OKX malformée."""


class OkxApiError(OkxGatewayError):
    """Erreur métier/API retournée par OKX (champ `code != '0'` ou `sCode != '0'`)."""

    def __init__(
        self,
        *,
        okx_code: str,
        okx_msg: str,
        http_status: int = 200,
        s_code: str = "",
        s_msg: str = "",
    ) -> None:
        self.okx_code = str(okx_code)
        self.okx_msg = str(okx_msg)
        self.http_status = int(http_status)
        self.s_code = str(s_code)
        self.s_msg = str(s_msg)
        detail = f"{self.okx_msg}" + (f" [sCode={self.s_code}: {self.s_msg}]" if self.s_code else "")
        super().__init__(
            f"Erreur API OKX (code={self.okx_code}, http={self.http_status}) : {detail}"
        )


class OkxAuthError(OkxApiError):
    """Erreur d'authentification, de signature, de passphrase ou d'environnement OKX."""


class OkxRemoteSignatureError(OkxAuthError, OkxSignatureError):
    """Rejet explicite de la signature ou du timestamp par le serveur OKX (50113 / 50112 / 50102)."""


# ==============================================================================
# Utilitaires purs (Conversion Decimal & Timestamp UTC)
# ==============================================================================


def _parse_decimal_opt(value: Any) -> Decimal | None:
    """Convertit une chaîne numérique OKX en Decimal sans passer par float."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return Decimal(raw)
    except (InvalidOperation, ValueError):
        return None


def format_okx_utc_timestamp(dt: datetime | None = None) -> str:
    """
    Formate un datetime UTC au format ISO-8601 attendu par OKX V5 (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    Refuse explicitement tout datetime naïf (sans timezone).
    """
    if dt is None:
        target = datetime.now(timezone.utc)
    else:
        if not isinstance(dt, datetime):
            raise OkxLocalSignatureError("Le timestamp fourni doit être une instance de datetime.")
        if dt.tzinfo is None or dt.tzinfo.utcoffset(dt) is None:
            raise OkxLocalSignatureError(
                "Timestamp naïf refusé : un datetime avec timezone explicite (UTC) est obligatoire."
            )
        target = dt.astimezone(timezone.utc)

    ms = target.microsecond // 1000
    return f"{target.strftime('%Y-%m-%dT%H:%M:%S')}.{ms:03d}Z"


def _assert_no_floats_in_payload(node: Any, path_label: str = "body") -> None:
    """Garantit qu'aucun `float` ne se glisse dans un payload JSON d'écriture OKX."""
    if isinstance(node, float):
        raise OkxConfigurationError(
            f"Type 'float' interdit dans le payload OKX '{path_label}' ({node!r}) : Decimal ou str attendu."
        )
    if isinstance(node, Mapping):
        for k, v in node.items():
            _assert_no_floats_in_payload(v, f"{path_label}.{k}")
    elif isinstance(node, (list, tuple)):
        for idx, item in enumerate(node):
            _assert_no_floats_in_payload(item, f"{path_label}[{idx}]")


# ==============================================================================
# Gateway REST Privé OKX Demo (Lots B1 -> B2.4.2)
# ==============================================================================


class OkxFuturesGateway:
    """
    Gateway REST privé asynchrone pour OKX V5 Unified Account (exclusivement DEMO).

    Invariants de sécurité :
    - Construction verrouillée sur `environment=TradingEnvironment.DEMO`, `demo=True` et `simulated_trading=True`.
    - Domaine REST verrouillé sur `https://www.okx.com`.
    - Injection systématique et revalidation de `x-simulated-trading: 1` avant tout appel réseau.
    - Listes blanches distinctes et fermées pour `GET` (`_request`) et `POST` (`_request_private_post`).
    - Aucun secret exposé dans `__repr__`, `__str__`, les exceptions ou les logs.
    - Aucun retry automatique sur timeout, erreur réseau ou HTTP 5xx.
    """

    def __init__(
        self,
        *,
        api_key: str,
        api_secret: str,
        passphrase: str,
        demo: bool = True,
        environment: TradingEnvironment = TradingEnvironment.DEMO,
        simulated_trading: bool = True,
        base_url: str = EXPECTED_OKX_REST_BASE_URL,
        timeout_sec: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        # 1. Verrous indépendants DEMO / Anti-LIVE (avant toute allocation client/socket)
        if demo is False or environment == TradingEnvironment.LIVE:
            raise OkxLiveModeForbiddenError(
                "SÉCURITÉ ABORT : Toute configuration ou exécution LIVE est strictement interdite sur OkxFuturesGateway."
            )
        if type(demo) is not bool or demo is not True:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : OkxFuturesGateway exige demo=True (type bool strict)."
            )
        if not isinstance(environment, TradingEnvironment) or environment is not TradingEnvironment.DEMO:
            raise OkxDemoConfigError(
                f"SÉCURITÉ ABORT : TradingEnvironment.DEMO obligatoire sur OkxFuturesGateway (reçu : {environment!r})."
            )
        if type(simulated_trading) is not bool or simulated_trading is not True:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : simulated_trading=True (type bool strict) obligatoire sur OkxFuturesGateway."
            )

        # 2. Validation stricte des 3 identifiants OKX Demo
        if not isinstance(api_key, str) or not api_key.strip():
            raise OkxDemoConfigError("Clé API OKX DEMO (api_key) manquante ou vide.")
        if not isinstance(api_secret, str) or not api_secret.strip():
            raise OkxDemoConfigError("Secret API OKX DEMO (api_secret) manquant ou vide.")
        if not isinstance(passphrase, str) or not passphrase.strip():
            raise OkxDemoConfigError("Passphrase API OKX DEMO (passphrase) manquante ou vide.")

        # 3. Validation stricte de l'URL de base REST OKX
        if not isinstance(base_url, str) or not base_url.strip():
            raise OkxDemoConfigError("URL de base OKX (base_url) manquante ou vide.")
        normalized_base_url = base_url.strip().rstrip("/")
        if normalized_base_url != EXPECTED_OKX_REST_BASE_URL:
            raise OkxDemoConfigError(
                f"SÉCURITÉ ABORT : URL REST OKX non autorisée '{normalized_base_url}' "
                f"(attendu '{EXPECTED_OKX_REST_BASE_URL}')."
            )

        if isinstance(timeout_sec, bool) or not isinstance(timeout_sec, (int, float)) or float(timeout_sec) <= 0:
            raise OkxDemoConfigError("Le délai timeout_sec doit être strictement positif.")

        self._demo: bool = True
        self._environment: TradingEnvironment = TradingEnvironment.DEMO
        self._simulated_trading: bool = True
        self._api_key: str = api_key.strip()
        self._api_secret: str = api_secret.strip()
        self._passphrase: str = passphrase.strip()
        self._base_url: str = normalized_base_url
        self._timeout_sec: float = float(timeout_sec)
        self._transport: httpx.AsyncBaseTransport | None = transport
        self._client: httpx.AsyncClient | None = None

        from market.okx_instruments import OkxSwapInstrumentCache

        self._instrument_cache = OkxSwapInstrumentCache()
        self._instrument_refresh_lock = asyncio.Lock()

        logger.info(
            "[OKX FuturesGateway] Configuré en mode DEMO exclusif (%s, x-simulated-trading=1).",
            self._base_url,
        )

    def __repr__(self) -> str:
        return (
            f"<OkxFuturesGateway exchange='OKX' environment='{self._environment.value}' "
            f"demo={self._demo} simulated_trading={self._simulated_trading} "
            f"base_url='{self._base_url}' initialized={self.is_initialized}>"
        )

    __str__ = __repr__

    @property
    def is_demo(self) -> bool:
        """Toujours True : ce gateway est structurellement verrouillé sur OKX Demo."""
        return self._demo

    @property
    def environment(self) -> TradingEnvironment:
        return self._environment

    @property
    def simulated_trading(self) -> bool:
        return self._simulated_trading

    @property
    def exchange_name(self) -> str:
        return "OKX"

    @property
    def is_initialized(self) -> bool:
        return self._client is not None and not self._client.is_closed

    @property
    def instrument_cache(self) -> Any:
        """Retourne le cache mémoire `OkxSwapInstrumentCache` rattaché au gateway."""
        return self._instrument_cache

    def _sanitize_text(self, text: Any) -> str:
        """Masque systématiquement toute occurrence accidentelle des secrets API."""
        sanitized = str(text or "")
        for secret_val in (self._api_key, self._api_secret, self._passphrase):
            if secret_val and secret_val in sanitized:
                sanitized = sanitized.replace(secret_val, "[REDACTED]")
        return sanitized

    # ==========================================================================
    # Cycle de vie du client HTTP asynchrone
    # ==========================================================================

    async def initialize(self) -> None:
        """Initialise le client HTTP asynchrone (opération idempotente)."""
        if self._client is not None and not self._client.is_closed:
            return
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=httpx.Timeout(self._timeout_sec),
            transport=self._transport,
        )
        logger.info("[OKX FuturesGateway] Client HTTP asynchrone initialisé (DEMO).")

    async def close(self) -> None:
        """Ferme proprement le client HTTP asynchrone et libère les connexions."""
        client = self._client
        self._client = None
        if client is not None and not client.is_closed:
            await client.aclose()
            logger.info("[OKX FuturesGateway] Client HTTP asynchrone fermé proprement.")

    async def __aenter__(self) -> OkxFuturesGateway:
        await self.initialize()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    # ==========================================================================
    # Authentification & Signature officielle OKX V5
    # ==========================================================================

    @staticmethod
    def _build_request_path(path: str, params: Mapping[str, Any] | None = None) -> str:
        """
        Construit le `requestPath` exact signé par OKX V5 (incluant la query string pour GET).
        Exemple : `/api/v5/account/balance?ccy=USDT`
        """
        if not isinstance(path, str) or not path.strip():
            raise OkxConfigurationError("Le chemin d'API OKX (path) ne peut pas être vide.")
        clean_path = path.strip()
        if not clean_path.startswith("/"):
            clean_path = f"/{clean_path}"

        if not params:
            return clean_path

        filtered_items = [
            (str(k), str(v))
            for k, v in params.items()
            if v is not None and str(v) != ""
        ]
        if not filtered_items:
            return clean_path

        query_string = urlencode(filtered_items)
        separator = "&" if "?" in clean_path else "?"
        return f"{clean_path}{separator}{query_string}"

    @staticmethod
    def _serialize_body(json_body: Mapping[str, Any] | Sequence[Mapping[str, Any]] | None) -> str:
        """Sérialise de façon déterministe le body JSON transmis et signé."""
        if json_body is None:
            return ""
        _assert_no_floats_in_payload(json_body)
        return json.dumps(json_body, separators=(",", ":"), ensure_ascii=False)

    @staticmethod
    def _build_prehash(
        *,
        timestamp: str,
        method: str,
        request_path: str,
        body: str = "",
    ) -> str:
        """
        Construit la chaîne exacte `prehash = timestamp + METHOD + requestPath + body`.
        """
        if not timestamp or not timestamp.strip():
            raise OkxLocalSignatureError("Timestamp manquant pour le calcul du prehash OKX.")
        if not method or not method.strip():
            raise OkxLocalSignatureError("Méthode HTTP manquante pour le calcul du prehash OKX.")
        if not request_path or not request_path.startswith("/"):
            raise OkxLocalSignatureError(
                "request_path invalide pour le calcul du prehash OKX (doit commencer par '/')."
            )
        method_upper = method.strip().upper()
        return f"{timestamp}{method_upper}{request_path}{body}"

    def _generate_signature(
        self,
        *,
        timestamp: str,
        method: str,
        request_path: str,
        body: str = "",
    ) -> str:
        """
        Calcule la signature officielle OKX V5 :
        `Base64(HMAC-SHA256(api_secret, timestamp + METHOD + requestPath + body))`
        """
        if not self._api_secret or not self._api_secret.strip():
            raise OkxLocalSignatureError("Secret API OKX manquant pour la signature HMAC-SHA256.")
        prehash = self._build_prehash(
            timestamp=timestamp,
            method=method,
            request_path=request_path,
            body=body,
        )
        digest = hmac.new(
            self._api_secret.encode("utf-8"),
            prehash.encode("utf-8"),
            hashlib.sha256,
        ).digest()
        return base64.b64encode(digest).decode("ascii")

    def _build_headers(
        self,
        *,
        method: str,
        request_path: str,
        body: str = "",
        timestamp: str | None = None,
    ) -> dict[str, str]:
        """
        Construit les en-têtes HTTP privés OKX V5 en imposant systématiquement
        `x-simulated-trading: 1` (environnement Demo).
        """
        if self._demo is False or self._environment == TradingEnvironment.LIVE:
            raise OkxLiveModeForbiddenError(
                "SÉCURITÉ ABORT : Tentative de construction de headers en environnement LIVE."
            )
        if type(self._demo) is not bool or not self._demo or type(self._simulated_trading) is not bool or not self._simulated_trading:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : Tentative de construction de headers hors mode DEMO simulé."
            )

        if timestamp is not None:
            if not isinstance(timestamp, str) or _OKX_TIMESTAMP_REGEX.fullmatch(timestamp) is None:
                raise OkxLocalSignatureError(
                    f"Format de timestamp OKX invalide '{timestamp!r}' (attendu YYYY-MM-DDTHH:MM:SS.sssZ)."
                )
            ts = timestamp
        else:
            ts = format_okx_utc_timestamp()

        signature = self._generate_signature(
            timestamp=ts,
            method=method,
            request_path=request_path,
            body=body,
        )
        headers: dict[str, str] = {
            "OK-ACCESS-KEY": self._api_key,
            "OK-ACCESS-SIGN": signature,
            "OK-ACCESS-TIMESTAMP": ts,
            "OK-ACCESS-PASSPHRASE": self._passphrase,
            "Content-Type": "application/json",
            "x-simulated-trading": SIMULATED_TRADING_HEADER_VALUE,
        }

        # Garde défensive finale : ne jamais émettre sans le marqueur Demo OKX
        if headers.get("x-simulated-trading") != "1":
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : Header 'x-simulated-trading: 1' manquant."
            )
        return headers

    def _assert_demo_write_security_locks(
        self,
        *,
        path: str,
        environment: TradingEnvironment | None = None,
    ) -> str:
        """
        Exécute les contrôles de sécurité indépendants AVANT toute ouverture de connexion HTTP
        sur `_request_private_post`. Ne dépend pas d'une simple variable d'environnement.
        Retourne le chemin canonique validé.
        """
        target_env = self._environment if environment is None else environment
        if target_env == TradingEnvironment.LIVE or self._environment == TradingEnvironment.LIVE or self._demo is False:
            raise OkxLiveModeForbiddenError(
                "SÉCURITÉ ABORT : Requête POST refusée — environnement LIVE strictement interdit."
            )
        if (
            not isinstance(target_env, TradingEnvironment)
            or target_env is not TradingEnvironment.DEMO
            or not isinstance(self._environment, TradingEnvironment)
            or self._environment is not TradingEnvironment.DEMO
        ):
            raise OkxDemoConfigError(
                f"SÉCURITÉ ABORT : Requête POST refusée — TradingEnvironment.DEMO obligatoire (reçu : {target_env!r})."
            )
        if type(self._demo) is not bool or self._demo is not True:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : Requête POST refusée — attribut demo=True obligatoire."
            )
        if type(self._simulated_trading) is not bool or self._simulated_trading is not True:
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : Requête POST refusée — simulated_trading=True obligatoire."
            )
        if self._base_url != EXPECTED_OKX_REST_BASE_URL:
            raise OkxDemoConfigError(
                f"SÉCURITÉ ABORT : URL de base non autorisée pour POST : '{self._base_url}'."
            )

        if not isinstance(path, str) or not path.strip():
            raise OkxUnauthorizedEndpointError("Chemin d'API POST OKX manquant ou vide.")
        raw_path = path.strip()
        if "?" in raw_path or "#" in raw_path or ".." in raw_path or " " in raw_path or "://" in raw_path:
            raise OkxUnauthorizedEndpointError(
                f"Chemin POST OKX malformé ou suspect refusé : '{raw_path}'."
            )
        clean_path = raw_path if raw_path.startswith("/") else f"/{raw_path}"
        if clean_path not in ALLOWED_DEMO_POST_PATHS:
            raise OkxUnauthorizedEndpointError(
                f"SÉCURITÉ POST : Endpoint '{clean_path}' non autorisé "
                f"(hors liste blanche {sorted(ALLOWED_DEMO_POST_PATHS)})."
            )
        return clean_path

    @staticmethod
    def _verify_post_headers_before_send(headers: Mapping[str, str]) -> None:
        """
        Vérifie indépendamment les en-têtes générés juste avant l'émission réseau afin
        qu'aucun appel ne puisse partir sans `x-simulated-trading: 1` ni signature valide.
        """
        if headers.get("x-simulated-trading") != "1":
            raise OkxDemoConfigError(
                "SÉCURITÉ ABORT : Header 'x-simulated-trading: 1' absent ou invalide avant envoi POST."
            )
        ts = headers.get("OK-ACCESS-TIMESTAMP", "")
        if not ts or _OKX_TIMESTAMP_REGEX.fullmatch(ts) is None:
            raise OkxLocalSignatureError(
                f"Header OK-ACCESS-TIMESTAMP absent ou invalide avant envoi POST : {ts!r}"
            )
        sig = headers.get("OK-ACCESS-SIGN", "")
        if not sig or len(sig) != 44 or not sig.endswith("="):
            raise OkxLocalSignatureError("Header OK-ACCESS-SIGN absent ou malformé avant envoi POST.")
        if not headers.get("OK-ACCESS-KEY") or not headers.get("OK-ACCESS-PASSPHRASE"):
            raise OkxDemoConfigError("Headers d'authentification OKX incomplets avant envoi POST.")

    # ==========================================================================
    # Exécution de requête HTTP & Validation de réponse OKX (Zéro retry)
    # ==========================================================================

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timestamp: str | None = None,
    ) -> dict[str, Any]:
        """
        Exécute une requête REST `GET` en lecture seule (sans retry) vers OKX Demo.
        Toute requête d'écriture sur `_request` demeure structurellement refusée.
        """
        method_upper = (method or "").strip().upper()
        base_path = (path or "").strip().split("?", 1)[0]
        if base_path and not base_path.startswith("/"):
            base_path = f"/{base_path}"
        request_path = self._build_request_path(path, params)

        if method_upper != "GET":
            raise OkxUnauthorizedEndpointError(
                f"SÉCURITÉ LECTURE SEULE : Méthode HTTP '{method_upper}' refusée sur _request('{base_path}') "
                "(utiliser exclusivement les méthodes dédiées)."
            )
        if base_path not in ALLOWED_READONLY_GET_PATHS:
            raise OkxUnauthorizedEndpointError(
                f"SÉCURITÉ LECTURE SEULE : Appel interdit vers l'endpoint '{base_path}' "
                "(non inscrit dans la liste blanche de consultation)."
            )

        headers = self._build_headers(
            method="GET",
            request_path=request_path,
            body="",
            timestamp=timestamp,
        )

        if self._client is None or self._client.is_closed:
            await self.initialize()
        assert self._client is not None

        try:
            response = await self._client.request(
                method="GET",
                url=request_path,
                headers=headers,
            )
        except httpx.TimeoutException as exc:
            safe_err = self._sanitize_text(exc)
            logger.warning("[OKX FuturesGateway] Timeout sur GET %s : %s", path, safe_err)
            raise OkxTimeoutError(f"Timeout lors de la requête OKX GET {path} : {safe_err}") from None
        except httpx.RequestError as exc:
            safe_err = self._sanitize_text(exc)
            logger.warning("[OKX FuturesGateway] Erreur réseau sur GET %s : %s", path, safe_err)
            raise OkxNetworkError(f"Erreur réseau lors de la requête OKX GET {path} : {safe_err}") from None

        return self._parse_and_validate_response(
            response=response,
            method="GET",
            path=path,
        )

    async def _request_private_post(
        self,
        path: str,
        *,
        json_body: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        timestamp: str | None = None,
        environment: TradingEnvironment | None = None,
    ) -> dict[str, Any]:
        """
        Exécute une requête privée `POST` verrouillée en mode DEMO vers OKX V5.

        Garanties de sécurité (exécutées AVANT toute ouverture de connexion HTTP) :
        1. `TradingEnvironment.DEMO`, `demo=True` et `simulated_trading=True` obligatoires.
        2. Refus immédiat de toute configuration `LIVE` (`OkxLiveModeForbiddenError`).
        3. Chemin validé contre la liste blanche fermée `ALLOWED_DEMO_POST_PATHS`.
        4. Aucun `float` toléré dans `json_body` ; sérialisation JSON exacte signée par HMAC-SHA256.
        5. Vérification indépendante de `x-simulated-trading: 1` et de `OK-ACCESS-SIGN` avant envoi.
        6. **Zéro retry automatique** sur timeout, erreur réseau ou HTTP 5xx (évite toute double soumission).
        """
        clean_path = self._assert_demo_write_security_locks(
            path=path,
            environment=environment,
        )

        if isinstance(json_body, Mapping):
            if len(json_body) == 0:
                raise OkxConfigurationError(f"Body JSON POST vide refusé sur '{clean_path}'.")
        elif isinstance(json_body, Sequence) and not isinstance(json_body, (str, bytes, bytearray)):
            if len(json_body) == 0 or not all(isinstance(item, Mapping) and len(item) > 0 for item in json_body):
                raise OkxConfigurationError(
                    f"Liste JSON POST vide ou invalide refusée sur '{clean_path}'."
                )
        else:
            raise OkxConfigurationError(
                f"Type de body JSON invalide pour POST '{clean_path}' : {type(json_body).__name__}"
            )

        body_str = self._serialize_body(json_body)
        headers = self._build_headers(
            method="POST",
            request_path=clean_path,
            body=body_str,
            timestamp=timestamp,
        )
        self._verify_post_headers_before_send(headers)

        if self._client is None or self._client.is_closed:
            await self.initialize()
        assert self._client is not None

        try:
            response = await self._client.request(
                method="POST",
                url=clean_path,
                headers=headers,
                content=body_str.encode("utf-8"),
            )
        except httpx.TimeoutException as exc:
            safe_err = self._sanitize_text(exc)
            logger.warning("[OKX FuturesGateway] Timeout ambigu (ZÉRO RETRY) sur POST %s : %s", clean_path, safe_err)
            raise OkxTimeoutError(
                f"Timeout lors de la requête OKX POST {clean_path} (aucun retry automatique effectué) : {safe_err}"
            ) from None
        except httpx.RequestError as exc:
            safe_err = self._sanitize_text(exc)
            logger.warning("[OKX FuturesGateway] Erreur réseau (ZÉRO RETRY) sur POST %s : %s", clean_path, safe_err)
            raise OkxNetworkError(
                f"Erreur réseau lors de la requête OKX POST {clean_path} (aucun retry automatique effectué) : {safe_err}"
            ) from None

        return self._parse_and_validate_response(
            response=response,
            method="POST",
            path=clean_path,
        )

    def _extract_first_sub_error(self, data_field: Any) -> tuple[str, str]:
        if isinstance(data_field, list):
            for entry in data_field:
                if isinstance(entry, Mapping):
                    s_code = str(entry.get("sCode", "")).strip()
                    if s_code and s_code != "0":
                        s_msg = self._sanitize_text(entry.get("sMsg", ""))
                        return s_code, s_msg
        return "", ""

    def _raise_typed_auth_error(
        self,
        *,
        okx_code: str,
        okx_msg: str,
        http_status: int,
    ) -> None:
        if okx_code in OKX_SIGNATURE_ERROR_CODES:
            raise OkxRemoteSignatureError(
                okx_code=okx_code,
                okx_msg=okx_msg,
                http_status=http_status,
            )
        raise OkxAuthError(
            okx_code=okx_code,
            okx_msg=okx_msg,
            http_status=http_status,
        )

    def _parse_and_validate_response(
        self,
        *,
        response: httpx.Response,
        method: str,
        path: str,
    ) -> dict[str, Any]:
        """
        Valide le code HTTP ET l'enveloppe JSON OKX (`code == '0'` et `data` liste).
        Distingue explicitement HTTP 4xx (`OkxHttpClientError`), HTTP 5xx (`OkxHttpServerError`),
        erreurs de signature (`OkxRemoteSignatureError`), erreurs d'auth (`OkxAuthError`)
        et erreurs métier OKX (`OkxApiError`, incluant `sCode` / `sMsg`).
        """
        status_code = response.status_code

        payload: Any = None
        json_valid = False
        try:
            payload = response.json()
            json_valid = True
        except (ValueError, json.JSONDecodeError):
            json_valid = False

        if status_code < 200 or status_code >= 300:
            if json_valid and isinstance(payload, dict) and "code" in payload:
                okx_code = str(payload.get("code", "")).strip()
                okx_msg = self._sanitize_text(payload.get("msg", "HTTP error"))
                s_code, s_msg = self._extract_first_sub_error(payload.get("data"))
                if status_code in (401, 403) or okx_code in OKX_AUTH_ERROR_CODES:
                    logger.error(
                        "[OKX FuturesGateway] Échec d'authentification sur %s %s (http=%d, code=%s) : %s",
                        method,
                        path,
                        status_code,
                        okx_code,
                        okx_msg,
                    )
                    self._raise_typed_auth_error(
                        okx_code=okx_code or str(status_code),
                        okx_msg=okx_msg,
                        http_status=status_code,
                    )
                logger.warning(
                    "[OKX FuturesGateway] Erreur API/HTTP sur %s %s (http=%d, code=%s) : %s",
                    method,
                    path,
                    status_code,
                    okx_code,
                    okx_msg,
                )
                raise OkxApiError(
                    okx_code=okx_code or str(status_code),
                    okx_msg=okx_msg,
                    http_status=status_code,
                    s_code=s_code,
                    s_msg=s_msg,
                )

            raw_snippet = self._sanitize_text(response.text[:300])
            if status_code in (401, 403):
                logger.error("[OKX FuturesGateway] Accès refusé HTTP %d sur %s %s.", status_code, method, path)
                raise OkxAuthError(
                    okx_code=str(status_code),
                    okx_msg=raw_snippet or f"HTTP {status_code}",
                    http_status=status_code,
                )
            logger.warning("[OKX FuturesGateway] Erreur HTTP %d sur %s %s.", status_code, method, path)
            if 400 <= status_code < 500:
                raise OkxHttpClientError(status_code, raw_snippet or f"Statut HTTP {status_code}")
            if status_code >= 500:
                raise OkxHttpServerError(status_code, raw_snippet or f"Statut HTTP {status_code}")
            raise OkxHttpError(status_code, raw_snippet or f"Statut HTTP {status_code}")

        if not json_valid or not isinstance(payload, dict):
            logger.error("[OKX FuturesGateway] Réponse JSON invalide sur %s %s (HTTP %d).", method, path, status_code)
            raise OkxInvalidResponseError(f"Réponse OKX invalide ou non-JSON sur {method} {path}.")

        if "code" not in payload:
            raise OkxInvalidResponseError(
                f"Champ obligatoire 'code' absent de la réponse OKX sur {method} {path}."
            )

        okx_code = str(payload.get("code", "")).strip()
        if okx_code != "0":
            okx_msg = self._sanitize_text(payload.get("msg", "Erreur OKX non spécifiée"))
            s_code, s_msg = self._extract_first_sub_error(payload.get("data"))
            if okx_code in OKX_AUTH_ERROR_CODES:
                logger.error(
                    "[OKX FuturesGateway] Erreur d'authentification OKX sur %s %s (code=%s) : %s",
                    method,
                    path,
                    okx_code,
                    okx_msg,
                )
                self._raise_typed_auth_error(
                    okx_code=okx_code,
                    okx_msg=okx_msg,
                    http_status=status_code,
                )
            logger.warning(
                "[OKX FuturesGateway] Échec API OKX sur %s %s (code=%s, sCode=%s) : %s",
                method,
                path,
                okx_code,
                s_code,
                okx_msg,
            )
            raise OkxApiError(
                okx_code=okx_code,
                okx_msg=okx_msg,
                http_status=status_code,
                s_code=s_code,
                s_msg=s_msg,
            )

        data_field = payload.get("data")
        if not isinstance(data_field, list):
            raise OkxInvalidResponseError(
                f"Champ 'data' invalide (liste attendue) dans la réponse OKX sur {method} {path}."
            )

        return payload

    # ==========================================================================
    # Endpoints de consultation (Lecture seule — Lot B1)
    # ==========================================================================

    async def ping(self) -> dict[str, Any]:
        """Vérifie en lecture seule la joignabilité REST OKX V5 via `/api/v5/public/time`."""
        return await self.get_server_time()

    async def get_server_time(self) -> dict[str, Any]:
        """
        Récupère l'heure officielle du serveur OKX V5 (`GET /api/v5/public/time`).
        Retourne `{'ts_ms': int, 'iso_utc': str, 'raw': dict}`.
        """
        payload = await self._request("GET", "/api/v5/public/time")
        data_list = payload["data"]
        if not data_list or not isinstance(data_list[0], dict):
            raise OkxInvalidResponseError("Réponse OKX /api/v5/public/time vide.")

        entry = data_list[0]
        ts_raw = entry.get("ts")
        try:
            ts_ms = int(str(ts_raw).strip())
        except (TypeError, ValueError) as exc:
            raise OkxInvalidResponseError(
                f"Timestamp serveur OKX invalide dans /api/v5/public/time : {ts_raw!r}"
            ) from exc

        dt_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        return {
            "ts_ms": ts_ms,
            "iso_utc": format_okx_utc_timestamp(dt_utc),
            "raw": dict(entry),
        }

    async def get_ticker(self, inst_id: str) -> dict[str, Any]:
        """
        Récupère en lecture seule le ticker public OKX V5 (`GET /api/v5/market/ticker`).
        Valide le code de retour OKX (via `_request`), le champ `last` (Decimal fini > 0)
        et le timestamp `ts` éventuel.
        """
        target_id = str(inst_id or "").strip().upper()
        if not target_id:
            raise OkxConfigurationError("inst_id est obligatoire pour get_ticker().")

        payload = await self._request(
            "GET",
            "/api/v5/market/ticker",
            params={"instId": target_id},
        )
        data_list = payload.get("data")
        if not isinstance(data_list, list) or not data_list or not isinstance(data_list[0], dict):
            raise OkxInvalidResponseError(
                f"Réponse OKX /api/v5/market/ticker vide pour '{target_id}'."
            )

        entry = data_list[0]
        raw_last = entry.get("last")
        if raw_last is None or isinstance(raw_last, bool) or str(raw_last).strip() == "":
            raise OkxInvalidResponseError(
                f"Champ 'last' absent dans /api/v5/market/ticker pour '{target_id}'."
            )
        try:
            last_px = Decimal(str(raw_last).strip())
        except Exception as exc:
            raise OkxInvalidResponseError(
                f"Prix 'last' invalide dans /api/v5/market/ticker pour '{target_id}' : {raw_last!r}"
            ) from exc
        if not last_px.is_finite() or last_px <= Decimal("0"):
            raise OkxInvalidResponseError(
                f"Prix 'last' non positif ou non fini dans /api/v5/market/ticker pour '{target_id}' : {raw_last!r}"
            )

        ts_ms: int | None = None
        raw_ts = entry.get("ts")
        if raw_ts is not None and str(raw_ts).strip() != "":
            try:
                parsed_ts = int(str(raw_ts).strip())
            except (TypeError, ValueError) as exc:
                raise OkxInvalidResponseError(
                    f"Timestamp 'ts' invalide dans /api/v5/market/ticker pour '{target_id}' : {raw_ts!r}"
                ) from exc
            if parsed_ts > 0:
                ts_ms = parsed_ts

        return {
            "inst_id": str(entry.get("instId") or target_id).strip().upper(),
            "last": last_px,
            "ts_ms": ts_ms,
            "raw": dict(entry),
        }

    async def get_account_config(self) -> dict[str, Any]:
        """
        Consulte la configuration du compte privé OKX Demo (`GET /api/v5/account/config`).
        Permet notamment d'inspecter `posMode` (`net_mode` vs `long_short_mode`) et `acctLv`.
        """
        payload = await self._request("GET", "/api/v5/account/config")
        data_list = payload["data"]
        if not data_list or not isinstance(data_list[0], dict):
            raise OkxInvalidResponseError("Réponse OKX /api/v5/account/config vide.")

        cfg = data_list[0]
        return {
            "uid": str(cfg.get("uid", "")),
            "acct_lv": str(cfg.get("acctLv", "")),
            "pos_mode": str(cfg.get("posMode", "")),
            "auto_loan": bool(cfg.get("autoLoan", False)),
            "level": str(cfg.get("level", "")),
            "perm": str(cfg.get("perm", "")),
            "raw": dict(cfg),
        }

    async def get_account_balance(self, asset: str = "USDT") -> dict[str, Any]:
        """
        Consulte le solde privé du compte OKX Demo (`GET /api/v5/account/balance?ccy=<asset>`).
        Toutes les valeurs monétaires présentes sont converties en `Decimal` (ou `None` si absentes).
        """
        ccy = (asset or "USDT").strip().upper()
        if not ccy:
            raise OkxConfigurationError("L'actif (asset) demandé pour le solde ne peut pas être vide.")

        payload = await self._request(
            "GET",
            "/api/v5/account/balance",
            params={"ccy": ccy},
        )
        data_list = payload["data"]
        if not data_list or not isinstance(data_list[0], dict):
            raise OkxInvalidResponseError("Réponse OKX /api/v5/account/balance vide.")

        account_obj = data_list[0]
        total_eq = _parse_decimal_opt(account_obj.get("totalEq"))
        details = account_obj.get("details") if isinstance(account_obj.get("details"), list) else []

        detail_match: dict[str, Any] | None = None
        for item in details:
            if isinstance(item, dict) and str(item.get("ccy", "")).strip().upper() == ccy:
                detail_match = item
                break

        available_balance: Decimal | None = None
        cash_balance: Decimal | None = None
        currency_equity: Decimal | None = None
        unrealized_pnl: Decimal | None = None
        frozen_margin: Decimal | None = None

        if detail_match is not None:
            avail_eq = _parse_decimal_opt(detail_match.get("availEq"))
            avail_bal = _parse_decimal_opt(detail_match.get("availBal"))
            available_balance = avail_eq if avail_eq is not None else avail_bal
            cash_balance = _parse_decimal_opt(detail_match.get("cashBal"))
            currency_equity = _parse_decimal_opt(detail_match.get("eq"))
            unrealized_pnl = _parse_decimal_opt(detail_match.get("upl"))
            frozen_margin = _parse_decimal_opt(detail_match.get("ordFrozen"))

        return {
            "currency": ccy,
            "total_equity": total_eq,
            "currency_equity": currency_equity,
            "available_balance": available_balance,
            "cash_balance": cash_balance,
            "unrealized_pnl": unrealized_pnl,
            "frozen_margin": frozen_margin,
            "raw": dict(account_obj),
        }

    # ==========================================================================
    # Métadonnées & Cache des instruments OKX SWAP (Lot B2.1 — Lecture publique)
    # ==========================================================================

    async def fetch_swap_instruments(self, *, inst_id: str | None = None) -> list[Any]:
        """
        Interroge `GET /api/v5/public/instruments?instType=SWAP` (et `instId` optionnel),
        valide les métadonnées reçues en `Decimal` et met à jour le cache mémoire.
        """
        from market.okx_instruments import (
            OkxInstrumentNotFoundError,
            OkxInvalidInstrumentError,
            OkxSwapInstrument,
        )

        params: dict[str, str] = {"instType": "SWAP"}
        target_id: str | None = None
        if inst_id is not None and inst_id.strip():
            target_id = inst_id.strip().upper()
            params["instId"] = target_id

        payload = await self._request("GET", "/api/v5/public/instruments", params=params)
        data_list = payload["data"]

        if not data_list:
            if target_id is not None:
                raise OkxInstrumentNotFoundError(
                    f"Instrument SWAP '{target_id}' absent de la réponse OKX /api/v5/public/instruments."
                )
            raise OkxInvalidResponseError(
                "Réponse OKX /api/v5/public/instruments?instType=SWAP vide."
            )

        if target_id is not None:
            # Requête ciblée : validation stricte et mise à jour unitaire sans écraser les autres instruments cachés
            parsed_single = [OkxSwapInstrument.from_okx_dict(item) for item in data_list]
            for inst in parsed_single:
                self._instrument_cache.put(inst)
            return parsed_single

        # Requête globale : remplacement atomique du cache par les instruments valides uniquement
        count, _ = self._instrument_cache.load_from_payloads(
            data_list,
            replace=True,
            strict=False,
        )
        if count <= 0:
            raise OkxInvalidInstrumentError(
                "Aucun instrument SWAP valide trouvé dans /api/v5/public/instruments."
            )
        return list(self._instrument_cache.all())

    async def refresh_swap_instruments(self) -> int:
        """
        Rafraîchit de manière non-bloquante et sérialisée (`asyncio.Lock`) l'intégralité
        du cache mémoire des instruments OKX SWAP. Retourne le nombre d'instruments chargés.
        """
        async with self._instrument_refresh_lock:
            instruments = await self.fetch_swap_instruments()
            return len(instruments)

    async def get_swap_instrument(
        self,
        identifier: str,
        *,
        require_live: bool = True,
        refresh_if_missing: bool = True,
    ) -> Any:
        """
        Récupère un `OkxSwapInstrument` par `instId` (`'BTC-USDT-SWAP'`) ou symbole Stark (`'BTCUSDT'`).
        Consulte d'abord le cache mémoire en O(1) ; en cas d'absence et si `refresh_if_missing=True`,
        rafraîchit le cache une seule fois sous verrou asynchrone.
        """
        from market.okx_instruments import OkxInstrumentNotFoundError

        try:
            return self._instrument_cache.get_by_symbol_or_inst_id(
                identifier,
                require_live=require_live,
            )
        except OkxInstrumentNotFoundError:
            if not refresh_if_missing:
                raise

        async with self._instrument_refresh_lock:
            # Double-check après acquisition du verrou pour éviter des téléchargements redondants
            try:
                return self._instrument_cache.get_by_symbol_or_inst_id(
                    identifier,
                    require_live=require_live,
                )
            except OkxInstrumentNotFoundError:
                pass
            await self.fetch_swap_instruments()
            return self._instrument_cache.get_by_symbol_or_inst_id(
                identifier,
                require_live=require_live,
            )

    # ==========================================================================
    # Consultation en lecture seule : Ordres, Positions et Fills (Lot B2.2.1)
    # ==========================================================================

    @staticmethod
    def _validate_inst_type(inst_type: str | None, *, required: bool) -> str | None:
        if inst_type is None or not str(inst_type).strip():
            if required:
                raise OkxConfigurationError("Le paramètre 'inst_type' (instType) est obligatoire pour cet endpoint OKX.")
            return None
        cleaned = str(inst_type).strip().upper()
        if cleaned not in SUPPORTED_OKX_INST_TYPES:
            raise OkxConfigurationError(
                f"instType OKX invalide '{cleaned}' (attendu l'un de {sorted(SUPPORTED_OKX_INST_TYPES)})."
            )
        return cleaned

    @staticmethod
    def _validate_page_limit(limit: int | None) -> str | None:
        if limit is None:
            return None
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise OkxConfigurationError(f"Le paramètre 'limit' doit être un entier (reçu : {limit!r}).")
        if limit < 1 or limit > OKX_MAX_PAGE_LIMIT:
            raise OkxConfigurationError(
                f"Le paramètre 'limit' OKX doit être compris entre 1 et {OKX_MAX_PAGE_LIMIT} (reçu : {limit})."
            )
        return str(limit)

    @staticmethod
    def _validate_cursor(cursor: str | int | None, name: str) -> str | None:
        if cursor is None:
            return None
        if isinstance(cursor, bool) or isinstance(cursor, float):
            raise OkxConfigurationError(f"Curseur de pagination '{name}' invalide : {cursor!r}")
        cleaned = str(cursor).strip()
        return cleaned or None

    async def get_pending_orders(
        self,
        *,
        inst_type: str | None = "SWAP",
        uly: str | None = None,
        inst_id: str | None = None,
        ord_type: str | None = None,
        state: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte les ordres ouverts (`live` ou `partially_filled`) via `GET /api/v5/trade/orders-pending`.
        Pagination par curseur `ordId` (`after` = plus anciens, `before` = plus récents, `limit` <= 100).
        """
        from market.okx_models import OkxOrderData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=False),
            "uly": uly.strip().upper() if uly and uly.strip() else None,
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "ordType": ord_type.strip().lower() if ord_type and ord_type.strip() else None,
            "state": state.strip().lower() if state and state.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/orders-pending", params=params)
        return tuple(OkxOrderData.from_okx_dict(item) for item in payload["data"])

    async def get_order(
        self,
        *,
        inst_id: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> Any | None:
        """
        Consulte les détails d'un ordre unique via `GET /api/v5/trade/order`.
        Exige `inst_id` ainsi qu'au moins l'un de `ord_id` ou `cl_ord_id`.
        Retourne `OkxOrderData` ou `None` si la liste `data` retournée est vide.
        """
        from market.okx_models import OkxOrderData

        if not isinstance(inst_id, str) or not inst_id.strip():
            raise OkxConfigurationError("Le paramètre 'inst_id' (instId) est obligatoire pour get_order().")

        clean_ord_id = ord_id.strip() if isinstance(ord_id, str) and ord_id.strip() else None
        clean_cl_ord_id = cl_ord_id.strip() if isinstance(cl_ord_id, str) and cl_ord_id.strip() else None
        if clean_ord_id is None and clean_cl_ord_id is None:
            raise OkxConfigurationError(
                "Au moins l'un de 'ord_id' (ordId) ou 'cl_ord_id' (clOrdId) est obligatoire pour get_order()."
            )

        params: dict[str, str | None] = {
            "instId": inst_id.strip().upper(),
            "ordId": clean_ord_id,
            "clOrdId": clean_cl_ord_id,
        }
        payload = await self._request("GET", "/api/v5/trade/order", params=params)
        data_list = payload["data"]
        if not data_list:
            return None
        return OkxOrderData.from_okx_dict(data_list[0])

    async def get_orders_history(
        self,
        *,
        inst_type: str = "SWAP",
        uly: str | None = None,
        inst_id: str | None = None,
        ord_type: str | None = None,
        state: str | None = None,
        category: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        begin: int | str | None = None,
        end: int | str | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte l'historique des ordres terminés des **7 derniers jours** (`GET /api/v5/trade/orders-history`).
        `instType` est obligatoire sur OKX V5 (défaut `'SWAP'`).
        """
        from market.okx_models import OkxOrderData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=True),
            "uly": uly.strip().upper() if uly and uly.strip() else None,
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "ordType": ord_type.strip().lower() if ord_type and ord_type.strip() else None,
            "state": state.strip().lower() if state and state.strip() else None,
            "category": category.strip().lower() if category and category.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "begin": self._validate_cursor(begin, "begin"),
            "end": self._validate_cursor(end, "end"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/orders-history", params=params)
        return tuple(OkxOrderData.from_okx_dict(item) for item in payload["data"])

    async def get_orders_history_archive(
        self,
        *,
        inst_type: str = "SWAP",
        uly: str | None = None,
        inst_id: str | None = None,
        ord_type: str | None = None,
        state: str | None = None,
        category: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        begin: int | str | None = None,
        end: int | str | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte l'archive historique des ordres terminés des **3 derniers mois**
        (`GET /api/v5/trade/orders-history-archive`). `instType` est obligatoire sur OKX V5.
        """
        from market.okx_models import OkxOrderData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=True),
            "uly": uly.strip().upper() if uly and uly.strip() else None,
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "ordType": ord_type.strip().lower() if ord_type and ord_type.strip() else None,
            "state": state.strip().lower() if state and state.strip() else None,
            "category": category.strip().lower() if category and category.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "begin": self._validate_cursor(begin, "begin"),
            "end": self._validate_cursor(end, "end"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/orders-history-archive", params=params)
        return tuple(OkxOrderData.from_okx_dict(item) for item in payload["data"])

    async def get_positions(
        self,
        *,
        inst_type: str | None = "SWAP",
        inst_id: str | None = None,
        pos_id: str | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte les positions ouvertes actuelles via `GET /api/v5/account/positions`.
        Note conforme à la doc OKX V5 : cet endpoint ne supporte ni `limit`, ni `after`, ni `before`.
        """
        from market.okx_models import OkxPositionData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=False),
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "posId": pos_id.strip() if pos_id and pos_id.strip() else None,
        }
        payload = await self._request("GET", "/api/v5/account/positions", params=params)
        return tuple(OkxPositionData.from_okx_dict(item) for item in payload["data"])

    async def get_position(
        self,
        *,
        inst_id: str,
        pos_id: str | None = None,
        pos_side: str | None = None,
    ) -> Any | None:
        """
        Consulte le détail d'une position précise via `GET /api/v5/account/positions` filtré par `instId`
        (et optionnellement `posId` / `posSide`). Retourne `OkxPositionData` ou `None` si aucune position ne correspond.
        """
        if not isinstance(inst_id, str) or not inst_id.strip():
            raise OkxConfigurationError("Le paramètre 'inst_id' (instId) est obligatoire pour get_position().")

        positions = await self.get_positions(
            inst_type="SWAP" if inst_id.strip().upper().endswith("-SWAP") else None,
            inst_id=inst_id,
            pos_id=pos_id,
        )
        if not positions:
            return None
        if pos_side is not None and pos_side.strip():
            wanted_side = pos_side.strip().lower()
            for p in positions:
                if p.pos_side == wanted_side:
                    return p
            return None
        return positions[0]

    async def get_positions_history(
        self,
        *,
        inst_type: str | None = "SWAP",
        inst_id: str | None = None,
        mgn_mode: str | None = None,
        close_type: str | int | None = None,
        pos_id: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte l'historique détaillé des positions mises à jour / clôturées des **3 derniers mois**
        (`GET /api/v5/account/positions-history`).
        Pagination par timestamp `uTime` en millisecondes (`after` = plus anciens, `before` = plus récents, `limit` <= 100).
        """
        from market.okx_models import OkxPositionHistoryData

        clean_mgn: str | None = None
        if mgn_mode is not None and mgn_mode.strip():
            clean_mgn = mgn_mode.strip().lower()
            if clean_mgn not in ("isolated", "cross"):
                raise OkxConfigurationError(
                    f"mgnMode OKX invalide '{mgn_mode}' (attendu 'isolated' ou 'cross')."
                )

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=False),
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "mgnMode": clean_mgn,
            "type": self._validate_cursor(close_type, "close_type"),
            "posId": pos_id.strip() if pos_id and pos_id.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/account/positions-history", params=params)
        return tuple(OkxPositionHistoryData.from_okx_dict(item) for item in payload["data"])

    async def get_fills(
        self,
        *,
        inst_type: str | None = "SWAP",
        uly: str | None = None,
        inst_id: str | None = None,
        ord_id: str | None = None,
        sub_type: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        begin: int | str | None = None,
        end: int | str | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte les exécutions (fills) des **3 derniers jours** (`GET /api/v5/trade/fills`).
        Pagination par curseur `billId` (`after` = plus anciens, `before` = plus récents, `limit` <= 100).
        """
        from market.okx_models import OkxFillData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=False),
            "uly": uly.strip().upper() if uly and uly.strip() else None,
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "ordId": ord_id.strip() if ord_id and ord_id.strip() else None,
            "subType": sub_type.strip() if sub_type and sub_type.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "begin": self._validate_cursor(begin, "begin"),
            "end": self._validate_cursor(end, "end"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/fills", params=params)
        return tuple(OkxFillData.from_okx_dict(item) for item in payload["data"])

    async def get_fills_history(
        self,
        *,
        inst_type: str = "SWAP",
        uly: str | None = None,
        inst_id: str | None = None,
        ord_id: str | None = None,
        sub_type: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        begin: int | str | None = None,
        end: int | str | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte l'historique des exécutions (fills) des **3 derniers mois** (`GET /api/v5/trade/fills-history`).
        `instType` est obligatoire sur OKX V5 (défaut `'SWAP'`). Pagination par `billId` (`limit` <= 100).
        """
        from market.okx_models import OkxFillData

        params: dict[str, str | None] = {
            "instType": self._validate_inst_type(inst_type, required=True),
            "uly": uly.strip().upper() if uly and uly.strip() else None,
            "instId": inst_id.strip().upper() if inst_id and inst_id.strip() else None,
            "ordId": ord_id.strip() if ord_id and ord_id.strip() else None,
            "subType": sub_type.strip() if sub_type and sub_type.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "begin": self._validate_cursor(begin, "begin"),
            "end": self._validate_cursor(end, "end"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/fills-history", params=params)
        return tuple(OkxFillData.from_okx_dict(item) for item in payload["data"])

    # ==========================================================================
    # Endpoints GET additionnels (Lot B2.4.2 : Ordres Algo & Leverage Info)
    # ==========================================================================

    @staticmethod
    def _validate_algo_ord_type(ord_type: str) -> str:
        if not isinstance(ord_type, str) or not ord_type.strip():
            raise OkxConfigurationError("Le paramètre 'ord_type' (ordType) est obligatoire pour les ordres Algo OKX.")
        tokens = [tok.strip().lower() for tok in ord_type.split(",") if tok.strip()]
        if not tokens:
            raise OkxConfigurationError("Le paramètre 'ord_type' (ordType) ne peut pas être vide.")
        for tok in tokens:
            if tok not in SUPPORTED_OKX_ALGO_ORD_TYPES:
                raise OkxConfigurationError(
                    f"ordType Algo OKX invalide '{tok}' (attendu parmi {sorted(SUPPORTED_OKX_ALGO_ORD_TYPES)})."
                )
        return ",".join(tokens)

    @staticmethod
    def _validate_td_or_mgn_mode(mode: str, field_name: str = "td_mode") -> str:
        if not isinstance(mode, str) or not mode.strip():
            raise OkxConfigurationError(f"Le paramètre '{field_name}' est obligatoire ('isolated' ou 'cross').")
        cleaned = mode.strip().lower()
        if cleaned not in ("isolated", "cross"):
            raise OkxConfigurationError(
                f"Mode de marge OKX invalide pour '{field_name}' : {mode!r} ('isolated' ou 'cross' attendu)."
            )
        return cleaned

    @staticmethod
    def _validate_swap_inst_id(inst_id: str, context: str) -> str:
        if not isinstance(inst_id, str) or not inst_id.strip():
            raise OkxConfigurationError(f"Le paramètre 'inst_id' (instId) est obligatoire pour {context}.")
        cleaned = inst_id.strip().upper()
        parts = cleaned.split("-")
        if len(parts) != 3 or parts[2] != "SWAP" or not parts[0] or not parts[1]:
            raise OkxConfigurationError(
                f"Format instId SWAP invalide pour {context} : {inst_id!r} (attendu 'BASE-QUOTE-SWAP')."
            )
        return cleaned

    async def get_pending_algo_orders(
        self,
        *,
        ord_type: str = "conditional,oco",
        algo_id: str | None = None,
        inst_type: str | None = "SWAP",
        inst_id: str | None = None,
        cl_ord_id: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte les ordres Algo actifs (`GET /api/v5/trade/orders-algo-pending`).
        Lecture seule stricte — ne modifie aucun état sur le compte OKX.
        """
        from market.okx_models import OkxAlgoOrderData

        params: dict[str, str | None] = {
            "ordType": self._validate_algo_ord_type(ord_type),
            "algoId": algo_id.strip() if isinstance(algo_id, str) and algo_id.strip() else None,
            "instType": self._validate_inst_type(inst_type, required=False),
            "instId": inst_id.strip().upper() if isinstance(inst_id, str) and inst_id.strip() else None,
            "algoClOrdId": cl_ord_id.strip() if isinstance(cl_ord_id, str) and cl_ord_id.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/orders-algo-pending", params=params)
        return tuple(OkxAlgoOrderData.from_okx_dict(item) for item in payload["data"])

    async def get_algo_orders_history(
        self,
        *,
        ord_type: str = "conditional,oco",
        state: str | None = "effective",
        algo_id: str | None = None,
        inst_type: str | None = "SWAP",
        inst_id: str | None = None,
        after: str | int | None = None,
        before: str | int | None = None,
        limit: int | None = None,
    ) -> tuple[Any, ...]:
        """
        Consulte l'historique des ordres Algo terminés des 3 derniers mois
        (`GET /api/v5/trade/orders-algo-history`).
        Sur OKX V5, au moins l'un de `state` (`effective`, `canceled`, `order_failed`) ou `algo_id` est requis.
        """
        from market.okx_models import OkxAlgoOrderData

        clean_state = state.strip().lower() if isinstance(state, str) and state.strip() else None
        clean_algo_id = algo_id.strip() if isinstance(algo_id, str) and algo_id.strip() else None
        if clean_state is None and clean_algo_id is None:
            raise OkxConfigurationError(
                "Au moins l'un de 'state' ou 'algo_id' est obligatoire pour get_algo_orders_history()."
            )
        if clean_state is not None and clean_state not in ("effective", "canceled", "order_failed"):
            raise OkxConfigurationError(
                f"État 'state' invalide pour get_algo_orders_history() : {state!r} "
                "(attendu 'effective', 'canceled' ou 'order_failed')."
            )

        params: dict[str, str | None] = {
            "ordType": self._validate_algo_ord_type(ord_type),
            "state": clean_state,
            "algoId": clean_algo_id,
            "instType": self._validate_inst_type(inst_type, required=False),
            "instId": inst_id.strip().upper() if isinstance(inst_id, str) and inst_id.strip() else None,
            "after": self._validate_cursor(after, "after"),
            "before": self._validate_cursor(before, "before"),
            "limit": self._validate_page_limit(limit),
        }
        payload = await self._request("GET", "/api/v5/trade/orders-algo-history", params=params)
        return tuple(OkxAlgoOrderData.from_okx_dict(item) for item in payload["data"])

    async def get_leverage_info(
        self,
        *,
        inst_id: str,
        mgn_mode: str,
    ) -> tuple[Any, ...]:
        """
        Consulte le levier actuellement configuré sur OKX Demo pour un instrument et un mode de marge
        (`GET /api/v5/account/leverage-info`).
        """
        from market.okx_models import OkxLeverageInfoData

        clean_inst_id = self._validate_swap_inst_id(inst_id, "get_leverage_info()")
        clean_mgn_mode = self._validate_td_or_mgn_mode(mgn_mode, "mgn_mode")

        params: dict[str, str] = {
            "instId": clean_inst_id,
            "mgnMode": clean_mgn_mode,
        }
        payload = await self._request("GET", "/api/v5/account/leverage-info", params=params)
        return tuple(OkxLeverageInfoData.from_okx_dict(item) for item in payload["data"])

    # ==========================================================================
    # Endpoints POST Demo verrouillés (Lot B2.4.2 — Zéro branchement moteur)
    # ==========================================================================

    def _ensure_mutation_items_succeeded(
        self,
        data_list: list[Any],
        *,
        path: str,
    ) -> None:
        """
        Vérifie que `data` est non vide et qu'aucune entrée retournée par un endpoint POST OKX
        ne contient un sous-code d'échec (`sCode != '0'`).
        """
        if not data_list:
            raise OkxInvalidResponseError(f"Réponse OKX POST {path} vide (aucun élément dans 'data').")
        for item in data_list:
            if not isinstance(item, Mapping):
                raise OkxInvalidResponseError(f"Élément invalide dans 'data' sur POST {path}.")
            raw_s_code = item.get("sCode")
            if raw_s_code is not None:
                s_code = str(raw_s_code).strip()
                if s_code and s_code != "0":
                    s_msg = self._sanitize_text(item.get("sMsg", "Échec opération OKX"))
                    raise OkxApiError(
                        okx_code=s_code,
                        okx_msg=s_msg,
                        http_status=200,
                        s_code=s_code,
                        s_msg=s_msg,
                    )

    @staticmethod
    def _validate_and_format_algo_px(
        value: Decimal | str | int,
        field_name: str,
        *,
        allow_market_sentinel: bool,
    ) -> str:
        from execution.okx_sizing_adapter import format_okx_decimal
        from market.okx_instruments import parse_strict_decimal

        dec = parse_strict_decimal(value, field_name, error_cls=OkxConfigurationError)
        if allow_market_sentinel and dec == Decimal("-1"):
            return "-1"
        if dec <= Decimal("0"):
            raise OkxConfigurationError(
                f"Le prix '{field_name}' doit être strictement positif"
                + (" ou égal à '-1' (marché)" if allow_market_sentinel else "")
                + f" (reçu : {dec})."
            )
        return format_okx_decimal(dec)

    def _normalize_attach_algo_ords(
        self,
        attach_algo_ords: Sequence[Mapping[str, Any]],
        *,
        entry_cl_ord_id: str,
    ) -> list[dict[str, str]]:
        from execution.okx_sizing_adapter import validate_okx_client_id

        if isinstance(attach_algo_ords, (str, bytes, bytearray)) or not isinstance(attach_algo_ords, Sequence):
            raise OkxConfigurationError("'attach_algo_ords' doit être une séquence de dictionnaires.")
        normalized_list: list[dict[str, str]] = []
        seen_algo_ids: set[str] = set()

        for idx, raw_item in enumerate(attach_algo_ords):
            if not isinstance(raw_item, Mapping):
                raise OkxConfigurationError(
                    f"attach_algo_ords[{idx}] doit être un Mapping (reçu : {type(raw_item).__name__})."
                )
            _assert_no_floats_in_payload(raw_item, f"attach_algo_ords[{idx}]")
            out_item: dict[str, str] = {}

            algo_cl_id = raw_item.get("attachAlgoClOrdId")
            if algo_cl_id is not None and str(algo_cl_id).strip():
                valid_algo_id = validate_okx_client_id(
                    str(algo_cl_id).strip(),
                    field_name=f"attachAlgoOrds[{idx}].attachAlgoClOrdId",
                )
                if valid_algo_id == entry_cl_ord_id or valid_algo_id in seen_algo_ids:
                    raise OkxConfigurationError(
                        f"Collision d'identifiant client détectée dans attachAlgoOrds[{idx}] : '{valid_algo_id}'."
                    )
                seen_algo_ids.add(valid_algo_id)
                out_item["attachAlgoClOrdId"] = valid_algo_id

            has_tp = raw_item.get("tpTriggerPx") is not None and str(raw_item.get("tpTriggerPx")).strip() != ""
            has_sl = raw_item.get("slTriggerPx") is not None and str(raw_item.get("slTriggerPx")).strip() != ""
            if not has_tp and not has_sl:
                raise OkxConfigurationError(
                    f"attachAlgoOrds[{idx}] doit définir au moins 'tpTriggerPx' ou 'slTriggerPx'."
                )

            if has_tp:
                out_item["tpTriggerPx"] = self._validate_and_format_algo_px(
                    raw_item["tpTriggerPx"],
                    f"attachAlgoOrds[{idx}].tpTriggerPx",
                    allow_market_sentinel=False,
                )
                tp_ord_raw = raw_item.get("tpOrdPx", "-1")
                out_item["tpOrdPx"] = self._validate_and_format_algo_px(
                    tp_ord_raw,
                    f"attachAlgoOrds[{idx}].tpOrdPx",
                    allow_market_sentinel=True,
                )
                tp_px_type = str(raw_item.get("tpTriggerPxType", "last")).strip().lower()
                if tp_px_type not in ("last", "index", "mark"):
                    raise OkxConfigurationError(
                        f"tpTriggerPxType invalide dans attachAlgoOrds[{idx}] : {tp_px_type!r}"
                    )
                out_item["tpTriggerPxType"] = tp_px_type

            if has_sl:
                out_item["slTriggerPx"] = self._validate_and_format_algo_px(
                    raw_item["slTriggerPx"],
                    f"attachAlgoOrds[{idx}].slTriggerPx",
                    allow_market_sentinel=False,
                )
                sl_ord_raw = raw_item.get("slOrdPx", "-1")
                out_item["slOrdPx"] = self._validate_and_format_algo_px(
                    sl_ord_raw,
                    f"attachAlgoOrds[{idx}].slOrdPx",
                    allow_market_sentinel=True,
                )
                sl_px_type = str(raw_item.get("slTriggerPxType", "last")).strip().lower()
                if sl_px_type not in ("last", "index", "mark"):
                    raise OkxConfigurationError(
                        f"slTriggerPxType invalide dans attachAlgoOrds[{idx}] : {sl_px_type!r}"
                    )
                out_item["slTriggerPxType"] = sl_px_type

            normalized_list.append(out_item)

        return normalized_list

    def _lookup_cached_instrument_opt(self, inst_id: str) -> Any | None:
        from market.okx_instruments import OkxInstrumentNotFoundError

        try:
            return self._instrument_cache.get(inst_id, require_live=False)
        except OkxInstrumentNotFoundError:
            return None

    async def set_leverage(
        self,
        *,
        inst_id: str,
        lever: Decimal | str | int,
        mgn_mode: str,
        pos_side: str | None = None,
        instrument: Any | None = None,
        timestamp: str | None = None,
    ) -> Any:
        """
        Configure le levier d'un contrat SWAP sur le compte OKX Demo (`POST /api/v5/account/set-leverage`).
        - Rejette tout `float` ou levier `< 1`, et vérifie `lever <= instrument.lever` si l'instrument est fourni ou en cache.
        - En mode `isolated` + `long_short_mode`, `pos_side` (`'long'` ou `'short'`) doit être précisé.
        - En mode `net_mode` ou `cross`, `pos_side` doit être omis (`None`).
        """
        from execution.okx_sizing_adapter import format_okx_decimal
        from market.okx_instruments import (
            parse_strict_decimal,
            validate_instrument_leverage,
        )
        from market.okx_models import OkxSetLeverageResult

        clean_inst_id = self._validate_swap_inst_id(inst_id, "set_leverage()")
        clean_mgn_mode = self._validate_td_or_mgn_mode(mgn_mode, "mgn_mode")
        lever_dec = parse_strict_decimal(lever, "lever", error_cls=OkxConfigurationError)
        if lever_dec < Decimal("1"):
            raise OkxConfigurationError(
                f"Le levier OKX doit être supérieur ou égal à 1 (reçu : {lever_dec})."
            )

        ref_inst = instrument if instrument is not None else self._lookup_cached_instrument_opt(clean_inst_id)
        if ref_inst is not None and ref_inst.lever is not None:
            validate_instrument_leverage(ref_inst, lever_dec, require_lever_defined=True)

        body: dict[str, str] = {
            "instId": clean_inst_id,
            "lever": format_okx_decimal(lever_dec),
            "mgnMode": clean_mgn_mode,
        }
        if pos_side is not None and str(pos_side).strip():
            clean_pos_side = str(pos_side).strip().lower()
            if clean_pos_side not in ("long", "short"):
                raise OkxConfigurationError(
                    f"posSide invalide pour set_leverage() : {pos_side!r} ('long' ou 'short' attendu, ou None)."
                )
            body["posSide"] = clean_pos_side

        payload = await self._request_private_post(
            "/api/v5/account/set-leverage",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        if not data_list or not isinstance(data_list[0], Mapping):
            raise OkxInvalidResponseError("Réponse OKX /api/v5/account/set-leverage vide.")
        return OkxSetLeverageResult.from_okx_dict(data_list[0])

    async def place_order(
        self,
        *,
        td_mode: str,
        pos_side: str = "net",
        sizing: Any | None = None,
        inst_id: str | None = None,
        side: str | None = None,
        ord_type: str | None = None,
        sz: Decimal | str | int | None = None,
        px: Decimal | str | int | None = None,
        cl_ord_id: str | None = None,
        attach_algo_ords: Sequence[Mapping[str, Any]] | None = None,
        reduce_only: bool = False,
        timestamp: str | None = None,
    ) -> Any:
        """
        Soumet un ordre sur OKX Demo (`POST /api/v5/trade/order`) avec verrous stricts :
        - **Interdiction de contourner `OkxRiskSizingAdapter`** : tout ordre d'ouverture (`reduce_only=False`)
          exige obligatoirement une instance `sizing: OkxSizingResult` produite par `OkxRiskSizingAdapter`,
          et tout paramètre explicite éventuellement fourni (`inst_id`, `side`, `ord_type`, `sz`, `px`, `cl_ord_id`)
          doit correspondre exactement à `sizing`.
        - Un ordre de clôture pure (`reduce_only=True`) peut fournir directement ses paramètres en `Decimal`
          (zéro `float` toléré) avec validation stricte de `clOrdId`.
        """
        from execution.okx_sizing_adapter import (
            OkxSizingResult,
            format_okx_decimal,
            validate_okx_client_id,
        )
        from market.okx_instruments import parse_positive_decimal
        from market.okx_models import OkxOrderMutationResult

        if type(reduce_only) is not bool:
            raise OkxConfigurationError("Le paramètre 'reduce_only' doit être un booléen.")

        clean_td_mode = self._validate_td_or_mgn_mode(td_mode, "td_mode")

        if not isinstance(pos_side, str) or not pos_side.strip():
            raise OkxConfigurationError("Le paramètre 'pos_side' est obligatoire ('net', 'long' ou 'short').")
        clean_pos_side = pos_side.strip().lower()
        if clean_pos_side not in ("net", "long", "short"):
            raise OkxConfigurationError(
                f"posSide OKX invalide : {pos_side!r} ('net', 'long' ou 'short' attendu)."
            )

        # Rejet immédiat de tout float éventuellement passé en argument
        for num_name, num_val in (("sz", sz), ("px", px)):
            if isinstance(num_val, float):
                raise OkxConfigurationError(
                    f"Type 'float' interdit pour '{num_name}' dans place_order() : Decimal, str ou int requis."
                )

        if not reduce_only:
            if not isinstance(sizing, OkxSizingResult):
                raise OkxConfigurationError(
                    "SÉCURITÉ RISQUE : Contournement de OkxRiskSizingAdapter interdit — "
                    "tout ordre d'ouverture (reduce_only=False) doit fournir 'sizing: OkxSizingResult'."
                )

        if sizing is not None:
            if not isinstance(sizing, OkxSizingResult):
                raise OkxConfigurationError(
                    f"'sizing' doit être une instance de OkxSizingResult (reçu : {type(sizing).__name__})."
                )
            expected_inst_id = sizing.inst_id
            expected_side = "buy" if sizing.side.value.upper() == "BUY" else "sell"
            expected_ord_type = sizing.order_type.value.lower()
            expected_sz_dec = sizing.contracts
            expected_sz_str = sizing.contracts_str
            expected_px_dec = sizing.normalized_entry_price if expected_ord_type == "limit" else None
            expected_px_str = sizing.entry_price_str if expected_ord_type == "limit" else None
            expected_cl_ord_id = validate_okx_client_id(sizing.cl_ord_id, field_name="sizing.cl_ord_id")

            if inst_id is not None and self._validate_swap_inst_id(inst_id, "place_order()") != expected_inst_id:
                raise OkxConfigurationError("Incohérence entre 'inst_id' et 'sizing.inst_id'.")
            if side is not None and side.strip().lower() != expected_side:
                raise OkxConfigurationError("Incohérence entre 'side' et 'sizing.side'.")
            if ord_type is not None and ord_type.strip().lower() != expected_ord_type:
                raise OkxConfigurationError("Incohérence entre 'ord_type' et 'sizing.order_type'.")
            if sz is not None:
                passed_sz = parse_positive_decimal(sz, "sz", error_cls=OkxConfigurationError)
                if passed_sz != expected_sz_dec:
                    raise OkxConfigurationError(
                        f"Contournement interdit : sz ({passed_sz}) diffère de sizing.contracts ({expected_sz_dec})."
                    )
            if px is not None:
                if expected_px_dec is None:
                    raise OkxConfigurationError("Aucun prix 'px' ne doit être fourni pour un ordre MARKET.")
                passed_px = parse_positive_decimal(px, "px", error_cls=OkxConfigurationError)
                if passed_px != expected_px_dec:
                    raise OkxConfigurationError(
                        f"Contournement interdit : px ({passed_px}) diffère de sizing.normalized_entry_price ({expected_px_dec})."
                    )
            if cl_ord_id is not None and cl_ord_id.strip() != expected_cl_ord_id:
                raise OkxConfigurationError("Incohérence entre 'cl_ord_id' et 'sizing.cl_ord_id'.")

            resolved_inst_id = expected_inst_id
            resolved_side = expected_side
            resolved_ord_type = expected_ord_type
            resolved_sz_str = expected_sz_str
            resolved_px_str = expected_px_str
            resolved_cl_ord_id = expected_cl_ord_id

            if attach_algo_ords is None and not reduce_only:
                default_algo = [
                    {
                        "attachAlgoClOrdId": validate_okx_client_id(
                            sizing.attach_algo_cl_ord_id,
                            field_name="sizing.attach_algo_cl_ord_id",
                        ),
                        "tpTriggerPx": sizing.take_profit_str,
                        "tpOrdPx": "-1",
                        "tpTriggerPxType": "last",
                        "slTriggerPx": sizing.stop_loss_str,
                        "slOrdPx": "-1",
                        "slTriggerPxType": "last",
                    }
                ]
                resolved_attach_algos = self._normalize_attach_algo_ords(
                    default_algo,
                    entry_cl_ord_id=resolved_cl_ord_id,
                )
            elif attach_algo_ords is not None:
                resolved_attach_algos = self._normalize_attach_algo_ords(
                    attach_algo_ords,
                    entry_cl_ord_id=resolved_cl_ord_id,
                )
            else:
                resolved_attach_algos = []
        else:
            # Cas exclusivement réservé à reduce_only=True (clôture de position existante)
            resolved_inst_id = self._validate_swap_inst_id(inst_id or "", "place_order(reduce_only=True)")
            if not isinstance(side, str) or side.strip().lower() not in ("buy", "sell"):
                raise OkxConfigurationError("Paramètre 'side' invalide ('buy' ou 'sell' attendu).")
            resolved_side = side.strip().lower()

            if not isinstance(ord_type, str) or ord_type.strip().lower() not in (
                "limit",
                "market",
                "post_only",
                "fok",
                "ioc",
            ):
                raise OkxConfigurationError(
                    f"Paramètre 'ord_type' invalide : {ord_type!r} ('limit', 'market', 'post_only', 'fok', 'ioc')."
                )
            resolved_ord_type = ord_type.strip().lower()

            if sz is None:
                raise OkxConfigurationError("Paramètre 'sz' obligatoire pour place_order(reduce_only=True).")
            sz_dec = parse_positive_decimal(sz, "sz", error_cls=OkxConfigurationError)
            resolved_sz_str = format_okx_decimal(sz_dec)

            if resolved_ord_type in ("limit", "post_only", "fok", "ioc"):
                if px is None:
                    raise OkxConfigurationError(
                        f"Le prix 'px' est obligatoire pour un ordre OKX de type '{resolved_ord_type}'."
                    )
                px_dec = parse_positive_decimal(px, "px", error_cls=OkxConfigurationError)
                resolved_px_str = format_okx_decimal(px_dec)
            else:
                if px is not None:
                    raise OkxConfigurationError("Aucun prix 'px' ne doit être fourni pour un ordre 'market'.")
                resolved_px_str = None

            if cl_ord_id is None:
                raise OkxConfigurationError("Le paramètre 'cl_ord_id' est obligatoire pour place_order().")
            resolved_cl_ord_id = validate_okx_client_id(cl_ord_id, field_name="clOrdId")
            resolved_attach_algos = (
                self._normalize_attach_algo_ords(attach_algo_ords, entry_cl_ord_id=resolved_cl_ord_id)
                if attach_algo_ords is not None
                else []
            )

        # Validation croisée supplémentaire contre les métadonnées de l'instrument si présentes en cache
        cached_inst = self._lookup_cached_instrument_opt(resolved_inst_id)
        if cached_inst is not None:
            from market.okx_instruments import (
                OkxOrderSizingType,
                validate_contract_quantity,
                validate_max_size,
                validate_price,
            )

            validate_contract_quantity(cached_inst, resolved_sz_str, require_live=True)
            if cached_inst.max_lmt_sz is not None or cached_inst.max_mkt_sz is not None:
                sizing_ord_type = (
                    OkxOrderSizingType.MARKET if resolved_ord_type == "market" else OkxOrderSizingType.LIMIT
                )
                validate_max_size(
                    cached_inst,
                    resolved_sz_str,
                    order_type=sizing_ord_type,
                    require_limit_defined=False,
                )
            if resolved_px_str is not None:
                validate_price(cached_inst, resolved_px_str, require_tick_aligned=True, require_live=True)
            for algo_entry in resolved_attach_algos:
                if "tpTriggerPx" in algo_entry:
                    validate_price(
                        cached_inst,
                        algo_entry["tpTriggerPx"],
                        require_tick_aligned=True,
                        require_live=True,
                    )
                if "slTriggerPx" in algo_entry:
                    validate_price(
                        cached_inst,
                        algo_entry["slTriggerPx"],
                        require_tick_aligned=True,
                        require_live=True,
                    )

        body: dict[str, Any] = {
            "instId": resolved_inst_id,
            "tdMode": clean_td_mode,
            "side": resolved_side,
            "posSide": clean_pos_side,
            "ordType": resolved_ord_type,
            "sz": resolved_sz_str,
            "clOrdId": resolved_cl_ord_id,
        }
        if resolved_px_str is not None:
            body["px"] = resolved_px_str
        if reduce_only:
            body["reduceOnly"] = True
        if resolved_attach_algos:
            body["attachAlgoOrds"] = resolved_attach_algos

        payload = await self._request_private_post(
            "/api/v5/trade/order",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/order")
        return OkxOrderMutationResult.from_okx_dict(data_list[0])

    async def cancel_order(
        self,
        *,
        inst_id: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
        timestamp: str | None = None,
    ) -> Any:
        """
        Annule un ordre ouvert sur OKX Demo (`POST /api/v5/trade/cancel-order`).
        Exige `inst_id` et au moins l'un de `ord_id` ou `cl_ord_id`.
        """
        from execution.okx_sizing_adapter import validate_okx_client_id
        from market.okx_models import OkxOrderMutationResult

        clean_inst_id = self._validate_swap_inst_id(inst_id, "cancel_order()")
        clean_ord_id = ord_id.strip() if isinstance(ord_id, str) and ord_id.strip() else None
        clean_cl_ord_id = (
            validate_okx_client_id(cl_ord_id.strip(), field_name="clOrdId")
            if isinstance(cl_ord_id, str) and cl_ord_id.strip()
            else None
        )
        if clean_ord_id is None and clean_cl_ord_id is None:
            raise OkxConfigurationError(
                "Au moins l'un de 'ord_id' ou 'cl_ord_id' est obligatoire pour cancel_order()."
            )

        body: dict[str, str] = {"instId": clean_inst_id}
        if clean_ord_id is not None:
            body["ordId"] = clean_ord_id
        if clean_cl_ord_id is not None:
            body["clOrdId"] = clean_cl_ord_id

        payload = await self._request_private_post(
            "/api/v5/trade/cancel-order",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/cancel-order")
        return OkxOrderMutationResult.from_okx_dict(data_list[0])

    async def amend_algo_orders(
        self,
        *,
        inst_id: str,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
        req_id: str | None = None,
        cxl_on_fail: bool | None = None,
        new_sz: Decimal | str | int | None = None,
        new_tp_trigger_px: Decimal | str | int | None = None,
        new_tp_ord_px: Decimal | str | int | None = None,
        new_tp_trigger_px_type: str | None = None,
        new_sl_trigger_px: Decimal | str | int | None = None,
        new_sl_ord_px: Decimal | str | int | None = None,
        new_sl_trigger_px_type: str | None = None,
        timestamp: str | None = None,
    ) -> Any:
        """
        Modifie un ordre Algo SL/TP actif sur OKX Demo (`POST /api/v5/trade/amend-algos`).
        Aucun `float` n'est accepté pour les prix ou tailles modifiés.
        """
        from execution.okx_sizing_adapter import format_okx_decimal, validate_okx_client_id
        from market.okx_instruments import parse_positive_decimal
        from market.okx_models import OkxAlgoOrderMutationResult

        clean_inst_id = self._validate_swap_inst_id(inst_id, "amend_algo_orders()")
        clean_algo_id = algo_id.strip() if isinstance(algo_id, str) and algo_id.strip() else None
        clean_algo_cl_id = (
            validate_okx_client_id(algo_cl_ord_id.strip(), field_name="algoClOrdId")
            if isinstance(algo_cl_ord_id, str) and algo_cl_ord_id.strip()
            else None
        )
        if clean_algo_id is None and clean_algo_cl_id is None:
            raise OkxConfigurationError(
                "Au moins l'un de 'algo_id' ou 'algo_cl_ord_id' est obligatoire pour amend_algo_orders()."
            )

        body: dict[str, Any] = {"instId": clean_inst_id}
        if clean_algo_id is not None:
            body["algoId"] = clean_algo_id
        if clean_algo_cl_id is not None:
            body["algoClOrdId"] = clean_algo_cl_id
        if req_id is not None and req_id.strip():
            body["reqId"] = validate_okx_client_id(req_id.strip(), field_name="reqId")
        if cxl_on_fail is not None:
            if type(cxl_on_fail) is not bool:
                raise OkxConfigurationError("'cxl_on_fail' doit être un booléen.")
            body["cxlOnFail"] = cxl_on_fail

        amended_any = False
        if new_sz is not None:
            sz_dec = parse_positive_decimal(new_sz, "new_sz", error_cls=OkxConfigurationError)
            body["newSz"] = format_okx_decimal(sz_dec)
            amended_any = True

        if new_tp_trigger_px is not None:
            body["newTpTriggerPx"] = self._validate_and_format_algo_px(
                new_tp_trigger_px,
                "new_tp_trigger_px",
                allow_market_sentinel=False,
            )
            amended_any = True
        if new_tp_ord_px is not None:
            body["newTpOrdPx"] = self._validate_and_format_algo_px(
                new_tp_ord_px,
                "new_tp_ord_px",
                allow_market_sentinel=True,
            )
            amended_any = True
        if new_tp_trigger_px_type is not None and new_tp_trigger_px_type.strip():
            tp_type = new_tp_trigger_px_type.strip().lower()
            if tp_type not in ("last", "index", "mark"):
                raise OkxConfigurationError(f"newTpTriggerPxType invalide : {new_tp_trigger_px_type!r}")
            body["newTpTriggerPxType"] = tp_type

        if new_sl_trigger_px is not None:
            body["newSlTriggerPx"] = self._validate_and_format_algo_px(
                new_sl_trigger_px,
                "new_sl_trigger_px",
                allow_market_sentinel=False,
            )
            amended_any = True
        if new_sl_ord_px is not None:
            body["newSlOrdPx"] = self._validate_and_format_algo_px(
                new_sl_ord_px,
                "new_sl_ord_px",
                allow_market_sentinel=True,
            )
            amended_any = True
        if new_sl_trigger_px_type is not None and new_sl_trigger_px_type.strip():
            sl_type = new_sl_trigger_px_type.strip().lower()
            if sl_type not in ("last", "index", "mark"):
                raise OkxConfigurationError(f"newSlTriggerPxType invalide : {new_sl_trigger_px_type!r}")
            body["newSlTriggerPxType"] = sl_type

        if not amended_any:
            raise OkxConfigurationError(
                "amend_algo_orders() exige au moins un champ modifié (new_sz, new_tp_*, new_sl_*)."
            )

        cached_inst = self._lookup_cached_instrument_opt(clean_inst_id)
        if cached_inst is not None:
            from market.okx_instruments import validate_contract_quantity, validate_price

            if "newSz" in body:
                validate_contract_quantity(cached_inst, body["newSz"], require_live=True)
            if "newTpTriggerPx" in body:
                validate_price(cached_inst, body["newTpTriggerPx"], require_tick_aligned=True, require_live=True)
            if "newSlTriggerPx" in body:
                validate_price(cached_inst, body["newSlTriggerPx"], require_tick_aligned=True, require_live=True)
            if "newTpOrdPx" in body and body["newTpOrdPx"] != "-1":
                validate_price(cached_inst, body["newTpOrdPx"], require_tick_aligned=True, require_live=True)
            if "newSlOrdPx" in body and body["newSlOrdPx"] != "-1":
                validate_price(cached_inst, body["newSlOrdPx"], require_tick_aligned=True, require_live=True)

        payload = await self._request_private_post(
            "/api/v5/trade/amend-algos",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/amend-algos")
        return OkxAlgoOrderMutationResult.from_okx_dict(data_list[0])

    async def cancel_algo_orders(
        self,
        *,
        orders: Sequence[Mapping[str, str]] | None = None,
        inst_id: str | None = None,
        algo_id: str | None = None,
        timestamp: str | None = None,
    ) -> tuple[Any, ...]:
        """
        Annule un ou plusieurs ordres Algo actifs sur OKX Demo (`POST /api/v5/trade/cancel-algos`).
        Sur OKX V5, le body JSON est une liste d'objets `[{"algoId": "...", "instId": "..."}]`.
        Peut être appelé soit avec `(inst_id=..., algo_id=...)`, soit avec `orders=[{"instId": ..., "algoId": ...}]`.
        """
        from market.okx_models import OkxAlgoOrderMutationResult

        items: list[dict[str, str]] = []
        if orders is not None:
            if isinstance(orders, (str, bytes, bytearray)) or not isinstance(orders, Sequence) or len(orders) == 0:
                raise OkxConfigurationError("'orders' doit être une séquence non vide d'objets {instId, algoId}.")
            for idx, entry in enumerate(orders):
                if not isinstance(entry, Mapping):
                    raise OkxConfigurationError(f"orders[{idx}] doit être un Mapping.")
                c_inst = self._validate_swap_inst_id(str(entry.get("instId", "")), f"cancel_algo_orders[{idx}]")
                c_algo = str(entry.get("algoId", "")).strip()
                if not c_algo:
                    raise OkxConfigurationError(f"algoId manquant dans cancel_algo_orders[{idx}].")
                items.append({"algoId": c_algo, "instId": c_inst})
        else:
            c_inst = self._validate_swap_inst_id(inst_id or "", "cancel_algo_orders()")
            c_algo = algo_id.strip() if isinstance(algo_id, str) and algo_id.strip() else ""
            if not c_algo:
                raise OkxConfigurationError("'algo_id' est obligatoire pour cancel_algo_orders().")
            items.append({"algoId": c_algo, "instId": c_inst})

        payload = await self._request_private_post(
            "/api/v5/trade/cancel-algos",
            json_body=items,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/cancel-algos")
        return tuple(OkxAlgoOrderMutationResult.from_okx_dict(item) for item in data_list)

    async def amend_order(
        self,
        *,
        inst_id: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
        req_id: str | None = None,
        cxl_on_fail: bool | None = None,
        new_sz: Decimal | str | int | None = None,
        new_px: Decimal | str | int | None = None,
        timestamp: str | None = None,
    ) -> Any:
        """
        Modifie un ordre régulier ouvert sur OKX Demo (`POST /api/v5/trade/amend-order`).
        Rejette tout `float` financier et vérifie `lotSz`/`minSz`/`tickSz` si l'instrument est en cache.
        """
        from execution.okx_sizing_adapter import format_okx_decimal, validate_okx_client_id
        from market.okx_instruments import parse_positive_decimal
        from market.okx_models import OkxOrderMutationResult

        for num_name, num_val in (("new_sz", new_sz), ("new_px", new_px)):
            if isinstance(num_val, float):
                raise OkxConfigurationError(
                    f"Type 'float' interdit pour '{num_name}' dans amend_order() : Decimal, str ou int requis."
                )

        clean_inst_id = self._validate_swap_inst_id(inst_id, "amend_order()")
        clean_ord_id = ord_id.strip() if isinstance(ord_id, str) and ord_id.strip() else None
        clean_cl_ord_id = (
            validate_okx_client_id(cl_ord_id.strip(), field_name="clOrdId")
            if isinstance(cl_ord_id, str) and cl_ord_id.strip()
            else None
        )
        if clean_ord_id is None and clean_cl_ord_id is None:
            raise OkxConfigurationError(
                "Au moins l'un de 'ord_id' ou 'cl_ord_id' est obligatoire pour amend_order()."
            )

        body: dict[str, Any] = {"instId": clean_inst_id}
        if clean_ord_id is not None:
            body["ordId"] = clean_ord_id
        if clean_cl_ord_id is not None:
            body["clOrdId"] = clean_cl_ord_id
        if req_id is not None and req_id.strip():
            body["reqId"] = validate_okx_client_id(req_id.strip(), field_name="reqId")
        if cxl_on_fail is not None:
            if type(cxl_on_fail) is not bool:
                raise OkxConfigurationError("'cxl_on_fail' doit être un booléen.")
            body["cxlOnFail"] = cxl_on_fail

        amended_any = False
        if new_sz is not None:
            sz_dec = parse_positive_decimal(new_sz, "new_sz", error_cls=OkxConfigurationError)
            body["newSz"] = format_okx_decimal(sz_dec)
            amended_any = True
        if new_px is not None:
            px_dec = parse_positive_decimal(new_px, "new_px", error_cls=OkxConfigurationError)
            body["newPx"] = format_okx_decimal(px_dec)
            amended_any = True

        if not amended_any:
            raise OkxConfigurationError(
                "amend_order() exige au moins l'un de 'new_sz' ou 'new_px'."
            )

        cached_inst = self._lookup_cached_instrument_opt(clean_inst_id)
        if cached_inst is not None:
            from market.okx_instruments import validate_contract_quantity, validate_price

            if "newSz" in body:
                validate_contract_quantity(cached_inst, body["newSz"], require_live=True)
            if "newPx" in body:
                validate_price(cached_inst, body["newPx"], require_tick_aligned=True, require_live=True)

        payload = await self._request_private_post(
            "/api/v5/trade/amend-order",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/amend-order")
        return OkxOrderMutationResult.from_okx_dict(data_list[0])

    async def place_algo_order(
        self,
        *,
        inst_id: str,
        td_mode: str,
        side: str,
        ord_type: str = "oco",
        pos_side: str = "net",
        sz: Decimal | str | int | None = None,
        close_fraction: Decimal | str | int | None = None,
        algo_cl_ord_id: str | None = None,
        tp_trigger_px: Decimal | str | int | None = None,
        tp_ord_px: Decimal | str | int = "-1",
        tp_trigger_px_type: str = "last",
        sl_trigger_px: Decimal | str | int | None = None,
        sl_ord_px: Decimal | str | int = "-1",
        sl_trigger_px_type: str = "last",
        reduce_only: bool = True,
        timestamp: str | None = None,
    ) -> Any:
        """
        Place un ordre conditionnel / OCO SL-TP de protection sur OKX Demo (`POST /api/v5/trade/order-algo`).
        Strictement réservé à la protection d'une position (`reduce_only=True` par défaut, zéro `float`).
        """
        from execution.okx_sizing_adapter import format_okx_decimal, validate_okx_client_id
        from market.okx_instruments import parse_positive_decimal
        from market.okx_models import OkxAlgoOrderMutationResult

        if type(reduce_only) is not bool or not reduce_only:
            raise OkxConfigurationError(
                "SÉCURITÉ RISQUE : place_algo_order() n'est autorisé qu'en protection reduce_only=True."
            )

        clean_inst_id = self._validate_swap_inst_id(inst_id, "place_algo_order()")
        clean_td_mode = self._validate_td_or_mgn_mode(td_mode, "td_mode")
        if not isinstance(side, str) or side.strip().lower() not in ("buy", "sell"):
            raise OkxConfigurationError("Paramètre 'side' invalide pour place_algo_order() ('buy' ou 'sell').")
        clean_side = side.strip().lower()

        if not isinstance(pos_side, str) or pos_side.strip().lower() not in ("net", "long", "short"):
            raise OkxConfigurationError("Paramètre 'pos_side' invalide ('net', 'long' ou 'short').")
        clean_pos_side = pos_side.strip().lower()

        clean_ord_type = self._validate_algo_ord_type(ord_type)
        if clean_ord_type not in ("conditional", "oco"):
            raise OkxConfigurationError(
                f"place_algo_order() supporte uniquement 'conditional' ou 'oco' (reçu : {clean_ord_type!r})."
            )

        if tp_trigger_px is None and sl_trigger_px is None:
            raise OkxConfigurationError(
                "place_algo_order() exige au moins un déclencheur parmi 'tp_trigger_px' ou 'sl_trigger_px'."
            )
        if sz is None and close_fraction is None:
            raise OkxConfigurationError(
                "place_algo_order() exige soit 'sz' (contrats), soit 'close_fraction' (ex: '1')."
            )
        if sz is not None and close_fraction is not None:
            raise OkxConfigurationError(
                "place_algo_order() n'accepte pas simultanément 'sz' et 'close_fraction'."
            )

        body: dict[str, Any] = {
            "instId": clean_inst_id,
            "tdMode": clean_td_mode,
            "side": clean_side,
            "posSide": clean_pos_side,
            "ordType": clean_ord_type,
            "reduceOnly": True,
        }
        if algo_cl_ord_id is not None and algo_cl_ord_id.strip():
            body["algoClOrdId"] = validate_okx_client_id(algo_cl_ord_id.strip(), field_name="algoClOrdId")
        if sz is not None:
            sz_dec = parse_positive_decimal(sz, "sz", error_cls=OkxConfigurationError)
            body["sz"] = format_okx_decimal(sz_dec)
        if close_fraction is not None:
            cf_dec = parse_positive_decimal(close_fraction, "close_fraction", error_cls=OkxConfigurationError)
            if cf_dec > Decimal("1"):
                raise OkxConfigurationError("'close_fraction' ne peut pas dépasser 1.")
            body["closeFraction"] = format_okx_decimal(cf_dec)

        if tp_trigger_px is not None:
            body["tpTriggerPx"] = self._validate_and_format_algo_px(
                tp_trigger_px, "tp_trigger_px", allow_market_sentinel=False
            )
            body["tpOrdPx"] = self._validate_and_format_algo_px(
                tp_ord_px, "tp_ord_px", allow_market_sentinel=True
            )
            tp_type = tp_trigger_px_type.strip().lower()
            if tp_type not in ("last", "index", "mark"):
                raise OkxConfigurationError(f"tpTriggerPxType invalide : {tp_trigger_px_type!r}")
            body["tpTriggerPxType"] = tp_type

        if sl_trigger_px is not None:
            body["slTriggerPx"] = self._validate_and_format_algo_px(
                sl_trigger_px, "sl_trigger_px", allow_market_sentinel=False
            )
            body["slOrdPx"] = self._validate_and_format_algo_px(
                sl_ord_px, "sl_ord_px", allow_market_sentinel=True
            )
            sl_type = sl_trigger_px_type.strip().lower()
            if sl_type not in ("last", "index", "mark"):
                raise OkxConfigurationError(f"slTriggerPxType invalide : {sl_trigger_px_type!r}")
            body["slTriggerPxType"] = sl_type

        cached_inst = self._lookup_cached_instrument_opt(clean_inst_id)
        if cached_inst is not None:
            from market.okx_instruments import validate_contract_quantity, validate_price

            if "sz" in body:
                validate_contract_quantity(cached_inst, body["sz"], require_live=True)
            if "tpTriggerPx" in body:
                validate_price(cached_inst, body["tpTriggerPx"], require_tick_aligned=True, require_live=True)
            if "slTriggerPx" in body:
                validate_price(cached_inst, body["slTriggerPx"], require_tick_aligned=True, require_live=True)

        payload = await self._request_private_post(
            "/api/v5/trade/order-algo",
            json_body=body,
            timestamp=timestamp,
        )
        data_list = payload["data"]
        self._ensure_mutation_items_succeeded(data_list, path="/api/v5/trade/order-algo")
        return OkxAlgoOrderMutationResult.from_okx_dict(data_list[0])
