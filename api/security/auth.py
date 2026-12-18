"""
api/security/auth.py

Authentification opérateur unique et sécurité centralisée (Lot E6.1).
- Gestion centralisée des paramètres de sécurité (`ApiSecuritySettings`).
- Authentification par clé API opérateur (`X-API-Key`, comparaison en temps constant `hmac.compare_digest`).
- Tokens Bearer stateless signés HMAC-SHA256 (`<payload_b64url>.<sig_b64url>`) avec expiration stricte (`exp`).
- Interdiction absolue d'accepter une clé API ou un token dans une URL (query string).
- Protection contre les fuites de secrets (`sanitize_sensitive_text` / `sanitize_payload`).
"""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
import re
from typing import Any, Mapping
import uuid

from config import settings as app_settings

FORBIDDEN_QUERY_CREDENTIAL_PARAMS: frozenset[str] = frozenset(
    {
        "api_key",
        "apikey",
        "api-key",
        "x-api-key",
        "x_api_key",
        "api_secret",
        "apisecret",
        "api-secret",
        "token",
        "access_token",
        "access-token",
        "session_token",
        "jwt",
        "bearer",
        "authorization",
        "auth",
        "secret",
        "password",
        "key",
    }
)

_KEY_VALUE_SECRET_RE = re.compile(
    r"(?i)\b(api[_-]?key|apikey|secret|secret[_-]?key|passphrase|token|access[_-]?token|password|authorization|okx[_-]?api[_-]?key|okx[_-]?secret[_-]?key|okx[_-]?passphrase|supabase[_-]?key|supabase[_-]?publishable[_-]?key|supabase[_-]?secret[_-]?key|supabase[_-]?anon[_-]?key|supabase[_-]?service[_-]?role[_-]?key|database[_-]?url|telegram[_-]?bot[_-]?token)\b"
    r"(\s*[:=]\s*['\"]?)([^\s'\"&,;]+)"
)
_BEARER_TOKEN_RE = re.compile(r"(?i)\b(Bearer)\s+([A-Za-z0-9\-._~+/]+=*)")
_TELEGRAM_BOT_URL_RE = re.compile(r"bot\d{6,15}:[A-Za-z0-9_-]{20,}")


class SecurityError(Exception):
    """Base exception for API security errors."""

    def __init__(self, code: str, message: str, status_code: int = 401) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


class AuthNotConfiguredError(SecurityError):
    """Raised when FASTAPI_OPERATOR_API_KEY is not configured (fail-closed 503)."""

    def __init__(self, message: str = "L'authentification API n'est pas configurée sur le serveur.") -> None:
        super().__init__(code="AUTH_NOT_CONFIGURED", message=message, status_code=503)


class ForbiddenUrlCredentialError(SecurityError):
    """Raised when a client attempts to pass an API key or token in the URL query string."""

    def __init__(
        self,
        param_name: str,
        message: str = "Les clés API et tokens sont strictement interdits dans l'URL.",
    ) -> None:
        super().__init__(
            code="URL_CREDENTIALS_FORBIDDEN",
            message=f"{message} (paramètre rejeté : '{param_name}')",
            status_code=403,
        )
        self.param_name = param_name


class InvalidCredentialsError(SecurityError):
    """Raised when an API key or Bearer token is missing or invalid."""

    def __init__(self, message: str = "Identifiants invalides ou manquants.") -> None:
        super().__init__(code="UNAUTHORIZED", message=message, status_code=401)


class ExpiredTokenError(SecurityError):
    """Raised when a signed Bearer token has expired."""

    def __init__(self, message: str = "Le jeton d'authentification a expiré.") -> None:
        super().__init__(code="TOKEN_EXPIRED", message=message, status_code=401)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * ((4 - (len(encoded) % 4)) % 4)
    return base64.urlsafe_b64decode((encoded + padding).encode("ascii"))


@dataclass(frozen=True)
class VerifiedSession:
    operator: str
    auth_method: str  # "api_key" | "bearer_token"
    issued_at: datetime | None = None
    expires_at: datetime | None = None
    token_id: str | None = None


@dataclass(frozen=True)
class IssuedToken:
    access_token: str
    token_type: str
    expires_in: int
    expires_at: datetime
    issued_at: datetime
    token_id: str


@dataclass(frozen=True)
class ApiSecuritySettings:
    """
    Configuration centralisée et immuable des paramètres de sécurité FastAPI.
    Aucun secret n'est codé en dur ; tout provient de l'environnement ou d'une injection explicite en test.
    """

    operator_api_key: str = ""
    token_secret: str = ""
    token_ttl_sec: int = 28800
    cors_origins: tuple[str, ...] = ("http://localhost:5173", "http://127.0.0.1:5173")
    auth_rate_limit_max: int = 5
    auth_rate_limit_window_sec: float = 60.0
    api_rate_limit_max: int = 120
    api_rate_limit_window_sec: float = 60.0
    read_timeout_sec: float = 8.0
    max_concurrent_io_reads: int = 4
    known_sensitive_values: tuple[str, ...] = field(default_factory=tuple, repr=False)

    @classmethod
    def from_env(cls) -> ApiSecuritySettings:
        op_key = os.environ.get("FASTAPI_OPERATOR_API_KEY", app_settings.FASTAPI_OPERATOR_API_KEY).strip()
        tok_secret = os.environ.get("FASTAPI_TOKEN_SECRET", app_settings.FASTAPI_TOKEN_SECRET).strip()
        ttl = int(os.environ.get("FASTAPI_TOKEN_TTL_SEC", str(app_settings.FASTAPI_TOKEN_TTL_SEC)))
        raw_cors = os.environ.get("FASTAPI_CORS_ORIGINS")
        if raw_cors is not None:
            cors = tuple(o.strip() for o in raw_cors.split(",") if o.strip())
        else:
            cors = app_settings.FASTAPI_CORS_ORIGINS

        sensitive = cls._collect_environment_secrets(op_key, tok_secret)
        return cls(
            operator_api_key=op_key,
            token_secret=tok_secret,
            token_ttl_sec=max(1, ttl),
            cors_origins=cors,
            auth_rate_limit_max=max(1, int(app_settings.FASTAPI_AUTH_RATE_LIMIT_MAX)),
            auth_rate_limit_window_sec=max(1.0, float(app_settings.FASTAPI_AUTH_RATE_LIMIT_WINDOW_SEC)),
            api_rate_limit_max=max(1, int(app_settings.FASTAPI_API_RATE_LIMIT_MAX)),
            api_rate_limit_window_sec=max(1.0, float(app_settings.FASTAPI_API_RATE_LIMIT_WINDOW_SEC)),
            read_timeout_sec=max(0.1, float(app_settings.FASTAPI_READ_TIMEOUT_SEC)),
            max_concurrent_io_reads=max(1, int(app_settings.FASTAPI_MAX_CONCURRENT_IO_READS)),
            known_sensitive_values=sensitive,
        )

    @staticmethod
    def _collect_environment_secrets(*extra_secrets: str) -> tuple[str, ...]:
        candidates = [
            getattr(app_settings, "OKX_API_KEY", ""),
            getattr(app_settings, "OKX_SECRET_KEY", ""),
            getattr(app_settings, "OKX_PASSPHRASE", ""),
            getattr(app_settings, "OKX_DEMO_API_KEY", ""),
            getattr(app_settings, "OKX_DEMO_API_SECRET", ""),
            getattr(app_settings, "OKX_DEMO_PASSPHRASE", ""),
            getattr(app_settings, "BYBIT_DEMO_API_KEY", ""),
            getattr(app_settings, "BYBIT_DEMO_API_SECRET", ""),
            getattr(app_settings, "BYBIT_LIVE_API_KEY", ""),
            getattr(app_settings, "BYBIT_LIVE_API_SECRET", ""),
            getattr(app_settings, "SUPABASE_KEY", ""),
            getattr(app_settings, "SUPABASE_PUBLISHABLE_KEY", ""),
            getattr(app_settings, "SUPABASE_SECRET_KEY", ""),
            getattr(app_settings, "DATABASE_URL", ""),
            getattr(app_settings, "TELEGRAM_BOT_TOKEN", ""),
            getattr(app_settings, "FASTAPI_OPERATOR_API_KEY", ""),
            getattr(app_settings, "FASTAPI_TOKEN_SECRET", ""),
            os.environ.get("OKX_API_KEY", ""),
            os.environ.get("OKX_SECRET_KEY", ""),
            os.environ.get("OKX_PASSPHRASE", ""),
            os.environ.get("OKX_DEMO_API_KEY", ""),
            os.environ.get("OKX_DEMO_API_SECRET", ""),
            os.environ.get("OKX_DEMO_PASSPHRASE", ""),
            os.environ.get("BYBIT_DEMO_API_KEY", ""),
            os.environ.get("BYBIT_DEMO_API_SECRET", ""),
            os.environ.get("BYBIT_LIVE_API_KEY", ""),
            os.environ.get("BYBIT_LIVE_API_SECRET", ""),
            os.environ.get("SUPABASE_KEY", ""),
            os.environ.get("SUPABASE_PUBLISHABLE_KEY", ""),
            os.environ.get("SUPABASE_SECRET_KEY", ""),
            os.environ.get("SUPABASE_ANON_KEY", ""),
            os.environ.get("SUPABASE_SERVICE_ROLE_KEY", ""),
            os.environ.get("DATABASE_URL", ""),
            os.environ.get("TELEGRAM_BOT_TOKEN", ""),
            os.environ.get("FASTAPI_OPERATOR_API_KEY", ""),
            os.environ.get("FASTAPI_TOKEN_SECRET", ""),
            *extra_secrets,
        ]
        cleaned: list[str] = []
        for val in candidates:
            s = str(val or "").strip()
            if len(s) >= 6 and s not in cleaned:
                cleaned.append(s)
        # Sort longest first so longer secrets are masked before substrings
        cleaned.sort(key=len, reverse=True)
        return tuple(cleaned)

    @property
    def is_configured(self) -> bool:
        return bool(self.operator_api_key and len(self.operator_api_key.strip()) > 0)

    def effective_signing_key(self) -> bytes:
        if not self.is_configured:
            raise AuthNotConfiguredError()
        if self.token_secret and self.token_secret.strip():
            raw_secret = self.token_secret.strip().encode("utf-8")
        else:
            raw_secret = self.operator_api_key.strip().encode("utf-8")
        return hmac.new(b"stark-e6-hmac-sha256-signing-key", raw_secret, hashlib.sha256).digest()

    def __repr__(self) -> str:
        return (
            f"ApiSecuritySettings(is_configured={self.is_configured}, "
            f"token_ttl_sec={self.token_ttl_sec}, cors_origins={self.cors_origins})"
        )


def reject_credentials_in_query_params(query_params: Mapping[str, Any] | None) -> None:
    """
    Vérifie qu'aucune clé API ni aucun token n'est passé dans les paramètres d'URL.
    Lève `ForbiddenUrlCredentialError` dès qu'un paramètre interdit est présent.
    """
    if not query_params:
        return
    for raw_key in query_params.keys():
        norm_key = str(raw_key).strip().lower()
        if norm_key in FORBIDDEN_QUERY_CREDENTIAL_PARAMS:
            raise ForbiddenUrlCredentialError(param_name=str(raw_key))


def verify_operator_api_key(
    candidate_key: str | None,
    security: ApiSecuritySettings,
) -> VerifiedSession:
    """
    Vérifie la clé opérateur en temps constant (`hmac.compare_digest`).
    Refuse en mode fail-closed (503) si la clé serveur n'est pas configurée.
    """
    if not security.is_configured:
        raise AuthNotConfiguredError()
    if not candidate_key or not isinstance(candidate_key, str):
        raise InvalidCredentialsError("Clé API manquante.")
    cleaned = candidate_key.strip()
    if not cleaned:
        raise InvalidCredentialsError("Clé API vide.")
    expected = security.operator_api_key.strip()
    if not hmac.compare_digest(cleaned.encode("utf-8"), expected.encode("utf-8")):
        raise InvalidCredentialsError("Clé API invalide.")
    return VerifiedSession(operator="operator", auth_method="api_key")


def issue_bearer_token(
    security: ApiSecuritySettings,
    *,
    now: datetime | None = None,
    ttl_sec: int | None = None,
    subject: str = "operator",
) -> IssuedToken:
    """
    Génère un token Bearer stateless signé avec HMAC-SHA256 et une date d'expiration stricte.
    """
    if not security.is_configured:
        raise AuthNotConfiguredError()
    issued_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    effective_ttl = int(ttl_sec if ttl_sec is not None else security.token_ttl_sec)
    if effective_ttl <= 0:
        raise ValueError("token_ttl_sec doit être strictement positif.")

    iat_ts = int(issued_dt.timestamp())
    exp_ts = iat_ts + effective_ttl
    exp_dt = datetime.fromtimestamp(exp_ts, tz=timezone.utc)
    jti = uuid.uuid4().hex

    payload = {
        "sub": subject,
        "iat": iat_ts,
        "exp": exp_ts,
        "jti": jti,
        "v": 1,
    }
    payload_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    payload_b64 = _b64url_encode(payload_bytes)

    signing_key = security.effective_signing_key()
    sig_bytes = hmac.new(signing_key, payload_b64.encode("ascii"), hashlib.sha256).digest()
    sig_b64 = _b64url_encode(sig_bytes)

    token = f"{payload_b64}.{sig_b64}"
    return IssuedToken(
        access_token=token,
        token_type="bearer",
        expires_in=effective_ttl,
        expires_at=exp_dt,
        issued_at=datetime.fromtimestamp(iat_ts, tz=timezone.utc),
        token_id=jti,
    )


def verify_bearer_token(
    token: str | None,
    security: ApiSecuritySettings,
    *,
    now: datetime | None = None,
) -> VerifiedSession:
    """
    Vérifie la signature HMAC-SHA256 et l'expiration (`exp`) d'un token Bearer.
    """
    if not security.is_configured:
        raise AuthNotConfiguredError()
    if not token or not isinstance(token, str):
        raise InvalidCredentialsError("Jeton Bearer manquant.")
    cleaned = token.strip()
    if cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    if "." not in cleaned:
        raise InvalidCredentialsError("Format de jeton Bearer invalide.")

    parts = cleaned.split(".")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise InvalidCredentialsError("Format de jeton Bearer invalide.")

    payload_b64, provided_sig_b64 = parts
    signing_key = security.effective_signing_key()
    expected_sig_bytes = hmac.new(signing_key, payload_b64.encode("ascii"), hashlib.sha256).digest()
    expected_sig_b64 = _b64url_encode(expected_sig_bytes)

    if not hmac.compare_digest(provided_sig_b64.encode("ascii"), expected_sig_b64.encode("ascii")):
        raise InvalidCredentialsError("Signature du jeton Bearer invalide.")

    try:
        raw_payload = _b64url_decode(payload_b64)
        payload = json.loads(raw_payload.decode("utf-8"))
    except Exception as exc:
        raise InvalidCredentialsError("Charge utile du jeton Bearer illisible.") from exc

    if not isinstance(payload, Mapping) or payload.get("v") != 1:
        raise InvalidCredentialsError("Version de jeton Bearer non supportée.")

    exp_raw = payload.get("exp")
    iat_raw = payload.get("iat")
    sub_raw = str(payload.get("sub") or "").strip()
    jti_raw = str(payload.get("jti") or "").strip()

    if (
        isinstance(exp_raw, bool)
        or isinstance(iat_raw, bool)
        or not isinstance(exp_raw, int)
        or not isinstance(iat_raw, int)
        or exp_raw <= 0
        or iat_raw <= 0
        or not sub_raw
    ):
        raise InvalidCredentialsError("Champs obligatoires du jeton Bearer manquants ou invalides.")

    now_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    now_ts = int(now_dt.timestamp())
    if now_ts >= exp_raw:
        raise ExpiredTokenError("Le jeton Bearer a expiré.")

    return VerifiedSession(
        operator=sub_raw,
        auth_method="bearer_token",
        issued_at=datetime.fromtimestamp(iat_raw, tz=timezone.utc),
        expires_at=datetime.fromtimestamp(exp_raw, tz=timezone.utc),
        token_id=jti_raw or None,
    )


def authenticate_request_headers(
    *,
    authorization_header: str | None,
    x_api_key_header: str | None,
    query_params: Mapping[str, Any] | None,
    security: ApiSecuritySettings,
    now: datetime | None = None,
) -> VerifiedSession:
    """
    Authentifie une requête entrante :
    1. Rejette immédiatement tout secret ou token présent dans l'URL (`query_params`).
    2. Refuse en fail-closed (503) si `FASTAPI_OPERATOR_API_KEY` n'est pas configuré.
    3. Accepte soit `Authorization: Bearer <token>`, soit `X-API-Key: <operator_key>`.
    """
    reject_credentials_in_query_params(query_params)
    if not security.is_configured:
        raise AuthNotConfiguredError()

    if authorization_header and authorization_header.strip():
        raw_auth = authorization_header.strip()
        if not raw_auth.lower().startswith("bearer "):
            raise InvalidCredentialsError("Schéma Authorization non supporté (attendu: Bearer).")
        raw_token = raw_auth[7:].strip()
        return verify_bearer_token(raw_token, security, now=now)

    if x_api_key_header and x_api_key_header.strip():
        return verify_operator_api_key(x_api_key_header, security)

    raise InvalidCredentialsError("Authentification requise (Header Authorization Bearer ou X-API-Key).")


def sanitize_sensitive_text(
    text: str | None,
    security: ApiSecuritySettings | None = None,
) -> str | None:
    """
    Expurge une chaîne de caractères de toute clé API, secret, token Bearer ou jeton Telegram.
    """
    if text is None:
        return None
    out = str(text)
    if not out:
        return out

    active_sec = security if security is not None else ApiSecuritySettings.from_env()
    for secret_val in active_sec.known_sensitive_values:
        if secret_val and secret_val in out:
            out = out.replace(secret_val, "***REDACTED***")

    out = _BEARER_TOKEN_RE.sub(r"\1 ***REDACTED***", out)
    out = _TELEGRAM_BOT_URL_RE.sub("bot***REDACTED***", out)
    out = _KEY_VALUE_SECRET_RE.sub(r"\1\2***REDACTED***", out)
    return out


def sanitize_payload(
    value: Any,
    security: ApiSecuritySettings | None = None,
) -> Any:
    """
    Expurge récursivement un dictionnaire, une liste ou une chaîne de tout secret.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return sanitize_sensitive_text(value, security)
    if isinstance(value, Mapping):
        sanitized_dict: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if key_str.strip().lower() in FORBIDDEN_QUERY_CREDENTIAL_PARAMS:
                sanitized_dict[key_str] = "***REDACTED***"
            else:
                sanitized_dict[key_str] = sanitize_payload(v, security)
        return sanitized_dict
    if isinstance(value, list):
        return [sanitize_payload(item, security) for item in value]
    if isinstance(value, tuple):
        return tuple(sanitize_payload(item, security) for item in value)
    return value
