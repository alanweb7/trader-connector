"""
Autentica├º├úo multi-tenant do gateway (isolamento de dados por usu├írio).

Contexto: at├® aqui NENHUM endpoint do gateway verificava identidade ÔÇö qualquer
cliente podia listar todas as conex├Áes (`GET /connections` sem `?user_id`),
ler saldo/conta/candles de qualquer tenant e at├® enviar ordens ou excluir
conex├Áes alheias apenas conhecendo (ou recebendo) o UUID. Este m├│dulo valida o
mesmo JWT do Supabase que o app j├í usa e deriva o dono do token (`sub`).

Modos (env CONNECTOR_AUTH):
    "required" (default) ÔÇö exige token v├ílido em todo endpoint n├úo p├║blico;
    "off"                 ÔÇö comportamento legado sem auth (rollback de emerg├¬ncia).

Valida├º├úo do JWT (duas vias, na ordem):
    1. SUPABASE_JWT_SECRET definida ÔåÆ valida├º├úo LOCAL com PyJWT (HS256), sem I/O;
    2. sem secret                  ÔåÆ GET {SUPABASE_URL}/auth/v1/user com cache
                                      em mem├│ria (60s por token).

Endpoints p├║blicos (nunca exigem token): `/`, `/health` e `/brokers` ÔÇö os
healthchecks do Docker/Traefik n├úo enviam credenciais.
"""
from __future__ import annotations

import hmac
import os
import threading
import time
from typing import Dict, Optional, Tuple

import httpx

try:
    import jwt as pyjwt  # PyJWT (depend├¬ncia indireta do supabase-py)
except ImportError:  # pragma: no cover
    pyjwt = None

# Paths que nunca exigem token (healthchecks do Docker/Traefik e raiz).
PUBLIC_PATHS = {"/", "/health", "/brokers"}

# Identidade dos processos server-side (api-server, warmer, scripts): usam a
# service key em vez do JWT de um usu├írio e t├¬m escopo total (admin).
SERVICE_USER = "service"
SERVICE_KEY_HEADER = "x-connector-key"

_TOKEN_CACHE_TTL = 60.0
_TOKEN_CACHE_MAX = 512
_token_cache: Dict[str, Tuple[float, str]] = {}
_token_lock = threading.Lock()


def auth_enabled() -> bool:
    """True quando o modo exige autentica├º├úo (default: required)."""
    return os.getenv("CONNECTOR_AUTH", "required").strip().lower() not in (
        "off",
        "0",
        "false",
    )


def is_public_path(path: str) -> bool:
    """True para os paths que respondem sem token (health/raiz/brokers)."""
    return path in PUBLIC_PATHS


def service_key_ok(provided: Optional[str]) -> bool:
    """
    Compara a `X-Connector-Key` enviada com a env CONNECTOR_API_KEY.

    Se a env n├úo estiver definida, o caminho simplesmente N├âO existe
    (fail-closed): sem key configurada, ningu├®m passa por aqui.
    """
    expected = os.getenv("CONNECTOR_API_KEY", "").strip()
    if not expected or not provided:
        return False
    return hmac.compare_digest(str(provided).strip(), expected)


def extract_service_key(headers) -> Optional[str]:
    """L├¬ a service key do header `X-Connector-Key` (compara em .lower())."""
    if not headers:
        return None
    getter = getattr(headers, "get", None)
    if getter is None:
        return None
    return getter(SERVICE_KEY_HEADER) or getter("X-Connector-Key")


def extract_token(
    authorization: Optional[str], query_token: Optional[str] = None
) -> Optional[str]:
    """
    Token do header `Authorization: Bearer ÔÇª` ou do query `?token=` (WebSocket).

    O browser n├úo permite headers custom em `new WebSocket()` ÔÇö por isso o
    caminho de query string, usado apenas pelo stream de candles.
    """
    if authorization:
        scheme, _, value = authorization.partition(" ")
        if scheme.lower() == "bearer" and value.strip():
            return value.strip()
    if query_token and query_token.strip():
        return query_token.strip()
    return None


def _cache_get(token: str) -> Optional[str]:
    with _token_lock:
        hit = _token_cache.get(token)
        if not hit:
            return None
        expires_at, sub = hit
        if expires_at < time.monotonic():
            _token_cache.pop(token, None)
            return None
        return sub


def _cache_put(token: str, sub: str) -> None:
    with _token_lock:
        if len(_token_cache) >= _TOKEN_CACHE_MAX:
            # Barato e determin├¡stico: descarta o mais antigo expirando tudo
            # (o cache ├® s├│ para cortar I/O, nunca ├® fonte de verdade).
            now = time.monotonic()
            for key in [k for k, (exp, _) in _token_cache.items() if exp < now]:
                _token_cache.pop(key, None)
            while len(_token_cache) >= _TOKEN_CACHE_MAX:
                _token_cache.pop(next(iter(_token_cache)))
        _token_cache[token] = (time.monotonic() + _TOKEN_CACHE_TTL, sub)


async def verify_token(token: str) -> str:
    """
    Valida o JWT do Supabase e devolve o `sub` (user_id).

    Levanta HTTPException 401 quando o token ├® inv├ílido/expirado e 500 quando
    o gateway n├úo tem como validar (configura├º├úo ausente ÔÇö fail-closed).
    """
    from fastapi import HTTPException

    # 1) Valida├º├úo local quando o secret est├í configurado (sem I/O).
    secret = os.getenv("SUPABASE_JWT_SECRET", "").strip()
    if secret:
        if pyjwt is None:  # pragma: no cover
            raise HTTPException(
                status_code=500,
                detail="SUPABASE_JWT_SECRET definida mas PyJWT n├úo instalado",
            )
        try:
            claims = pyjwt.decode(
                token,
                secret,
                algorithms=["HS256"],
                audience="authenticated",
                options={"require": ["sub", "exp"]},
            )
            sub = str(claims.get("sub") or "").strip()
            if sub:
                return sub
        except Exception:
            pass
        raise HTTPException(status_code=401, detail="Token inv├ílido ou expirado")

    # 2) Fallback: confirma o token com a API do Supabase (cache 60s).
    cached = _cache_get(token)
    if cached:
        return cached

    url = os.getenv("SUPABASE_URL", "").rstrip("/")
    # apikey do /auth/v1/user: anon key ├® a can├┤nica; a service role tamb├®m ├®
    # aceita como apikey e evita um 401 por env ausente em deploys enxutos.
    key = (
        os.getenv("SUPABASE_ANON_KEY", "").strip()
        or os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    )
    if not url or not key:
        raise HTTPException(
            status_code=500,
            detail=(
                "Nenhuma forma de validar tokens configurada "
                "(defina SUPABASE_JWT_SECRET ou SUPABASE_URL/SUPABASE_ANON_KEY)"
            ),
        )

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{url}/auth/v1/user",
                headers={"apikey": key, "Authorization": f"Bearer {token}"},
            )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Falha ao validar token: {exc}")

    if resp.status_code != 200:
        raise HTTPException(status_code=401, detail="Token inv├ílido ou expirado")

    try:
        payload = resp.json()
    except Exception:
        payload = {}
    sub = str(payload.get("id") or payload.get("sub") or "").strip()
    if not sub:
        raise HTTPException(status_code=401, detail="Token sem identidade (sub)")

    _cache_put(token, sub)
    return sub
