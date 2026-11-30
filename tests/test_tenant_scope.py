"""
Isolamento multi-tenant (Opção A): identidade por request e escopo por dono.

Cobre a lógica de autorização do gateway SEM rede/banco (mockados):
  - verificação de JWT (modo local com SUPABASE_JWT_SECRET);
  - service key (X-Connector-Key / CONNECTOR_API_KEY) — processos server-side;
  - dependência current_user (401 sem identidade);
  - require_connection_access (dono, alheio, global, admin, modo off);
  - list_connections (força o dono do token e barre user_id alheio).
"""
import os
import time

import pytest
from fastapi import HTTPException

from src import server as gateway_server
from src.core import auth as gateway_auth

SECRET = "test-jwt-secret"


def make_token(
    sub: str = "user-a",
    secret: str = SECRET,
    exp_delta: int = 3600,
) -> str:
    import jwt

    return jwt.encode(
        {
            "sub": sub,
            "aud": "authenticated",
            "role": "authenticated",
            "exp": int(time.time()) + exp_delta,
        },
        secret,
        algorithm="HS256",
    )


def make_request(headers: dict | None = None, query: str = ""):
    """Request Starlette mínimo a partir de headers/query arbitrários."""
    from starlette.requests import Request

    scope = {
        "type": "http",
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/connections",
        "raw_path": b"/connections",
        "query_string": query.encode(),
        "headers": [
            (k.lower().encode(), v.encode()) for k, v in (headers or {}).items()
        ],
        "client": ("127.0.0.1", 12345),
        "server": ("localhost", 8000),
    }
    return Request(scope)


@pytest.fixture(autouse=True)
def clean_auth_state(monkeypatch):
    """Auth required + validação local por JWT, sem service key, caches zerados."""
    monkeypatch.setenv("CONNECTOR_AUTH", "required")
    monkeypatch.setenv("SUPABASE_JWT_SECRET", SECRET)
    monkeypatch.delenv("CONNECTOR_API_KEY", raising=False)
    monkeypatch.setattr(gateway_server, "_scope_cache", {})
    monkeypatch.setattr(gateway_server, "_admin_cache", {})
    yield


# ---------------------------------------------------------------------------
# Token (JWT) e service key
# ---------------------------------------------------------------------------


async def test_jwt_local_valido_devolve_sub():
    assert await gateway_auth.verify_token(make_token()) == "user-a"


async def test_jwt_de_outro_secret_e_rejeitado():
    with pytest.raises(HTTPException) as exc:
        await gateway_auth.verify_token(make_token(secret="another-secret"))
    assert exc.value.status_code == 401


async def test_jwt_expirado_e_rejeitado():
    with pytest.raises(HTTPException) as exc:
        await gateway_auth.verify_token(make_token(exp_delta=-30))
    assert exc.value.status_code == 401


def test_service_key_somente_com_env_configurada(monkeypatch):
    # Sem env → o caminho não existe (fail-closed), mesmo com header "certo".
    assert not gateway_auth.service_key_ok("qualquer-valor")

    monkeypatch.setenv("CONNECTOR_API_KEY", "k-123")
    assert gateway_auth.service_key_ok("k-123")
    assert not gateway_auth.service_key_ok("k-errada")
    assert not gateway_auth.service_key_ok("")
    assert not gateway_auth.service_key_ok(None)


# ---------------------------------------------------------------------------
# current_user (dependência das rotas)
# ---------------------------------------------------------------------------


async def test_current_user_sem_token_retorna_401():
    with pytest.raises(HTTPException) as exc:
        await gateway_server.current_user(make_request())
    assert exc.value.status_code == 401


async def test_current_user_com_service_key_e_service(monkeypatch):
    monkeypatch.setenv("CONNECTOR_API_KEY", "k-123")
    req = make_request(headers={"X-Connector-Key": "k-123"})
    assert await gateway_server.current_user(req) == gateway_auth.SERVICE_USER


async def test_current_user_com_jwt_devolve_sub():
    req = make_request(headers={"Authorization": f"Bearer {make_token()}"})
    assert await gateway_server.current_user(req) == "user-a"


async def test_current_user_modoff_nao_exige_identidade(monkeypatch):
    monkeypatch.setenv("CONNECTOR_AUTH", "off")
    assert await gateway_server.current_user(make_request()) == ""


# ---------------------------------------------------------------------------
# require_connection_access (dono / alheio / global / admin)
# ---------------------------------------------------------------------------


async def _stub_scope(monkeypatch, exists: bool, owner):
    async def scope(connection_id: str):
        return exists, owner

    async def not_admin(sub: str) -> bool:
        return False

    async def is_admin(sub: str) -> bool:
        return True

    monkeypatch.setattr(gateway_server, "_connection_scope", scope)
    return not_admin, is_admin


async def test_dono_acessa_propria_conexao(monkeypatch):
    not_admin, _ = await _stub_scope(monkeypatch, True, "user-a")
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    # não levanta exceção
    await gateway_server.require_connection_access("conn-1", "user-a")


async def test_conexao_alheia_recebe_404(monkeypatch):
    not_admin, _ = await _stub_scope(monkeypatch, True, "user-b")
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    with pytest.raises(HTTPException) as exc:
        await gateway_server.require_connection_access("conn-1", "user-a")
    # 404 (não 403): não confirma a existência do UUID alheio
    assert exc.value.status_code == 404


async def test_conexao_inexistente_recebe_404(monkeypatch):
    not_admin, _ = await _stub_scope(monkeypatch, False, None)
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    with pytest.raises(HTTPException) as exc:
        await gateway_server.require_connection_access("nao-existe", "user-a")
    assert exc.value.status_code == 404


async def test_conexao_global_somente_admin(monkeypatch):
    not_admin, _ = await _stub_scope(monkeypatch, True, None)  # user_id null
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    with pytest.raises(HTTPException) as exc:
        await gateway_server.require_connection_access("global-1", "user-a")
    assert exc.value.status_code == 404

    _, is_admin = await _stub_scope(monkeypatch, True, None)
    monkeypatch.setattr(gateway_server, "_is_admin", is_admin)
    await gateway_server.require_connection_access("global-1", "user-a")


async def test_service_key_tem_escopo_total(monkeypatch):
    not_admin, _ = await _stub_scope(monkeypatch, True, "user-b")
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    # service key passa por qualquer dono (é o caminho server-side)
    await gateway_server.require_connection_access(
        "conn-1", gateway_auth.SERVICE_USER
    )


async def test_modoff_pula_verificacao_de_dono(monkeypatch):
    monkeypatch.setenv("CONNECTOR_AUTH", "off")
    not_admin, _ = await _stub_scope(monkeypatch, True, "user-b")
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)
    await gateway_server.require_connection_access("conn-1", "user-a")


# ---------------------------------------------------------------------------
# list_connections (listagem — o vazamento principal)
# ---------------------------------------------------------------------------


async def test_list_connections_sem_param_forca_dono_do_token(monkeypatch):
    captured = {}

    async def fake_db_call(fn, *args, **kwargs):
        captured.update(kwargs)
        return []

    async def not_admin(sub: str) -> bool:
        return False

    monkeypatch.setattr(gateway_server, "db_call", fake_db_call)
    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)

    await gateway_server.list_connections(user_id=None, user="user-a")
    assert captured.get("user_id") == "user-a"
    assert captured.get("include_global") is False


async def test_list_connections_rejeita_user_id_alheio(monkeypatch):
    async def not_admin(sub: str) -> bool:
        return False

    monkeypatch.setattr(gateway_server, "_is_admin", not_admin)

    with pytest.raises(HTTPException) as exc:
        await gateway_server.list_connections(user_id="user-b", user="user-a")
    assert exc.value.status_code == 403


async def test_list_connections_admin_ve_globais(monkeypatch):
    captured = {}

    async def fake_db_call(fn, *args, **kwargs):
        captured.update(kwargs)
        return []

    async def is_admin(sub: str) -> bool:
        return True

    monkeypatch.setattr(gateway_server, "db_call", fake_db_call)
    monkeypatch.setattr(gateway_server, "_is_admin", is_admin)

    await gateway_server.list_connections(user_id=None, user="admin-1")
    assert captured.get("user_id") == "admin-1"
    assert captured.get("include_global") is True
