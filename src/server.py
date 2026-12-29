"""
Servidor principal do Broker Gateway
"""
import asyncio
import functools
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional


class _SafeStream:
    """
    Wrapper de stdout/stderr que engole OSError de escrita.

    Quando o processo é iniciado por um shell/console que morre (ex.: shell do
    IDE encerrado), os handles de stdout/stderr ficam inválidos e QUALQUER
    print() levanta `OSError: [Errno 22] Invalid argument`. Dentro de
    IQOptionAdapter.connect() esse erro era capturado pelo `except Exception`
    genérico e virava `Connection error: [Errno 22]` — o login funcionava, mas
    a conexão era marcada como erro.

    Com este wrapper, logs perdidos nunca derrubam o fluxo de negócio.
    """

    def __init__(self, stream):
        self._stream = stream

    def write(self, data):
        try:
            return self._stream.write(data)
        except (OSError, ValueError):
            return 0

    def flush(self):
        try:
            self._stream.flush()
        except (OSError, ValueError):
            pass

    def __getattr__(self, name):
        return getattr(self._stream, name)


if not isinstance(sys.stdout, _SafeStream):
    sys.stdout = _SafeStream(sys.stdout)
    sys.stderr = _SafeStream(sys.stderr)

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from .core import auth as gateway_auth
from .core.models import Connection, ConnectionStatus, BrokerConfig, Account, Balance
from .core.registry.broker_registry import broker_registry
from .core.events.event_manager import event_manager
from .core.errors import BrokerError
from .adapters.iqoption import IQOptionAdapter
from .adapters.polarium import PolariumAdapter
from .adapters.bullex import BullexAdapter
from .adapters.mt5 import MT5BridgeAdapter
from .adapters.pocketoption import PocketOptionAdapter
from .adapters.avalon import AvalonAdapter
from .transport.websocket.candle_stream import CandleStreamSession
from .infrastructure.database.connection_repository import connection_repository
from .infrastructure.database.scheduled_order_repository import scheduled_order_repository

# Carregar variáveis de ambiente
# Caminho EXPLICITO: `load_dotenv()` sem argumento depende do cwd do processo
# (uvicorn --reload / python -m src.server em outra pasta não acha o .env →
# SUPABASE_URL ausente → "Supabase credentials not found").
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(dotenv_path=os.path.join(BASE_DIR, ".env"))

# Brokers "somente dados" (mt5 = ponte p/ API local MetaTrader 5): não têm
# credenciais próprias — a autenticação é a sessão do terminal na VPS.
DATA_ONLY_BROKERS = {"mt5"}

# ---------------------------------------------------------------------------
# Pools de threads
# ---------------------------------------------------------------------------
# O pool padrão do asyncio (`asyncio.to_thread`) é min(32, cpus+4) = 12 com
# 8 CPUs e é compartilhado com o TRABALHO PESADO da corretora (login, change
# balance, init_v2, candles). Com 12 conexões ativas ele satura — e as rotas
# de leitura (/health, /connections) que também usam `asyncio.to_thread`
# ficam NA FILA e expiram (o /mercado do app fica sem ativos).
#
# Separação:
#   - pool padrão  → trabalho pesado da corretora (via `asyncio.to_thread`);
#   - pool do BANCO→ chamadas de repositório (Supabase REST) — DEDICADO, para
#                    que /health e /connections sempre tenham thread livre.
_DB_EXECUTOR = ThreadPoolExecutor(max_workers=8, thread_name_prefix="gw-db")


async def db_call(fn, *args, **kwargs):
    """Chamada bloqueante de repositório — roda no pool DEDICADO do banco."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _DB_EXECUTOR, functools.partial(fn, *args, **kwargs)
    )


# Modelos para request/response
class ConnectRequest(BaseModel):
    # Credenciais: email+password OU apenas ssid (white-label Quadcode)
    email: Optional[str] = None
    password: Optional[str] = None
    account_type: str = "practice"
    name: Optional[str] = None
    user_id: Optional[str] = None
    # Broker registry name: "iqoption" (default) | "polarium" | ...
    broker: str = "iqoption"
    # Sessão white-label via SSID pré-extraído (autentica sem senha)
    ssid: Optional[str] = None
    # Override do host WebSocket (raramente necessário — vem do perfil)
    host: Optional[str] = None


class UpdateConnectionRequest(BaseModel):
    email: Optional[str] = None
    password: Optional[str] = None
    account_type: Optional[str] = None
    name: Optional[str] = None


class ConnectionResponse(BaseModel):
    id: str
    broker: str
    account_type: str
    status: str
    name: Optional[str] = None


class ErrorResponse(BaseModel):
    error: str
    code: str
    details: dict = {}


# Lifespan context manager
# Semáforo das reconexões do boot (criado no lifespan, junto do loop da app).
# 12 logins SIMULTÂNEOS estouram o limite de requisições da IQ ("The number
# of requests has been exceeded") e saturam o pool de threads — por isso o
# reconnect é escalonado.
_reconnect_semaphore: Optional[asyncio.Semaphore] = None


async def _auto_reconnect_connection(connection_id: str, max_attempts: int = 3) -> None:
    """Reconecta automaticamente uma connection que estava ativa antes do restart."""
    sem = _reconnect_semaphore
    if sem is not None:
        await sem.acquire()
    try:
        await _run_auto_reconnect(connection_id, max_attempts)
    finally:
        if sem is not None:
            sem.release()


async def _run_auto_reconnect(connection_id: str, max_attempts: int = 3) -> None:
    """Corpo do auto-reconnect (ver _auto_reconnect_connection)."""
    for attempt in range(1, max_attempts + 1):
        try:
            connection = broker_registry.get_connection(connection_id)
            if not connection:
                return
            adapter = broker_registry.get_adapter_for_connection(connection_id)
            if not adapter:
                return
            db_conn = await db_call(
                connection_repository.get_with_credentials, connection_id
            )
            if not db_conn:
                return
            if not (
                db_conn.get("password") or db_conn.get("ssid")
            ) and connection.broker not in DATA_ONLY_BROKERS:
                return

            connection.status = ConnectionStatus.CONNECTING
            await db_call(
                connection_repository.update_status, connection_id, "connecting"
            )
            result = await adapter.connect({
                "email": db_conn.get("email", ""),
                "password": db_conn.get("password", ""),
                "ssid": db_conn.get("ssid") or None,
                "account_type": connection.account_type.value if hasattr(connection.account_type, "value") else connection.account_type,
            })
            connection.status = ConnectionStatus(result["status"])
            await db_call(
                connection_repository.update_status, connection_id, result["status"]
            )
            await db_call(
                connection_repository.log_event,
                "connection.reconnected",
                connection_id=connection_id,
                event_data={"status": result["status"], "auto": True},
            )
            print(f"[BrokerGateway] auto-reconnect OK: {connection_id}", flush=True)
            return
        except Exception as e:
            print(
                f"[BrokerGateway] auto-reconnect {connection_id} "
                f"tentativa {attempt}/{max_attempts} falhou: {e}",
                flush=True,
            )
            conn = broker_registry.get_connection(connection_id)
            if conn:
                conn.status = ConnectionStatus.ERROR
            try:
                await db_call(
                    connection_repository.update_status,
                    connection_id,
                    "error",
                    str(e),
                )
            except Exception:
                pass
            if attempt < max_attempts:
                await asyncio.sleep(5 * attempt)


# ---------------------------------------------------------------------------
# Worker de ordens agendadas (abertura em horário fixo / próxima vela)
# ---------------------------------------------------------------------------
# Máximo de atraso aceito após scheduled_for — além disso marca 'missed'.
SCHEDULED_GRACE_SEC = float(os.getenv("SCHEDULED_GRACE_SEC", "20"))
# Intervalo de sincronização com o banco (novas linhas pending).
# 10s (não 1s): cada tick é uma requisição REST ao Supabase — a 1s este worker
# sozinho gerava ~86k req/dia e estourava a quota de ingestão de logs do plano
# gratuito. Com GRACE=20s, a pior latência de detecção (10s) continua dentro
# da tolerância de disparo. Override via env SCHEDULED_POLL_SEC.
SCHEDULED_POLL_SEC = float(os.getenv("SCHEDULED_POLL_SEC", "10.0"))
# Desligado por enquanto: agendamento ainda não é usado (fila vazia) e o polling
# custava ~86k req/dia no Supabase. Código, tabela e endpoints continuam no
# projeto — ligue de novo com SCHEDULED_ORDERS_ENABLED=1.
SCHEDULED_ORDERS_ENABLED = os.getenv("SCHEDULED_ORDERS_ENABLED", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)

_scheduled_tasks: "dict[str, asyncio.Task]" = {}


async def _fire_scheduled_order(row: dict) -> None:
    """
    Espera até scheduled_for, reivindica a linha (claim atômico) e dispara
    a ordem pelo mesmo caminho do endpoint manual (/connections/{id}/orders).
    """
    from .core.models import OrderRequest, OrderDirection, AccountType

    order_id = row["id"]
    try:
        scheduled_for = datetime.fromisoformat(
            str(row["scheduled_for"]).replace("Z", "+00:00")
        )
        if scheduled_for.tzinfo is None:
            scheduled_for = scheduled_for.replace(tzinfo=timezone.utc)

        delay = (scheduled_for - datetime.now(timezone.utc)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)

        # Claim atômico: só uma instância do worker dispara (pending → firing).
        claimed = await db_call(
            scheduled_order_repository.claim, order_id
        )
        if not claimed:
            return  # cancelada por usuário ou outra instância reivindicou

        lateness = (datetime.now(timezone.utc) - scheduled_for).total_seconds()
        if lateness > SCHEDULED_GRACE_SEC:
            await db_call(
                scheduled_order_repository.finish,
                order_id,
                "missed",
                error=f"disparo atrasado {lateness:.1f}s > {SCHEDULED_GRACE_SEC:.0f}s (worker parado?)",
            )
            print(
                f"[Scheduled] order {order_id} MISSED (atraso {lateness:.1f}s)",
                flush=True,
            )
            return

        connection = broker_registry.get_connection(row["connection_id"])
        adapter = broker_registry.get_adapter_for_connection(row["connection_id"])
        if not connection or not adapter:
            await db_call(
                scheduled_order_repository.finish,
                order_id,
                "failed",
                error="conexão/adapter indisponível",
            )
            return

        acct = connection.account_type
        order_request = OrderRequest(
            asset=row["asset"],
            direction=OrderDirection(row["direction"].upper()),
            amount=float(row["amount"]),
            expiration=int(row.get("expiration") or 1),
            account_type=AccountType(acct.value if hasattr(acct, "value") else acct),
            connection_id=row["connection_id"],
        )

        db_order = await db_call(
            connection_repository.save_order,
            connection_id=row["connection_id"],
            broker_order_id=None,
            asset=order_request.asset,
            direction=(
                order_request.direction.value
                if hasattr(order_request.direction, "value")
                else str(order_request.direction)
            ),
            amount=order_request.amount,
            expiration=order_request.expiration,
            status="pending",
        )

        try:
            result = await adapter.place_order(order_request)
            final_status = (
                result.status.value
                if hasattr(result.status, "value")
                else str(result.status)
            )
            await db_call(
                connection_repository.update_order,
                order_id=db_order["id"],
                status=final_status,
                broker_order_id=result.id,
            )
            await db_call(
                connection_repository.log_event,
                "order.scheduled_fired" if result.id else "order.scheduled_rejected",
                connection_id=row["connection_id"],
                event_data={
                    "scheduled_order_id": order_id,
                    "order_id": db_order["id"],
                    "asset": order_request.asset,
                    "status": final_status,
                    "error": result.error,
                },
            )
            if result.id and final_status == "accepted":
                await db_call(
                    scheduled_order_repository.finish,
                    order_id,
                    "fired",
                    broker_order_id=str(result.id),
                )
                dir_label = (
                    order_request.direction.value
                    if hasattr(order_request.direction, "value")
                    else str(order_request.direction)
                )
                print(
                    f"[Scheduled] order {order_id} FIRED -> broker {result.id} "
                    f"({order_request.asset} {dir_label})",
                    flush=True,
                )
            else:
                await db_call(
                    scheduled_order_repository.finish,
                    order_id,
                    "rejected",
                    error=result.error or "rejeitada pela corretora",
                )
                print(
                    f"[Scheduled] order {order_id} REJECTED: {result.error}",
                    flush=True,
                )
        except BrokerError as e:
            await db_call(
                connection_repository.update_order,
                order_id=db_order["id"],
                status="rejected",
            )
            await db_call(
                scheduled_order_repository.finish, order_id, "rejected", error=str(e)
            )
            print(f"[Scheduled] order {order_id} REJECTED: {e}", flush=True)

    except asyncio.CancelledError:
        # Shutdown no meio do caminho: não deixar linha presa em 'firing'.
        # (cancel pode chegar de novo durante o await; a próxima limpeza do
        # worker via fail_firing cobre o caso de a escrita ser abortada.)
        try:
            await db_call(
                scheduled_order_repository.finish,
                order_id,
                "failed",
                error="worker reiniciado durante o disparo",
            )
        except (Exception, asyncio.CancelledError):
            pass
        raise
    except Exception as e:
        try:
            await db_call(
                scheduled_order_repository.finish, order_id, "failed", error=str(e)
            )
        except Exception:
            pass
        print(f"[Scheduled] order {order_id} FAILED: {e}", flush=True)


async def _scheduled_orders_worker() -> None:
    """
    Task periódica: sincroniza pending do banco e mantém uma task de disparo
    por ordem (sleep até scheduled_for com precisão de ms).
    """
    print(
        f"[BrokerGateway] scheduled-orders worker iniciado "
        f"(poll={SCHEDULED_POLL_SEC}s grace={SCHEDULED_GRACE_SEC:.0f}s)",
        flush=True,
    )

    # Linhas presas em 'firing' de um crash anterior → failed (nunca re-dispara
    # sozinhas; o usuário pode reagendar).
    try:
        n = await db_call(
            scheduled_order_repository.fail_firing, "worker reiniciado antes do disparo"
        )
        if n:
            print(f"[Scheduled] {n} linha(s) 'firing' órfãs marcadas como failed", flush=True)
    except Exception as e:
        print(f"[Scheduled] fail_firing error: {e}", flush=True)

    try:
        while True:
            try:
                rows = await db_call(
                    scheduled_order_repository.list,
                    statuses=["pending"],
                    limit=500,
                )
                for row in rows:
                    rid = row["id"]
                    task = _scheduled_tasks.get(rid)
                    if task and not task.done():
                        continue
                    _scheduled_tasks[rid] = asyncio.create_task(
                        _fire_scheduled_order(row)
                    )
                # Limpa tasks concluídas
                for rid in [
                    k for k, t in _scheduled_tasks.items() if t.done()
                ]:
                    task = _scheduled_tasks.pop(rid, None)
                    if task and not task.cancelled() and task.exception():
                        print(
                            f"[Scheduled] task {rid} exceção: {task.exception()}",
                            flush=True,
                        )
            except Exception as e:
                print(f"[Scheduled] sync error: {e}", flush=True)
            await asyncio.sleep(SCHEDULED_POLL_SEC)
    except asyncio.CancelledError:
        # Cancela disparos em andamento (o handler marca 'failed')
        for task in list(_scheduled_tasks.values()):
            task.cancel()
        raise


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Gerencia o ciclo de vida da aplicação"""
    # Startup
    print("[BrokerGateway] Starting up...")

    # Pool padrão do asyncio: reservado ao TRABALHO PESADO da corretora
    # (login, change_balance, init_v2, candles). O default é
    # min(32, cpus+4) = 12 com 8 CPUs — com 12 conexões ativas ele satura
    # e as conexões travam entre si. O banco tem pool próprio (db_call).
    loop = asyncio.get_running_loop()
    loop.set_default_executor(
        ThreadPoolExecutor(
            max_workers=max(32, (os.cpu_count() or 4) * 4),
            thread_name_prefix="gw-broker",
        )
    )

    # Reconexões do boot escalonadas (evita estourar o rate limit da IQ)
    global _reconnect_semaphore
    _reconnect_semaphore = asyncio.Semaphore(
        max(1, int(os.getenv("RECONNECT_CONCURRENCY", "4")))
    )

    # Registrar adapters IQ Option e white-labels Quadcode
    broker_registry.register("iqoption", IQOptionAdapter())
    broker_registry.register("polarium", PolariumAdapter())
    broker_registry.register("bullex", BullexAdapter())
    # B3 via API local MetaTrader 5 (ponte HTTP/WS — somente dados)
    broker_registry.register("mt5", MT5BridgeAdapter())
    # Pocket Option via WebSocket (chema-creator/PocketOptionApi)
    broker_registry.register("pocketoption", PocketOptionAdapter())
    # Avalon Broker (white-label Quadcode — REST login + WS nativo)
    broker_registry.register("avalon", AvalonAdapter())
    
    print("[BrokerGateway] Registered adapters:", broker_registry.list_brokers())
    
    # Load existing connections from database
    try:
        db_connections = connection_repository.list_all()
        print(f"[BrokerGateway] Loaded {len(db_connections)} connections from database")
        for conn in db_connections:
            # Register in memory (status starts as disconnected)
            connection = Connection(
                broker=conn["broker"],
                account_type=conn["account_type"],
                name=conn.get("name"),
            )
            connection.id = conn["id"]
            connection.status = ConnectionStatus.DISCONNECTED
            broker_registry.register_connection(conn["id"], connection)

        # Auto-reconnect: connections que estavam ativas antes do restart
        # (status preservado no banco — ver shutdown abaixo).
        active = [
            c for c in db_connections
            if c.get("status") in ("connected", "ready", "connecting")
        ]
        for conn in active:
            asyncio.create_task(_auto_reconnect_connection(conn["id"]))
        if active:
            print(
                f"[BrokerGateway] Auto-reconnect agendado para "
                f"{len(active)} connection(s)",
                flush=True,
            )
    except Exception as e:
        print(f"[BrokerGateway] Warning: Could not load connections from database: {e}")

    # Worker de ordens agendadas (próxima vela / horário fixo)
    scheduled_worker_task = None
    if SCHEDULED_ORDERS_ENABLED:
        scheduled_worker_task = asyncio.create_task(_scheduled_orders_worker())
    else:
        print(
            "[BrokerGateway] scheduled-orders worker DESLIGADO "
            "(SCHEDULED_ORDERS_ENABLED=0)",
            flush=True,
        )

    yield
    
    # Shutdown
    print("[BrokerGateway] Shutting down...")

    # Para o worker de agendamento (disparos em andamento marcam 'failed')
    if scheduled_worker_task:
        scheduled_worker_task.cancel()
        try:
            await scheduled_worker_task
        except (asyncio.CancelledError, Exception):
            pass
    
    # Desconnect all active connections
    for connection in broker_registry.list_connections():
        try:
            adapter = broker_registry.get_adapter_for_connection(connection.id)
            if adapter:
                await adapter.disconnect()
        except Exception as e:
            print(f"[BrokerGateway] Error disconnecting {connection.id}: {e}")
    
    # NB: NÃO marcar connections como 'disconnected' no banco aqui — o status
    # preservado ("connected"/"ready") permite o auto-reconnect no próximo boot.
    # Disconnect manual continua gravando 'disconnected' no endpoint.
    
    # Clear event history
    event_manager.clear_history()


# Criar aplicação
app = FastAPI(
    title="Broker Gateway",
    description="Multi-broker gateway para integração com plataformas de trading",
    version="1.0.0",
    lifespan=lifespan,
)

# Configurar CORS — origens explícitas para permitir credenciais (JWT Authorization header)
# permite acesso do frontend em localhost e do domínio de produção
#
# `CORS_ORIGINS` (env, origens separadas por vírgula) adiciona origens extras
# sem mexer no código — necessário quando o dev server sobe em outra porta
# (ex.: 3100, quando o Hyper-V reserva a faixa 2953-3052 e a 3000 fica em
# EACCES). Sem a origem na lista, o browser bloqueia o `fetch` e o botão
# "Testar Conexão" em /configuracoes falha mesmo com o broker no ar.
_DEFAULT_CORS_ORIGINS = [
    "http://localhost:3000",
    "https://localhost:3000",
    "http://127.0.0.1:3000",
    "http://localhost:3100",
    "http://127.0.0.1:3100",
    "http://localhost:5173",
    "https://localhost:5173",
    "https://sucessotrader.organix.ia.br",
    "https://connector.ticketpay.app.br",
]
_CORS_EXTRA = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "").split(",")
    if origin.strip()
]
CORS_ORIGINS = list(dict.fromkeys(_DEFAULT_CORS_ORIGINS + _CORS_EXTRA))

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Escopo multi-tenant (isolamento de dados por usuário)
# ---------------------------------------------------------------------------
# Toda rota de dados depende de `current_user` (identidade do JWT) e, quando
# há connection_id, de `connection_user` (checa o dono). Sem token → 401;
# token de outro dono → 404 (não 403, para não confirmar a existência do UUID).
# Cache curto (30s) evita uma query por request sem travar revogações.
_SCOPE_TTL = 30.0
_scope_cache: dict = {}  # connection_id -> (expires_at, existe, owner)
_admin_cache: dict = {}  # user_id -> (expires_at, is_admin)


async def current_user(request: Request) -> str:
    """Identidade do chamador. Vazio só com CONNECTOR_AUTH=off.

    Dois caminhos (na ordem):
      1. `X-Connector-Key` = env CONNECTOR_API_KEY → processos server-side
         (api-server, warmer, scripts) com escopo total;
      2. JWT do Supabase (`Authorization: Bearer …`) → usuário final, com
         escopo restrito ao próprio dono em `require_connection_access`.
    """
    if not gateway_auth.auth_enabled():
        return ""
    if gateway_auth.service_key_ok(
        gateway_auth.extract_service_key(request.headers)
    ):
        return gateway_auth.SERVICE_USER
    token = gateway_auth.extract_token(
        request.headers.get("authorization"),
        request.query_params.get("token"),
    )
    if not token:
        raise HTTPException(
            status_code=401,
            detail="Authorization: Bearer <supabase access_token> ausente",
        )
    return await gateway_auth.verify_token(token)


async def _is_admin(sub: str) -> bool:
    """profiles.role em (admin, super_admin) — cache 30s; falha = não-admin."""
    if not sub:
        return False
    if sub == gateway_auth.SERVICE_USER:
        return True  # service key: processo server-side com escopo total
    now = time.monotonic()
    hit = _admin_cache.get(sub)
    if hit and hit[0] > now:
        return hit[1]

    def _query():
        from .infrastructure.database.client import get_supabase

        return (
            get_supabase()
            .table("profiles")
            .select("role")
            .eq("id", sub)
            .limit(1)
            .execute()
        )

    admin = False
    try:
        result = await db_call(_query)
        rows = getattr(result, "data", None) or []
        admin = bool(rows) and rows[0].get("role") in ("admin", "super_admin")
    except Exception:
        admin = False  # fail-closed: sem perfil, sem poder de admin
    _admin_cache[sub] = (now + _SCOPE_TTL, admin)
    return admin


async def _connection_scope(connection_id: str) -> tuple:
    """(existe?, user_id dono) — banco primeiro, registry como fallback."""
    now = time.monotonic()
    hit = _scope_cache.get(connection_id)
    if hit and hit[0] > now:
        return hit[1], hit[2]

    exists, owner = False, None
    try:
        db_conn = await db_call(connection_repository.get_by_id, connection_id)
        if db_conn is not None:
            exists, owner = True, db_conn.get("user_id")
    except Exception:
        pass
    if not exists:
        mem = broker_registry.get_connection(connection_id)
        if mem is not None:
            exists, owner = True, mem.user_id
    _scope_cache[connection_id] = (now + _SCOPE_TTL, exists, owner)
    return exists, owner


async def require_connection_access(connection_id: str, sub: str) -> None:
    """404 se a conexão não existe ou não pertence a `sub` (ou não é admin)."""
    if not gateway_auth.auth_enabled():
        return
    if sub == gateway_auth.SERVICE_USER:
        return  # service key (X-Connector-Key): escopo total, sem consulta
    exists, owner = await _connection_scope(connection_id)
    if not exists:
        raise HTTPException(status_code=404, detail="Connection not found")
    if owner is None:
        # Global/legada (user_id null): visível só para admin — mesmo
        # critério do app (isAdmin() decide o acesso às contas de sistema).
        if await _is_admin(sub):
            return
        raise HTTPException(status_code=404, detail="Connection not found")
    if owner != sub and not await _is_admin(sub):
        # 404 (e não 403): não confirmamos a existência de UUID alheio.
        raise HTTPException(status_code=404, detail="Connection not found")


async def connection_user(connection_id: str, user: str = Depends(current_user)) -> str:
    """Dependência das rotas `/connections/{id}…` — exige dono ou admin."""
    await require_connection_access(connection_id, user)
    return user


# Rotas de health check
@app.get("/health")
async def health_check():
    """Health check endpoint"""
    try:
        db = await db_call(connection_repository.list_all)
        db_status = "connected"
    except Exception:
        db_status = "disconnected"
    
    return {
        "status": "healthy",
        "service": "broker-gateway",
        "version": "1.0.0",
        "brokers": broker_registry.list_brokers(),
        "database": db_status,
        "active_connections": len(broker_registry.list_connections()),
    }


@app.get("/")
async def root():
    """Root endpoint"""
    return {
        "service": "Broker Gateway",
        "version": "1.0.0",
        "docs": "/docs",
    }


# Rotas de brokers
@app.get("/brokers")
async def list_brokers():
    """Lista brokers disponíveis"""
    return {
        "brokers": broker_registry.list_brokers(),
    }


# Rotas de conexões
@app.get("/connections")
async def list_connections(
    user_id: Optional[str] = None,
    user: str = Depends(current_user),
):
    """Lista conexões do PRÓPRIO usuário (escopo multi-tenant via JWT).

    Sem token → 401. Com `?user_id=` diferente do token → 403 (exceto admin).
    Sem `?user_id=` → sempre o dono do token (+ globais, se admin).
    """
    include_global = False
    if gateway_auth.auth_enabled():
        if user_id and user_id != user and not await _is_admin(user):
            raise HTTPException(
                status_code=403, detail="user_id diferente do token autenticado"
            )
        if not user_id:
            user_id = user
        # Admin também vê as globais (user_id null) — critério do app.
        include_global = await _is_admin(user)

    # Get from database (includes persisted connections)
    try:
        db_connections = await db_call(
            connection_repository.list_all,
            user_id=user_id or None,
            include_global=include_global,
        )
        return {"connections": db_connections}
    except Exception:
        # Fallback to in-memory registry (mesmo escopo do dono)
        connections = broker_registry.list_connections()
        if gateway_auth.auth_enabled():
            connections = [
                c
                for c in connections
                if c.user_id == user or (c.user_id is None and include_global)
            ]
        return {
            "connections": [c.model_dump() for c in connections],
        }


@app.post("/connections", response_model=ConnectionResponse)
async def create_connection(config: ConnectRequest, user: str = Depends(current_user)):
    """Cria uma nova conexão e conecta ao broker"""
    # Escopo: a conexão nasce com o dono do TOKEN (nunca com user_id alheio).
    if gateway_auth.auth_enabled():
        if config.user_id and config.user_id != user and not await _is_admin(user):
            raise HTTPException(
                status_code=403, detail="user_id diferente do token autenticado"
            )
        config.user_id = user
    # Validação antes do try (status codes preservados)
    # Brokers somente dados (mt5) não têm credenciais próprias.
    if (
        config.broker not in DATA_ONLY_BROKERS
        and not config.ssid
        and (not config.email or not config.password)
    ):
        raise HTTPException(
            status_code=422,
            detail="email+password or ssid is required",
        )
    if not broker_registry.has(config.broker):
        raise HTTPException(
            status_code=400,
            detail=f"Unknown broker: {config.broker}",
        )
    try:
        # Generate connection name if not provided
        conn_name = config.name or f"{config.account_type.title()} Account"

        # Save to database first
        db_conn = connection_repository.create(
            name=conn_name,
            broker=config.broker,
            email=config.email or "",
            password=config.password or "",
            account_type=config.account_type,
            user_id=config.user_id or None,
            ssid=config.ssid,
        )
        connection_id = db_conn["id"]

        # Create in-memory connection
        connection = Connection(
            broker=config.broker,
            account_type=config.account_type,
            name=conn_name,
        )
        connection.id = connection_id
        connection.status = ConnectionStatus.CONNECTING

        # Register in memory
        broker_registry.register_connection(connection_id, connection)

        # Update database status
        connection_repository.update_status(connection_id, "connecting")
        connection_repository.log_event(
            "connection.created",
            connection_id=connection_id,
            event_data={"broker": config.broker, "account_type": config.account_type},
        )

        # Connect to broker — usa o adapter dedicado desta connection (sessão isolada)
        adapter = broker_registry.get_adapter_for_connection(connection_id)
        if not adapter:
            raise HTTPException(status_code=500, detail="Adapter not initialized")
        result = await adapter.connect({
            "email": config.email,
            "password": config.password,
            "account_type": config.account_type,
            "ssid": config.ssid,
            "host": config.host,
        })
        
        # Update status
        connection.status = ConnectionStatus(result["status"])
        connection_repository.update_status(connection_id, result["status"])

        # Persistir ID da conta na corretora (card UI / diagnóstico)
        try:
            account = await adapter.get_account()
            if account and account.id:
                connection_repository.update_account_id(connection_id, str(account.id))
        except Exception as acct_err:
            print(f"[BrokerGateway] Could not persist account_id for {connection_id}: {acct_err}")
        
        # Emit event
        await event_manager.emit("connection.created", {
            "connection_id": connection_id,
            "broker": config.broker,
            "status": result["status"],
        })
        
        connection_repository.log_event(
            "connection.connected",
            connection_id=connection_id,
            event_data={"status": result["status"]},
        )
        
        account_type_val = connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type
        status_val = connection.status.value if hasattr(connection.status, 'value') else connection.status
        
        return ConnectionResponse(
            id=connection_id,
            broker=connection.broker,
            account_type=account_type_val,
            status=status_val,
            name=conn_name,
        )
        
    except Exception as e:
        # Update database status to error if connection was created
        try:
            if 'connection_id' in locals():
                connection_repository.update_status(connection_id, "error", str(e))
        except Exception:
            pass
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connections/{connection_id}")
async def get_connection(connection_id: str, user: str = Depends(connection_user)):
    """Obtém detalhes de uma conexão (dono ou admin)"""
    # Try database first
    db_conn = await db_call(connection_repository.get_by_id, connection_id)
    if db_conn:
        return db_conn
    
    # Fallback to in-memory
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    return connection.model_dump()


@app.put("/connections/{connection_id}")
async def update_connection(
    connection_id: str, config: UpdateConnectionRequest, user: str = Depends(connection_user)
):
    """Atualiza uma conexão existente (dono ou admin)"""
    # Check if connection exists
    db_conn = connection_repository.get_by_id(connection_id)
    if not db_conn:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    try:
        # Disconnect if currently connected
        connection = broker_registry.get_connection(connection_id)
        if connection:
            try:
                adapter = broker_registry.get_adapter_for_connection(connection_id)
                if adapter:
                    await adapter.disconnect()
            except Exception:
                pass
            broker_registry.remove_connection(connection_id)
        
        # Update credentials in database
        # Map field names to database column names
        update_data = {}
        if config.email is not None:
            update_data["email_encrypted"] = config.email
        if config.password is not None:
            update_data["password_encrypted"] = config.password
        if config.account_type is not None:
            update_data["account_type"] = config.account_type
        if config.name is not None:
            update_data["name"] = config.name
        
        if update_data:
            connection_repository._update_fields(connection_id, update_data)
        
        # Reset status to disconnected
        connection_repository.update_status(connection_id, "disconnected")
        
        connection_repository.log_event(
            "connection.updated",
            connection_id=connection_id,
            event_data={"updated_fields": list(update_data.keys())},
        )
        
        # Return updated connection
        updated_conn = connection_repository.get_by_id(connection_id)
        return updated_conn
        
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.delete("/connections/{connection_id}")
async def delete_connection(connection_id: str, user: str = Depends(connection_user)):
    """Remove uma conexão (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)

    # Disconnect if active
    if connection:
        try:
            adapter = broker_registry.get_adapter_for_connection(connection_id)
            if adapter:
                await adapter.disconnect()
        except Exception:
            pass

        # Remove from memory
        broker_registry.remove_connection(connection_id)

    # Remove from database (operação principal — deve sempre executar)
    try:
        connection_repository.delete(connection_id)
    except Exception as e:
        print(f"[BrokerGateway] Error deleting connection {connection_id} from DB: {e}")
        raise HTTPException(status_code=500, detail=f"Erro ao remover conexão: {e}")

    # Log event (não bloqueia a exclusão se falhar)
    try:
        connection_repository.log_event(
            "connection.deleted",
            connection_id=connection_id,
        )
    except Exception as e:
        print(f"[BrokerGateway] Error logging delete event for {connection_id}: {e}")

    # Emit event (não bloqueia a exclusão se falhar)
    try:
        await event_manager.emit("connection.deleted", {
            "connection_id": connection_id,
        })
    except Exception as e:
        print(f"[BrokerGateway] Error emitting delete event for {connection_id}: {e}")

    return {"message": "Connection deleted"}


@app.post("/connections/{connection_id}/connect")
async def connect_connection(connection_id: str, user: str = Depends(connection_user)):
    """Conecta uma conexão existente usando credenciais salvas (dono ou admin)"""
    # Check in-memory registry first
    connection = broker_registry.get_connection(connection_id)
    
    # If not in memory, try to load from database
    if not connection:
        db_conn = connection_repository.get_by_id(connection_id)
        if not db_conn:
            raise HTTPException(status_code=404, detail="Connection not found")
        
        # Create in-memory connection from database
        connection = Connection(
            broker=db_conn["broker"],
            account_type=db_conn["account_type"],
            name=db_conn.get("name"),
        )
        connection.id = connection_id
        connection.status = ConnectionStatus.DISCONNECTED
        broker_registry.register_connection(connection_id, connection)
    
    # Get adapter
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Adapter not found")
    
    # Get credentials from database
    db_conn = connection_repository.get_with_credentials(connection_id)
    if not db_conn:
        raise HTTPException(status_code=400, detail="Credentials not found")

    # Update status
    connection.status = ConnectionStatus.CONNECTING
    connection_repository.update_status(connection_id, "connecting")
    
    try:
        # Connect using stored credentials
        result = await adapter.connect({
            "email": db_conn.get("email", ""),
            "password": db_conn.get("password", ""),
            "ssid": db_conn.get("ssid") or None,
            "account_type": connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
        })
        
        connection.status = ConnectionStatus(result["status"])
        connection_repository.update_status(connection_id, result["status"])

        # Persistir ID da conta na corretora (card UI / diagnóstico)
        try:
            account = await adapter.get_account()
            if account and account.id:
                connection_repository.update_account_id(connection_id, str(account.id))
        except Exception as acct_err:
            print(f"[BrokerGateway] Could not persist account_id for {connection_id}: {acct_err}")

        connection_repository.log_event(
            "connection.reconnected",
            connection_id=connection_id,
            event_data={"status": result["status"]},
        )
        
        return {"status": result["status"], "message": "Reconnected successfully"}
        
    except Exception as e:
        connection.status = ConnectionStatus.ERROR
        connection_repository.update_status(connection_id, "error", str(e))
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/connections/{connection_id}/disconnect")
async def disconnect_connection(connection_id: str, user: str = Depends(connection_user)):
    """Desconecta uma conexão (dono ou admin)"""
    # Check if connection exists in database
    db_conn = connection_repository.get_by_id(connection_id)
    if not db_conn:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    # Try to disconnect from in-memory if exists
    connection = broker_registry.get_connection(connection_id)
    if connection:
        adapter = broker_registry.get_adapter_for_connection(connection_id)
        if adapter:
            try:
                await adapter.disconnect()
            except Exception:
                pass
    
    # Update database
    connection_repository.update_status(connection_id, "disconnected")
    connection_repository.log_event(
        "connection.disconnected",
        connection_id=connection_id,
    )
    
    # Emit event
    await event_manager.emit("connection.disconnected", {
        "connection_id": connection_id,
    })
    
    return {"message": "Disconnected"}


@app.get("/connections/{connection_id}/debug")
async def debug_connection(connection_id: str, user: str = Depends(connection_user)):
    """Debug connection state (dono ou admin)"""
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        return {"error": "no adapter"}
    
    result = {"connected": adapter._connected}
    
    if hasattr(adapter, '_api') and adapter._api:
        try:
            import iqoptionapi.global_value as gv
            obj_id = adapter._api.api.object_id
            result["object_id"] = obj_id
            result["balance_id"] = gv.balance_id.get(obj_id)
            raw = adapter._api.api.balances_raw
            result["balances_raw_none"] = raw is None
            if raw:
                result["balances"] = raw.get("msg", [])
        except Exception as e:
            result["error"] = str(e)
    
    return result


@app.get("/connections/{connection_id}/status")
async def get_connection_status(connection_id: str, user: str = Depends(connection_user)):
    """Obtém status de uma conexão (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        return {"status": "disconnected"}
    
    status = await adapter.get_status()
    
    # Update database heartbeat
    await db_call(connection_repository.update_heartbeat, connection_id)
    
    return status


@app.get("/connections/{connection_id}/account")
async def get_account(connection_id: str, user: str = Depends(connection_user)):
    """Obtém informações da conta (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    # Auto-connect if adapter is not connected (e.g. after server reload)
    if not adapter._connected:
        db_conn = await db_call(
            connection_repository.get_with_credentials, connection_id
        )
        if db_conn:
            try:
                await adapter.connect({
                    "email": db_conn.get("email", ""),
                    "password": db_conn.get("password", ""),
                    "account_type": connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
                })
            except Exception:
                # Return partial data even if auto-reconnect fails
                return Account(
                    id="",
                    broker="iqoption",
                    type=connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
                    currency="USD",
                    status=ConnectionStatus.READY,
                ).model_dump()
        else:
            return Account(
                id="",
                broker="iqoption",
                type=connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
                currency="USD",
                status=ConnectionStatus.READY,
            ).model_dump()
    
    try:
        account = await adapter.get_account()
        return account.model_dump()
    except Exception as e:
        # Return partial data on error
        return Account(
            id="",
            broker="iqoption",
            type=connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
            currency="USD",
            status=ConnectionStatus.READY,
        ).model_dump()


@app.get("/connections/{connection_id}/balance")
async def get_balance(connection_id: str, user: str = Depends(connection_user)):
    """Obtém saldo da conta (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    # Auto-connect if adapter is not connected (e.g. after server reload)
    if not adapter._connected:
        db_conn = await db_call(
            connection_repository.get_with_credentials, connection_id
        )
        if db_conn:
            try:
                await adapter.connect({
                    "email": db_conn.get("email", ""),
                    "password": db_conn.get("password", ""),
                    "account_type": connection.account_type.value if hasattr(connection.account_type, 'value') else connection.account_type,
                })
            except Exception:
                return Balance(
                    available=0.0,
                    currency="USD",
                    total=0.0,
                    updated_at=datetime.utcnow(),
                ).model_dump()
        else:
            return Balance(
                available=0.0,
                currency="USD",
                total=0.0,
                updated_at=datetime.utcnow(),
            ).model_dump()
    
    try:
        balance = await adapter.get_balance()
        return balance.model_dump()
    except Exception as e:
        return Balance(
            available=0.0,
            currency="USD",
            total=0.0,
            updated_at=datetime.utcnow(),
        ).model_dump()


@app.get("/connections/{connection_id}/assets")
async def get_assets(connection_id: str, user: str = Depends(connection_user)):
    """Lista ativos disponíveis (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    try:
        assets = await adapter.get_assets()
        return {"assets": [a.model_dump() for a in assets]}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connections/{connection_id}/assets/{symbol}")
async def get_asset(connection_id: str, symbol: str, user: str = Depends(connection_user)):
    """Obtém informações de um ativo (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    try:
        asset = await adapter.get_asset(symbol)
        return asset.model_dump()
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connections/{connection_id}/candles")
async def get_candles(
    connection_id: str,
    asset: str,
    timeframe: int = 1,
    count: int = 100,
    end_time: Optional[int] = None,
    user: str = Depends(connection_user),
):
    """Obtém candles históricos (dono ou admin)

    end_time (opcional): timestamp final em epoch segundos — usado pelo
    backtest para paginação (candles mais antigos que a página anterior).
    """
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    try:
        if end_time is not None:
            candles = await adapter.get_candles(asset, timeframe, count, end_time=end_time)
        else:
            candles = await adapter.get_candles(asset, timeframe, count)
        return {"candles": [c.model_dump() for c in candles]}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.websocket("/ws/connections/{connection_id}")
async def ws_connection_candles(websocket: WebSocket, connection_id: str):
    """Streaming de candles em tempo real (canal candle-generated da IQ).

    Fallback automático para polling REST (get_candles) quando o stream
    não entrega dados. Protocolo completo: ver
    src/transport/websocket/candle_stream.py

    Autenticação: o browser não permite headers custom em `new WebSocket()`,
    então o JWT vem na query string (`?token=…`) — mesma identidade REST.
    """
    # Valida o token ANTES de aceitar a sessão (recusa no handshake).
    # JWT via `?token=` ou service key via `?key=` (scripts server-side).
    sub = None
    auth_on = gateway_auth.auth_enabled()
    if auth_on:
        if gateway_auth.service_key_ok(websocket.query_params.get("key")):
            sub = gateway_auth.SERVICE_USER
        else:
            token = gateway_auth.extract_token(
                websocket.headers.get("authorization"),
                websocket.query_params.get("token"),
            )
            try:
                sub = await gateway_auth.verify_token(token) if token else None
            except HTTPException:
                sub = None
        if not sub:
            await websocket.close(code=4401)
            return
        try:
            await require_connection_access(connection_id, sub)
        except HTTPException:
            await websocket.close(code=4404)
            return

    connection = broker_registry.get_connection(connection_id)
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    await websocket.accept()

    if not connection:
        await websocket.send_json(
            {"type": "error", "message": "Connection not found"}
        )
        await websocket.close(code=4404)
        return
    if not adapter:
        await websocket.send_json({"type": "error", "message": "Not connected"})
        await websocket.close(code=4400)
        return

    await websocket.send_json(
        {"type": "ready", "connection_id": connection_id}
    )
    await CandleStreamSession(websocket, connection_id, adapter).run()


@app.post("/connections/{connection_id}/orders")
async def place_order(connection_id: str, order: dict, user: str = Depends(connection_user)):
    """Envia uma ordem (dono ou admin)"""
    from .core.models import OrderRequest, OrderDirection, AccountType
    
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    db_order = None
    try:
        order_request = OrderRequest(
            asset=order.get("asset"),
            direction=OrderDirection(order.get("direction")),
            amount=order.get("amount"),
            expiration=order.get("expiration", 1),
            account_type=AccountType(connection.account_type if isinstance(connection.account_type, str) else connection.account_type.value),
            connection_id=connection_id,
        )
        
        # Save order to database
        db_order = connection_repository.save_order(
            connection_id=connection_id,
            broker_order_id=None,
            asset=order_request.asset,
            direction=order_request.direction.value if hasattr(order_request.direction, 'value') else order_request.direction,
            amount=order_request.amount,
            expiration=order_request.expiration,
            status="pending",
        )
        
        # Place order via broker
        result = await adapter.place_order(order_request)

        # Update order with broker ID/status (accepted OR rejected)
        final_status = result.status.value if hasattr(result.status, 'value') else str(result.status)
        connection_repository.update_order(
            order_id=db_order["id"],
            status=final_status,
            broker_order_id=result.id,
        )

        connection_repository.log_event(
            "order.placed" if result.id else "order.rejected",
            connection_id=connection_id,
            event_data={
                "order_id": db_order["id"],
                "asset": order_request.asset,
                "status": final_status,
                "error": result.error,
            },
        )

        return result.model_dump()
    except HTTPException:
        raise
    except Exception as e:
        # Falha após salvar (ex: ativo fechado via BrokerError): marca a
        # ordem como rejected para não ficar pending para sempre.
        if db_order:
            try:
                connection_repository.update_order(
                    order_id=db_order["id"],
                    status="rejected",
                )
            except Exception:
                pass
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connections/{connection_id}/orders/{order_id}")
async def get_order(connection_id: str, order_id: str, user: str = Depends(connection_user)):
    """Obtém status de uma ordem (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    try:
        order = await adapter.get_order(order_id)
        return order.model_dump()
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connections/{connection_id}/orders/{order_id}/result")
async def get_order_result(connection_id: str, order_id: str, user: str = Depends(connection_user)):
    """Obtém resultado de uma ordem (dono ou admin)"""
    connection = broker_registry.get_connection(connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    
    adapter = broker_registry.get_adapter_for_connection(connection_id)
    if not adapter:
        raise HTTPException(status_code=400, detail="Not connected")
    
    try:
        result = await adapter.get_order_result(order_id)
        
        # Update order in database if result is available
        if result.result:
            connection_repository.update_order(
                order_id=order_id,
                status="closed",
                result=result.result.value if hasattr(result.result, 'value') else result.result,
                profit=result.profit,
                payout=result.payout,
            )
        
        return result.model_dump()
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


class ScheduledOrderCreate(BaseModel):
    connection_id: str
    asset: str
    direction: str  # CALL | PUT
    amount: float
    expiration: int = 1
    mode: str = "next_candle"  # next_candle | fixed_time
    timeframe: Optional[str] = None
    scheduled_for: str  # ISO UTC


@app.post("/scheduled-orders")
async def create_scheduled_order(
    body: ScheduledOrderCreate, user: str = Depends(current_user)
):
    """Cria uma ordem agendada (worker dispara em scheduled_for)."""
    if not SCHEDULED_ORDERS_ENABLED:
        raise HTTPException(
            status_code=503,
            detail="Agendamento de ordens temporariamente desativado",
        )
    # Escopo: só dono (ou admin) da conexão pode agendar ordem nela.
    await require_connection_access(body.connection_id, user)
    connection = broker_registry.get_connection(body.connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    if body.direction.upper() not in ("CALL", "PUT"):
        raise HTTPException(status_code=400, detail="direction deve ser CALL ou PUT")
    if body.amount <= 0:
        raise HTTPException(status_code=400, detail="amount deve ser > 0")
    if body.mode not in ("next_candle", "fixed_time"):
        raise HTTPException(status_code=400, detail="mode inválido")

    try:
        dt = datetime.fromisoformat(body.scheduled_for.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=400, detail="scheduled_for inválido (ISO)")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    ahead = (dt - datetime.now(timezone.utc)).total_seconds()
    if ahead < 1.5:
        raise HTTPException(
            status_code=400,
            detail="scheduled_for muito próximo (mínimo 1.5s no futuro)",
        )

    row = scheduled_order_repository.create(
        connection_id=body.connection_id,
        asset=body.asset,
        direction=body.direction.upper(),
        amount=body.amount,
        expiration=body.expiration,
        scheduled_for=dt.isoformat(),
        mode=body.mode,
        timeframe=body.timeframe,
    )
    connection_repository.log_event(
        "order.scheduled_created",
        connection_id=body.connection_id,
        event_data={
            "scheduled_order_id": row["id"],
            "asset": body.asset,
            "direction": body.direction.upper(),
            "mode": body.mode,
            "timeframe": body.timeframe,
            "scheduled_for": dt.isoformat(),
        },
    )
    return row


@app.get("/scheduled-orders")
async def list_scheduled_orders(
    connection_id: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = 50,
    user: str = Depends(current_user),
):
    """Lista ordens agendadas do PRÓPRIO usuário (escopo multi-tenant)."""
    if gateway_auth.auth_enabled() and connection_id:
        await require_connection_access(connection_id, user)

    rows = scheduled_order_repository.list(
        connection_id=connection_id,
        statuses=[status] if status else None,
        limit=min(limit, 200),
    )

    # Sem filtro de conexão: mantém apenas ordens de conexões do dono.
    if gateway_auth.auth_enabled() and not connection_id:
        admin = await _is_admin(user)
        allowed = set()
        for cid in {r.get("connection_id") for r in rows if r.get("connection_id")}:
            exists, owner = await _connection_scope(cid)
            if not exists:
                continue
            if owner == user or (owner is None and admin):
                allowed.add(cid)
        rows = [r for r in rows if r.get("connection_id") in allowed]

    return {"scheduled_orders": rows}


@app.delete("/scheduled-orders/{order_id}")
async def cancel_scheduled_order(order_id: str, user: str = Depends(current_user)):
    """Cancela uma ordem agendada (apenas se ainda pending) — dono ou admin."""
    row = scheduled_order_repository.get_by_id(order_id)
    if not row:
        raise HTTPException(status_code=404, detail="Agendamento não encontrado")
    await require_connection_access(row.get("connection_id", ""), user)

    if scheduled_order_repository.cancel(order_id):
        connection_repository.log_event(
            "order.scheduled_cancelled",
            event_data={"scheduled_order_id": order_id},
        )
        return {"cancelled": True}
    raise HTTPException(
        status_code=409,
        detail=f"Não cancelável: status atual '{row.get('status')}'",
    )


@app.get("/events")
async def get_events(limit: int = 100, user: str = Depends(current_user)):
    """Histórico de eventos do PRÓPRIO usuário (escopo multi-tenant)."""
    events = event_manager.get_history(limit)
    if not gateway_auth.auth_enabled():
        return {"events": events}

    admin = await _is_admin(user)
    scoped = []
    for ev in events:
        cid = (ev.get("data") or {}).get("connection_id")
        if not cid:
            # Evento sem conexão associada: só admin.
            if admin:
                scoped.append(ev)
            continue
        exists, owner = await _connection_scope(cid)
        if not exists:
            continue
        if owner == user or (owner is None and admin):
            scoped.append(ev)
    return {"events": scoped}


# Ponto de entrada
if __name__ == "__main__":
    import uvicorn
    
    port = int(os.getenv("PORT", 8000))
    host = os.getenv("HOST", "0.0.0.0")
    
    uvicorn.run(
        "src.server:app",
        host=host,
        port=port,
        reload=True,
    )