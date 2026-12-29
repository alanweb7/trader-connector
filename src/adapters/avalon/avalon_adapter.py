"""
Adapter para Avalon Broker (white-label Quadcode — trade.avalonbroker.com)

Implementação real sobre a plataforma Quadcode (mesma família da IQ Option):

  REST: POST https://api.trade.avalonbroker.com/v2/login
        {"identifier": "<email>", "password": "<senha>"}
        -> cookie de sessão "ssid" (também pode vir no corpo da resposta).
           2FA ativo responde {"code": "verify", "token": "..."}.

  WS  : wss://ws.trade.avalonbroker.com/echo/websocket
        authenticate: {"name":"authenticate",
                       "msg":{"ssid":"...","protocol":3,"client_session_id":""},
                       "request_id":"..."}
        -> {"name":"authenticated","msg":{...,"client_session_id":"..."}}
        requests   : {"name":"sendMessage",
                      "msg":{"name":"<método>","version":"<v>","body":{...},
                             "microserviceName":"<ms>"},   # opcional
                      "request_id":"..."}
        subscribe  : {"name":"subscribeMessage",
                      "msg":{"version":"1.0","name":"<evento>"},
                      "request_id":"..."}
        unsubscribe: {"name":"unsubscribeMessage",
                      "msg":{"version":"1.0","name":"<evento>"}}

Mensagens mapeadas do traderoom (bundle.js + WASM glengine):
  - get-actives-list        (v5.0) catálogo de ativos
  - balances.get-balances   (v1.0) saldos / user_balance_id
  - get-candles             (v2.0) histórico  {active_id,size,to,count}
  - binary-options.open-option (v1.0) abertura de opção
  - get-positions / get-history-positions (microserviço "portfolio")
  - eventos push: position-changed (v3.0), positions-state, balance-changed

Conexão por e-mail/senha (login REST captura o ssid) ou SSID manual:
    POST /connections
    {
      "broker": "avalon",
      "email": "user@dominio.com",        # OU "ssid": "<cookie ssid>"
      "password": "senha",
      "account_type": "practice"
    }
"""
import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

import httpx
import websockets
from websockets.exceptions import ConnectionClosed

from ...core.interfaces.broker_adapter import BrokerAdapter
from ...core.models import (
    Account,
    AccountType,
    Asset,
    AssetStatus,
    AssetType,
    Balance,
    Candle,
    ConnectionStatus,
    OrderDirection,
    OrderRequest,
    OrderResponse,
    OrderStatus,
)
from ...core.errors import BrokerError, ErrorCodes

logger = logging.getLogger(__name__)

# Endpoints descobertos via GET /v1/endpoints
REST_BASE = "https://api.trade.avalonbroker.com"
WS_URL = "wss://ws.trade.avalonbroker.com/echo/websocket"

_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Nomes de mensagens do protocolo Quadcode (constantes fáceis de ajustar
# caso a plataforma mude — validação com conta real)
MSG_ACTIVES_LIST = "get-actives-list"            # v5.0
MSG_BALANCES = "balances.get-balances"           # v1.0
MSG_CANDLES = "get-candles"                      # v2.0
MSG_OPEN_OPTION = "binary-options.open-option"   # v1.0
MSG_CLOSE_POSITION = "close-position"            # fecha posição (não cancela)
MSG_PROFILE = "get-user-profile-client"          # fallback de account id
MSG_POSITIONS = "get-positions"                  # microserviço "portfolio"
EVT_POSITION_CHANGED = "position-changed"        # v3.0
EVT_BALANCE_CHANGED = "balance-changed"

# Timeframe (minutos) -> segundos (campo "size" do get-candles)
_TIMEFRAME_TO_SECONDS = {
    1: 60,
    5: 300,
    15: 900,
    30: 1800,
    60: 3600,
}


def _now_ts() -> int:
    return int(time.time())


def _get_expiration(timestamp: float, duration: int) -> tuple:
    """
    Calcula o timestamp de expiração da opção (mesma regra do traderoom
    IQ/Avalon — replicada de iqoptionapi.expiration.get_expiration_time).

    Returns:
        (exp_ts, idx): idx < 5 -> turbo (option_type_id=3),
                       idx >= 5 -> binary (option_type_id=1)
    """
    def _to_ts(dt):
        return time.mktime(dt.timetuple())

    now_date = datetime.fromtimestamp(timestamp)
    exp_date = now_date.replace(second=0, microsecond=0)
    if int(_to_ts(exp_date + timedelta(minutes=1)) - timestamp) > 30:
        exp_date = exp_date + timedelta(minutes=1)
    else:
        exp_date = exp_date + timedelta(minutes=2)

    exp: List[float] = []
    for _ in range(5):
        exp.append(_to_ts(exp_date))
        exp_date = exp_date + timedelta(minutes=1)

    index = 0
    exp_date = now_date.replace(second=0, microsecond=0)
    while index < 50:
        if (
            int(exp_date.strftime("%M")) % 15 == 0
            and int(_to_ts(exp_date)) - int(timestamp) > 60 * 5
        ):
            exp.append(_to_ts(exp_date))
            index += 1
        exp_date = exp_date + timedelta(minutes=1)

    remaining = [int(t) - int(time.time()) for t in exp]
    close = [abs(x - 60 * duration) for x in remaining]
    idx = close.index(min(close))
    return int(exp[idx]), int(idx)


# --------------------------------------------------------------------------- #
# Status de ativo — agenda real do catálogo Avalon
# ---------------------------------------------------------------------------
# Payload real do get-actives-list v5.0 (validado contra velas reais em
# 29/12/2026 com conta autenticada):
#   - is_paused: pausa manual do broker (1037 de 2709 ativos)
#   - expiration_days: [seg..dom] com 1 = negocia nesse dia (igual a weekday())
#   - time_from/time_to: janela diária em UTC, formato "HH:MM:SS"
#   - time_from == time_to == "00:00:00" = sem janela (24h) — OTC cotam 24/7
#     com days all-zero + esse padrão
#   - time_from == time_to != "00:00:00" = janela de duração zero (ex.:
#     AUS200 12:20:00-12:20:00 — sem cotação há meses, tratado como fechado)
#   - days all-zero = sem restrição de dia; nesses casos (e sem janela) o
#     payload NÃO traz a agenda do mercado subjacente (ex.: GOLD/EEM days
#     all-zero cotam só no pregão NYSE), então infere-se por tipo/bolsa.
# NOTA: não existe is_suspended no payload real (o WASM usa filter_suspended
# para filtrar os pausados na UI).


def _nth_sunday(year: int, month: int, nth: int) -> datetime:
    """n-ésimo domingo do mês (base do horário de verão dos EUA)."""
    d = datetime(year, month, 1)
    d += timedelta(days=(6 - d.weekday()) % 7 + 7 * (nth - 1))
    return d


def _us_equity_open(now: datetime) -> bool:
    """Pregão regular NYSE/Nasdaq (09:30–16:00 ET) convertido para UTC.

    Horário de verão dos EUA: 2º domingo de março 02:00 EST (07:00 UTC)
    até 1º domingo de novembro 02:00 EDT (06:00 UTC).
    """
    if now.weekday() >= 5:
        return False
    year = now.year
    dst_start = _nth_sunday(year, 3, 2).replace(hour=7, tzinfo=timezone.utc)
    dst_end = _nth_sunday(year, 11, 1).replace(hour=6, tzinfo=timezone.utc)
    in_dst = dst_start <= now < dst_end
    open_min = (13 * 60 + 30) if in_dst else (14 * 60 + 30)
    close_min = (20 * 60) if in_dst else (21 * 60)
    return open_min <= now.hour * 60 + now.minute < close_min


def _forex_open(now: datetime) -> bool:
    """Forex 24/5: domingo 22:00 UTC até sexta 22:00 UTC."""
    wd = now.weekday()
    if wd == 5:                      # sábado: fechado o dia todo
        return False
    if wd == 6:                      # domingo: abre às 22:00 UTC
        return now.hour >= 22
    if wd == 4:                      # fecha sexta às 22:00 UTC
        return now.hour < 22
    return True


def _underlying_market_open(raw: Dict[str, Any], now: datetime) -> bool:
    """Melhor esforço quando o payload não traz agenda (days all-zero + 24h)."""
    if raw.get("is_otc"):
        return True                  # OTC negocia inclusive no fim de semana
    itype = str(raw.get("type") or "").lower()
    if itype == "crypto":
        return True                  # cripto 24/7
    if "forex" in itype:
        return _forex_open(now)
    if itype in ("stock", "etf", "index"):
        exch = str(raw.get("exchange") or "").lower()
        if "nasdaq" in exch or "nyse" in exch:
            return _us_equity_open(now)
    return True                      # sem dados de agenda -> aberto


def _avalon_asset_status(raw: Dict[str, Any], now: datetime) -> AssetStatus:
    """Status real do ativo a partir do catálogo Avalon (ver payload acima).

    Regras em ordem:
      1. is_paused -> fechado
      2. expiration_days com algum 1 -> dia atual precisa ser 1
      3. janela time_from/time_to (UTC) precisa conter o agora
      4. sem agenda no payload -> inferir o mercado subjacente
    """
    if raw.get("is_paused"):
        return AssetStatus.CLOSED

    days = raw.get("expiration_days")
    day_rule = isinstance(days, list) and len(days) == 7 and any(days)
    if day_rule and not days[now.weekday()]:
        return AssetStatus.CLOSED

    tf = str(raw.get("time_from") or "")
    tt = str(raw.get("time_to") or "")
    window = False
    if tf and tt and tf != tt:
        window = True
        cur = now.strftime("%H:%M:%S")
        if not (tf <= cur < tt):
            return AssetStatus.CLOSED
    elif tf and tf == tt and tf != "00:00:00":
        return AssetStatus.CLOSED      # janela de duração zero

    if not day_rule and not window and not _underlying_market_open(raw, now):
        return AssetStatus.CLOSED
    return AssetStatus.OPEN


class AvalonAdapter(BrokerAdapter):
    """Adapter para Avalon Broker (Quadcode) — REST login + WebSocket nativo."""

    BROKER_NAME = "avalon"

    def __init__(self):
        self._ws = None
        self._recv_task: Optional[asyncio.Task] = None
        self._connected = False
        self._authenticated = False
        self._account_type = AccountType.PRACTICE
        self._subscriptions: Dict[str, Dict[str, Any]] = {}
        self._ssid: Optional[str] = None
        self._client_session_id: Optional[str] = None
        self._email: Optional[str] = None
        self._password: Optional[str] = None
        # Futures de respostas WS indexadas por request_id
        self._pending: Dict[str, asyncio.Future] = {}
        # Future do handshake de autenticação
        self._handshake_fut: Optional[asyncio.Future] = None
        # Handlers de eventos push (name -> [callbacks])
        self._event_handlers: Dict[str, List[Callable]] = {}
        self._rid_seq = 0
        self._profile: Dict[str, Any] = {}
        self._account_id: Optional[str] = None
        self._currency = "USD"
        # user_balance_id por tipo ("practice"/"real") — obrigatório em ordens
        self._balance_ids: Dict[str, int] = {}
        self._cached_balance = 0.0
        # active_id -> dados brutos do ativo
        self._cached_assets: Dict[int, Dict[str, Any]] = {}
        self._assets_by_symbol: Dict[str, int] = {}
        # Serializa escritas no socket (single-writer)
        self._api_lock = asyncio.Lock()
        self._stream_poll_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ #
    # Conexão
    # ------------------------------------------------------------------ #
    async def connect(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Conecta ao Avalon Broker.

        Args:
            config: {
                "email": str,          # e-mail da conta (opcional com ssid)
                "password": str,       # senha (opcional com ssid)
                "ssid": str,           # cookie ssid manual (fallback)
                "account_type": str    # "practice" | "real"
            }
        """
        try:
            email = config.get("email")
            password = config.get("password")
            ssid = config.get("ssid")
            account_type = config.get("account_type", "practice")

            self._email = email
            self._password = password
            self._account_type = AccountType(account_type)

            # 1) Sessão: login REST por e-mail/senha, ou SSID manual
            if not ssid:
                if not email or not password:
                    raise BrokerError(
                        "Email and password are required (or provide ssid)",
                        code=ErrorCodes.INVALID_CREDENTIALS,
                        broker=self.BROKER_NAME,
                    )
                ssid = await asyncio.to_thread(self._rest_login, email, password)
            self._ssid = ssid

            # 2) WebSocket + handshake authenticate (protocol 3)
            await self._ws_connect()

            self._connected = True
            self._authenticated = True

            # 3) Account id: perfil do login REST (ou via WS depois)
            if not self._account_id and not self._profile:
                await self._fetch_profile_soft()

            logger.info(
                "[Avalon] Connected (%s, account_id=%s)",
                account_type,
                self._account_id,
            )
            return {
                "status": ConnectionStatus.READY.value,
                "broker": self.BROKER_NAME,
                "account_type": account_type,
                "message": "Connected to Avalon Broker",
            }

        except BrokerError:
            await self.disconnect()
            raise
        except Exception as e:
            await self.disconnect()
            raise BrokerError(
                f"Connection error: {str(e)}",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    def _rest_login(self, email: str, password: str) -> str:
        """
        POST /v2/login e devolve o cookie de sessão "ssid".
        (síncrono — chamado via asyncio.to_thread)
        """
        try:
            with httpx.Client(timeout=30.0, follow_redirects=True) as client:
                resp = client.post(
                    f"{REST_BASE}/v2/login",
                    json={"identifier": email, "password": password},
                    headers={
                        "User-Agent": _USER_AGENT,
                        "Accept": "application/json",
                        "Origin": "https://trade.avalonbroker.com",
                        "Referer": "https://trade.avalonbroker.com/",
                    },
                )
        except httpx.HTTPError as exc:
            raise BrokerError(
                f"Avalon login request failed: {exc}",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
                original_error=exc,
            )

        # Corpo da resposta (defensivo: formatos possíveis)
        data: Dict[str, Any] = {}
        try:
            body = resp.json()
            if isinstance(body, dict):
                data = body
        except Exception:
            data = {}

        code = data.get("code")
        if isinstance(data.get("message"), dict):
            code = code or data["message"].get("code")
        message = data.get("message")
        if not isinstance(message, str):
            message = None

        # 2FA ativo: servidor pede o código do app autenticador
        if code == "verify":
            raise BrokerError(
                "Avalon account has 2FA enabled — automated login not "
                "supported. Connect manually with the SSID (cookie 'ssid' "
                "from trade.avalonbroker.com).",
                code=ErrorCodes.NOT_SUPPORTED,
                broker=self.BROKER_NAME,
            )

        # Credenciais inválidas
        if resp.status_code in (401, 403) or code in (
            "invalid_credentials",
            "invalidCredential",
        ):
            raise BrokerError(
                f"Invalid Avalon credentials: {message or code or resp.status_code}",
                code=ErrorCodes.INVALID_CREDENTIALS,
                broker=self.BROKER_NAME,
            )

        # Sucesso: cookie ssid (Set-Cookie) ou no corpo
        ssid = resp.cookies.get("ssid")
        if not ssid and isinstance(data.get("ssid"), str):
            ssid = data["ssid"]
        if not ssid and isinstance(data.get("result"), dict):
            inner = data["result"]
            if isinstance(inner.get("ssid"), str):
                ssid = inner["ssid"]
            elif isinstance(inner.get("user"), dict):
                self._profile = inner.get("user") or {}
        if not ssid and isinstance(data.get("user"), dict):
            self._profile = data.get("user") or {}

        if not ssid:
            raise BrokerError(
                f"Avalon login did not return a session (HTTP "
                f"{resp.status_code}): {message or code or 'ssid missing'}",
                code=ErrorCodes.AUTHENTICATION_FAILED,
                broker=self.BROKER_NAME,
            )

        # Account id (fallback: perfil do login)
        if not self._account_id:
            uid = (
                self._profile.get("id")
                or self._profile.get("user_id")
                or data.get("id")
                or (
                    data.get("result").get("id")
                    if isinstance(data.get("result"), dict)
                    else None
                )
                or (
                    data.get("user").get("id")
                    if isinstance(data.get("user"), dict)
                    else None
                )
            )
            if uid is not None:
                self._account_id = str(uid)

        return ssid

    async def _ws_connect(self) -> None:
        """Abre o WebSocket e completa o handshake authenticate."""
        try:
            self._ws = await websockets.connect(
                WS_URL,
                open_timeout=20,
                close_timeout=5,
                max_size=16 * 1024 * 1024,
                additional_headers={
                    "User-Agent": _USER_AGENT,
                    "Origin": "https://trade.avalonbroker.com",
                },
            )
        except Exception as exc:
            raise BrokerError(
                f"Cannot open Avalon WebSocket: {exc}",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
                original_error=exc,
            )

        loop = asyncio.get_running_loop()
        self._handshake_fut = loop.create_future()
        self._recv_task = asyncio.create_task(self._recv_loop())

        try:
            rid = self._next_rid()
            await self._ws.send(
                json.dumps(
                    {
                        "name": "authenticate",
                        "msg": {
                            "ssid": self._ssid,
                            "protocol": 3,
                            "client_session_id": "",
                        },
                        "request_id": rid,
                    }
                )
            )
            msg = await asyncio.wait_for(self._handshake_fut, timeout=20)
        except asyncio.TimeoutError as exc:
            raise BrokerError(
                "Avalon WebSocket authenticate timeout",
                code=ErrorCodes.AUTHENTICATION_FAILED,
                broker=self.BROKER_NAME,
                original_error=exc,
            )
        finally:
            self._handshake_fut = None

        if not msg:
            raise BrokerError(
                "Avalon WebSocket authentication rejected (invalid/expired ssid)",
                code=ErrorCodes.AUTHENTICATION_FAILED,
                broker=self.BROKER_NAME,
            )

        # Alguns white-labels respondem authenticated com msg:true (bool)
        # em vez do objeto {client_session_id}.
        if isinstance(msg, dict):
            csid = msg.get("client_session_id")
            if isinstance(csid, str) and csid:
                self._client_session_id = csid
        elif msg is True:
            logger.info(
                "[Avalon] WebSocket authenticated (sem client_session_id no payload)"
            )
        logger.info(
            "[Avalon] WebSocket authenticated (session=%s)",
            self._client_session_id or "-",
        )

    async def _recv_loop(self) -> None:
        """Loop de leitura do WS: resolve requests e dispara eventos push."""
        ws = self._ws
        if ws is None:
            return
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                if not isinstance(msg, dict):
                    continue

                name = msg.get("name")
                rid = msg.get("request_id")

                # Resposta de request (request_id ecoado)
                if rid and rid in self._pending:
                    fut = self._pending.pop(rid)
                    if not fut.done():
                        fut.set_result(msg)
                    continue

                # Resposta do handshake (pode vir sem request_id)
                if name == "authenticated":
                    fut = self._handshake_fut
                    if fut is not None and not fut.done():
                        fut.set_result(msg.get("msg"))
                    continue

                # Eventos push (position-changed, balance-changed, ...)
                handlers = self._event_handlers.get(name)
                if handlers:
                    payload = msg.get("msg", msg)
                    for handler in list(handlers):
                        try:
                            result = handler(payload)
                            if asyncio.iscoroutine(result):
                                await result
                        except Exception as exc:  # noqa: BLE001
                            logger.warning(
                                "[Avalon] event handler %s failed: %r", name, exc
                            )
        except asyncio.CancelledError:
            raise
        except ConnectionClosed as exc:
            logger.warning("[Avalon] WebSocket closed: %s", exc)
        except Exception as exc:  # noqa: BLE001
            logger.error("[Avalon] receive loop error: %r", exc)
        finally:
            self._fail_pending(
                BrokerError(
                    "Avalon WebSocket connection lost",
                    code=ErrorCodes.WEBSOCKET_ERROR,
                    broker=self.BROKER_NAME,
                )
            )

    def _fail_pending(self, error: Exception) -> None:
        """Rejeita todas as respostas pendentes (conexão caiu)."""
        pending = list(self._pending.values())
        self._pending.clear()
        for fut in pending:
            if not fut.done():
                fut.set_exception(error)
        fut = self._handshake_fut
        if fut is not None and not fut.done():
            fut.set_result(None)
        self._connected = False

    def _next_rid(self) -> str:
        self._rid_seq += 1
        return f"av-{self._rid_seq}-{uuid4().hex[:8]}"

    async def _send_raw(self, payload: Dict[str, Any]) -> None:
        if self._ws is None:
            raise BrokerError(
                "Not connected to Avalon Broker",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )
        async with self._api_lock:
            await self._ws.send(json.dumps(payload))

    async def _request(
        self, msg: Dict[str, Any], timeout: float = 15.0
    ) -> Any:
        """
        Envia uma mensagem com request_id e aguarda a resposta.

        Args:
            msg: envelope interno (ex.: {"name":"sendMessage","msg":{...}})
            timeout: segundos de espera

        Returns:
            O campo "msg" da resposta do servidor.
        """
        if not self._connected or self._ws is None:
            raise BrokerError(
                "Not connected to Avalon Broker",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )

        rid = self._next_rid()
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending[rid] = fut
        try:
            await self._send_raw({**msg, "request_id": rid})
            resp = await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise BrokerError(
                f"Timeout waiting Avalon response for "
                f"{msg.get('msg', {}).get('name', msg.get('name'))}",
                code=ErrorCodes.TIMEOUT,
                broker=self.BROKER_NAME,
                original_error=exc,
            )
        finally:
            self._pending.pop(rid, None)

        # Erros do servidor: msg falso ou campo error
        err = resp.get("error")
        payload = resp.get("msg")
        if err or payload is False:
            detail = err if err else "server returned false"
            if isinstance(detail, dict):
                detail = detail.get("message") or detail.get("code") or detail
            raise BrokerError(
                f"Avalon request failed: {detail}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
            )
        return payload

    async def _send_message(
        self,
        name: str,
        body: Optional[Dict[str, Any]] = None,
        version: str = "1.0",
        microservice: Optional[str] = None,
        timeout: float = 15.0,
    ) -> Any:
        """Envia um request do tipo sendMessage com variantes padrão."""
        inner: Dict[str, Any] = {"name": name, "version": version, "body": body or {}}
        if microservice:
            inner["microserviceName"] = microservice
        return await self._request({"name": "sendMessage", "msg": inner}, timeout)

    # ------------------------------------------------------------------ #
    # Estado
    # ------------------------------------------------------------------ #
    async def disconnect(self) -> None:
        """Fecha o WebSocket e limpa o estado."""
        await self._stop_stream_poll_task()

        task = self._recv_task
        self._recv_task = None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await asyncio.wait_for(ws.close(), timeout=5)
            except Exception:
                pass

        self._fail_pending(
            BrokerError(
                "Avalon disconnected",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )
        )
        self._connected = False
        self._authenticated = False
        self._ssid = None
        self._client_session_id = None
        self._subscriptions.clear()
        self._event_handlers.clear()
        logger.info("[Avalon] Disconnected")

    async def get_status(self) -> Dict[str, Any]:
        if not self._ws or not self._connected:
            return {"status": ConnectionStatus.DISCONNECTED.value}
        # O recv loop zera _connected quando o socket morre
        return {
            "status": ConnectionStatus.READY.value,
            "broker": self.BROKER_NAME,
            "account_type": self._account_type.value,
            "ssid": bool(self._ssid),
        }

    def _ensure_connected(self) -> None:
        if not self._connected or self._ws is None:
            raise BrokerError(
                "Not connected to Avalon Broker",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )

    # ------------------------------------------------------------------ #
    # Conta
    # ------------------------------------------------------------------ #
    async def get_account(self) -> Account:
        self._ensure_connected()
        if not self._account_id:
            await self._fetch_profile_soft()
        return Account(
            id=self._account_id,
            broker=self.BROKER_NAME,
            type=self._account_type,
            currency=self._currency or "USD",
            status=ConnectionStatus.READY,
        )

    async def _fetch_profile_soft(self) -> None:
        """Tenta obter o profile via WS (não falha a conexão se der errado)."""
        try:
            data = await self._send_message(MSG_PROFILE, {}, "1.0", timeout=8.0)
            if isinstance(data, dict):
                self._profile = {**self._profile, **data}
                uid = data.get("id") or (data.get("user") or {}).get("id")
                if uid is not None:
                    self._account_id = str(uid)
        except Exception as exc:  # noqa: BLE001
            logger.debug("[Avalon] profile fetch skipped: %r", exc)

    async def get_balance(self) -> Balance:
        self._ensure_connected()
        try:
            data = await self._send_message(MSG_BALANCES, {}, "1.0")
            balances = self._extract_balances(data)
            picked = self._pick_balance(balances)
            amount = self._balance_amount(picked)
            if picked:
                currency = (
                    picked.get("currency")
                    or picked.get("currency_code")
                    or self._currency
                    or "USD"
                )
                self._currency = currency
                btype = str(picked.get("type") or "").lower()
                bid = picked.get("id")
                if btype and bid is not None:
                    try:
                        self._balance_ids[btype] = int(bid)
                    except (TypeError, ValueError):
                        pass
            self._cached_balance = amount
            return Balance(
                available=amount,
                currency=self._currency or "USD",
                total=amount,
                updated_at=datetime.utcnow(),
            )
        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get balance: {e}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    @staticmethod
    def _extract_balances(data: Any) -> List[Dict[str, Any]]:
        if isinstance(data, list):
            return [b for b in data if isinstance(b, dict)]
        if isinstance(data, dict):
            for key in ("balances", "result", "data"):
                inner = data.get(key)
                if isinstance(inner, list):
                    return [b for b in inner if isinstance(b, dict)]
                if isinstance(inner, dict):
                    for sub in ("balances", "list"):
                        if isinstance(inner.get(sub), list):
                            return [b for b in inner[sub] if isinstance(b, dict)]
            # dict único de saldo
            if any(k in data for k in ("amount", "balance", "amount_float")):
                return [data]
        return []

    def _pick_balance(self, balances: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Escolhe o saldo do tipo da conexão (practice/real), com fallback."""
        wanted = self._account_type.value
        aliases = {wanted}
        if wanted == "practice":
            aliases |= {"demo", "training"}
        elif wanted == "real":
            aliases |= {"real_money"}
        for b in balances:
            btype = str(b.get("type") or b.get("balance_type") or "").lower()
            if btype in aliases:
                return b
        return balances[0] if balances else {}

    @staticmethod
    def _balance_amount(bal: Dict[str, Any]) -> float:
        for key in ("amount", "balance", "amount_float", "value"):
            val = bal.get(key)
            if isinstance(val, (int, float)):
                return float(val)
            if isinstance(val, str):
                try:
                    return float(val)
                except ValueError:
                    continue
        return 0.0

    async def _ensure_balance_ids(self) -> None:
        """Garante user_balance_id do tipo da conta (obrigatório em ordens)."""
        wanted = self._account_type.value
        if wanted in self._balance_ids:
            return
        await self.get_balance()

    # ------------------------------------------------------------------ #
    # Ativos
    # ------------------------------------------------------------------ #
    async def get_assets(self) -> List[Asset]:
        self._ensure_connected()
        try:
            data = await self._send_message(
                MSG_ACTIVES_LIST, {}, "5.0", timeout=20.0
            )
            actives = data.get("actives") if isinstance(data, dict) else data
            if not isinstance(actives, list):
                raise BrokerError(
                    "Unexpected get-actives-list payload",
                    code=ErrorCodes.UNKNOWN_ERROR,
                    broker=self.BROKER_NAME,
                )

            self._cached_assets.clear()
            self._assets_by_symbol.clear()
            now = datetime.now(timezone.utc)
            assets: List[Asset] = []
            for raw in actives:
                if not isinstance(raw, dict):
                    continue
                try:
                    active_id = int(raw.get("id"))
                except (TypeError, ValueError):
                    continue
                symbol = str(raw.get("name") or raw.get("ticker") or "").strip()
                if not symbol:
                    continue
                self._cached_assets[active_id] = raw
                self._assets_by_symbol[symbol.upper()] = active_id
                assets.append(
                    Asset(
                        symbol=symbol.upper(),
                        name=symbol,
                        type=self._map_asset_type(raw),
                        status=_avalon_asset_status(raw, now),
                        active_id=active_id,
                        payout=float(raw.get("profit") or 0),
                        min_amount=float(raw.get("min_amount") or 0),
                        max_amount=float(raw.get("max_amount") or 0),
                    )
                )
            return assets
        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get assets: {e}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    @staticmethod
    def _map_asset_type(raw: Dict[str, Any]) -> AssetType:
        itype = str(
            raw.get("instrument_type") or raw.get("type") or raw.get("option_type")
            or ""
        ).lower()
        if "turbo" in itype:
            return AssetType.TURBO
        if "digital" in itype:
            return AssetType.DIGITAL
        if "forex" in itype:
            return AssetType.FOREX
        if "crypto" in itype:
            return AssetType.CRYPTO
        if "cfd" in itype:
            return AssetType.CFD
        if "binary" in itype:
            return AssetType.BINARY
        return AssetType.BINARY

    async def get_asset(self, symbol: str) -> Asset:
        assets = await self.get_assets()
        wanted = symbol.upper()
        for asset in assets:
            if asset.symbol == wanted:
                return asset
        raise BrokerError(
            f"Asset {symbol} not found",
            code=ErrorCodes.ASSET_NOT_FOUND,
            broker=self.BROKER_NAME,
        )

    async def _resolve_active_id(self, symbol: str) -> int:
        wanted = symbol.upper()
        active_id = self._assets_by_symbol.get(wanted)
        if active_id is not None:
            return active_id
        await self.get_assets()
        active_id = self._assets_by_symbol.get(wanted)
        if active_id is None:
            raise BrokerError(
                f"Asset {symbol} not found in Avalon catalog",
                code=ErrorCodes.ASSET_NOT_FOUND,
                broker=self.BROKER_NAME,
            )
        return active_id

    # ------------------------------------------------------------------ #
    # Candles
    # ------------------------------------------------------------------ #
    async def get_candles(
        self, asset: str, timeframe: int, count: int
    ) -> List[Candle]:
        self._ensure_connected()
        try:
            active_id = await self._resolve_active_id(asset)
            interval = _TIMEFRAME_TO_SECONDS.get(int(timeframe), int(timeframe) * 60)
            data = await self._send_message(
                MSG_CANDLES,
                {
                    "active_id": active_id,
                    "size": interval,
                    "to": _now_ts(),
                    "count": int(count),
                    # a plataforma repete o active_id em chave vazia
                    "": active_id,
                },
                "2.0",
                timeout=20.0,
            )
            return self._parse_candles(data, asset, int(timeframe))
        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get candles: {e}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    @staticmethod
    def _parse_candles(data: Any, asset: str, timeframe: int) -> List[Candle]:
        """
        Resposta de get-candles: {"candles":[{"from","open","max","min",
        "close","volume"}, ...]} (formato Quadcode/IQ) — aceita também
        lista crua de dicts.
        """
        rows: List[Any] = []
        if isinstance(data, dict):
            inner = data.get("candles")
            if isinstance(inner, list):
                rows = inner
        elif isinstance(data, list):
            rows = data

        candles: List[Candle] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                ts = int(row.get("from") or row.get("timestamp") or 0)
                candles.append(
                    Candle(
                        asset=asset,
                        timeframe=f"M{timeframe}",
                        timestamp=ts,
                        open=float(row.get("open") or 0),
                        high=float(row.get("max") or row.get("high") or 0),
                        low=float(row.get("min") or row.get("low") or 0),
                        close=float(row.get("close") or 0),
                        volume=(
                            float(row["volume"])
                            if isinstance(row.get("volume"), (int, float))
                            else None
                        ),
                    )
                )
            except (TypeError, ValueError):
                continue
        # Mais recente primeiro (a plataforma costuma enviar ascendente)
        candles.sort(key=lambda c: c.timestamp)
        return candles

    def _ensure_stream_poll_task(self) -> None:
        if self._stream_poll_task and not self._stream_poll_task.done():
            return
        self._stream_poll_task = asyncio.create_task(self._stream_poll_loop())

    async def _stop_stream_poll_task(self) -> None:
        task = self._stream_poll_task
        self._stream_poll_task = None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def _stream_poll_loop(self) -> None:
        """
        Polling de candles realtime: busca o candle atual (count=1) por
        inscrição ativa e dispara o callback quando muda (timestamp/close/
        high/low). Encerra sozinha quando não há inscrições ativas.
        """
        try:
            while True:
                await asyncio.sleep(1.0)
                subs = [
                    s
                    for s in self._subscriptions.values()
                    if s.get("active")
                ]
                if not subs:
                    break
                for sub in subs:
                    try:
                        candles = await self.get_candles(
                            sub["asset"], int(sub["timeframe"]), 1
                        )
                        if not candles:
                            continue
                        candle = max(candles, key=lambda c: c.timestamp)
                        if candle.timestamp <= 0:
                            continue
                        fingerprint = (
                            candle.timestamp,
                            candle.close,
                            candle.high,
                            candle.low,
                        )
                        if sub.get("last") == fingerprint:
                            continue
                        sub["last"] = fingerprint
                        callback = sub.get("callback")
                        if callback:
                            result = callback(candle)
                            if asyncio.iscoroutine(result):
                                await result
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("[Avalon] stream poll failed: %r", exc)
        except asyncio.CancelledError:
            pass

    async def subscribe_candles(
        self, asset: str, timeframe: int, callback: Callable
    ) -> str:
        self._ensure_connected()
        # Garante catálogo (active_id) antes de começar a poliar
        await self._resolve_active_id(asset)

        subscription_id = str(uuid4())
        self._subscriptions[subscription_id] = {
            "asset": asset,
            "timeframe": int(timeframe),
            "callback": callback,
            "active": True,
            "last": None,
        }
        self._ensure_stream_poll_task()
        return subscription_id

    async def unsubscribe_candles(self, subscription_id: str) -> None:
        sub = self._subscriptions.pop(subscription_id, None)
        if sub:
            sub["active"] = False
        if not any(s.get("active") for s in self._subscriptions.values()):
            await self._stop_stream_poll_task()

    # ------------------------------------------------------------------ #
    # Ordens
    # ------------------------------------------------------------------ #
    async def place_order(self, order: OrderRequest) -> OrderResponse:
        self._ensure_connected()
        try:
            active_id = await self._resolve_active_id(order.asset)
            await self._ensure_balance_ids()
            balance_id = self._balance_ids.get(self._account_type.value)
            if balance_id is None:
                # fallback: primeiro id conhecido
                balance_id = next(iter(self._balance_ids.values()), None)
            if balance_id is None:
                raise BrokerError(
                    "No balance id available for order",
                    code=ErrorCodes.INSUFFICIENT_BALANCE,
                    broker=self.BROKER_NAME,
                )

            duration = max(1, int(order.expiration))
            exp_ts, idx = _get_expiration(time.time(), duration)
            option_type_id = 3 if idx < 5 else 1  # turbo / binary

            direction = (
                order.direction.value
                if isinstance(order.direction, OrderDirection)
                else str(order.direction)
            ).lower()

            data = await self._send_message(
                MSG_OPEN_OPTION,
                {
                    "price": float(order.amount),
                    "active_id": active_id,
                    "expired": int(exp_ts),
                    "direction": direction,
                    "option_type_id": option_type_id,
                    "user_balance_id": int(balance_id),
                },
                "1.0",
                timeout=20.0,
            )

            order_id = self._extract_order_id(data)
            return OrderResponse(
                id=order_id,
                status=OrderStatus.ACCEPTED,
                broker=self.BROKER_NAME,
                connection_id=order.connection_id,
                request_id=order.request_id,
                idempotency_key=order.idempotency_key,
            )
        except BrokerError as e:
            # Erros de infraestrutura/saldo seguem como estão; o resto
            # vira rejeição da ordem (resposta de recusa do servidor).
            if e.code in (
                ErrorCodes.INSUFFICIENT_BALANCE,
                ErrorCodes.MARKET_CLOSED,
                ErrorCodes.ASSET_NOT_FOUND,
                ErrorCodes.CONNECTION_FAILED,
                ErrorCodes.NOT_SUPPORTED,
            ):
                raise
            if e.code == ErrorCodes.TIMEOUT:
                raise BrokerError(
                    e.message,
                    code=ErrorCodes.ORDER_TIMEOUT,
                    broker=self.BROKER_NAME,
                    original_error=e.original_error or e,
                )
            raise BrokerError(
                e.message,
                code=ErrorCodes.ORDER_REJECTED,
                broker=self.BROKER_NAME,
                original_error=e.original_error or e,
            )
        except Exception as e:
            raise BrokerError(
                f"Failed to place order: {e}",
                code=ErrorCodes.ORDER_REJECTED,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    @staticmethod
    def _extract_order_id(data: Any) -> Optional[str]:
        if isinstance(data, dict):
            for key in ("id", "deal_id", "position_id", "order_id"):
                val = data.get(key)
                if val is not None:
                    return str(val)
        elif isinstance(data, (int, float, str)) and str(data).strip():
            return str(data)
        return None

    async def cancel_order(self, order_id: str) -> None:
        """Opções não têm cancelamento (a posição pode ser fechada via
        close-position pelo fluxo de venda)."""
        self._ensure_connected()
        raise BrokerError(
            "Order cancellation not supported by Avalon (options are "
            "closed via sell/close-position)",
            code=ErrorCodes.NOT_SUPPORTED,
            broker=self.BROKER_NAME,
        )
