"""
Adapter para IQ Option
Utiliza a biblioteca iqoptionapi para conexão com a plataforma
"""
import asyncio
import os
import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

from ...core.interfaces.broker_adapter import BrokerAdapter
from ...core.models import (
    Account,
    AccountType,
    Asset,
    AssetStatus,
    AssetType,
    Balance,
    BrokerConfig,
    Candle,
    ConnectionStatus,
    OrderDirection,
    OrderRequest,
    OrderResponse,
    OrderResult,
    OrderResultType,
    OrderStatus,
)
from ...core.errors import BrokerError, ErrorCodes


class IQOptionAdapter(BrokerAdapter):
    """Adapter para IQ Option (e white-labels Quadcode, ex: Polarium)"""

    # Nome do broker nas respostas/erros. Subclasses (ex: PolariumAdapter)
    # sobrescrevem para identificar a corretora corretamente.
    BROKER_NAME = "iqoption"
    # Perfil Quadcode usado quando config["broker_profile"] não é informado
    # (None = default do quadcode_compat: env BROKER_PROFILE ou "iqoption").
    default_broker_profile: Optional[str] = None

    def __init__(self):
        self._api = None
        self._connected = False
        self._authenticated = False
        self._login_lock: asyncio.Lock = asyncio.Lock()
        self._last_order_amounts: Dict[str, float] = {}
        self._wait_result_timeout_sec = 380.0
        self._account_type = AccountType.PRACTICE
        self._subscriptions: Dict[str, Dict[str, Any]] = {}
        self._email: Optional[str] = None
        self._password: Optional[str] = None
        # Sessão white-label (Quadcode): SSID pré-extraído, host e perfil
        self._ssid: Optional[str] = None
        self._host: Optional[str] = None
        self._broker_profile: Optional[str] = None
        self._cached_balance = 0.0
        self._cached_profile = {}
        # Controle de falhas de login por e-mail (evita bloqueio de IP em cascata).
        self._failed_attempts: Dict[str, List[float]] = {}
        self._block_until: Dict[str, float] = {}
        # Cache de get_all_init_v2 (turbo/binary actives) — evita bloquear
        # ordens/assets no while-loop da lib (pode não responder na sessão longa).
        self._init_v2_cache: Optional[Dict[str, Any]] = None
        self._init_v2_cache_at: float = 0.0
        self._init_v2_lock: asyncio.Lock = asyncio.Lock()
        # Cache de get_instruments (crypto/forex/cfd) — mesmo padrão do init_v2:
        # while-loop da lib pode demorar até 10s por tipo em sessão longa.
        self._instruments_cache: Dict[str, Dict[str, Any]] = {}
        self._instruments_cache_at: float = 0.0
        self._instruments_lock: asyncio.Lock = asyncio.Lock()
        # IQ rejeita get-instruments (result=False) — cache negativo evita ~30s
        # de tentativas a cada /assets; volta a tentar após o TTL
        self._instruments_dead: bool = False
        self._instruments_dead_until: float = 0.0
        # Serializa chamadas à lib (api.candles.candles_data é global)
        self._candles_lock: asyncio.Lock = asyncio.Lock()
        # Streaming de candles em tempo real (canal candle-generated).
        # Várias inscrições do mesmo par (asset, intervalo) compartilham
        # UMA assinatura na IQ (refcount por chave "asset:intervalo_seg").
        self._stream_lock: asyncio.Lock = asyncio.Lock()
        self._streams: Dict[str, Dict[str, Any]] = {}
        self._stream_poll_task: Optional[asyncio.Task] = None
        # Task periódica: mantém cache de ativos quente e detecta queda de
        # sessão (auto-heal com backoff).
        self._refresh_task: Optional[asyncio.Task] = None
        try:
            self._refresh_interval_sec = float(os.environ.get("IQ_REFRESH_SEC", "300"))
        except ValueError:
            self._refresh_interval_sec = 300.0

    def _format_login_reason(self, reason: Optional[str]) -> str:
        """
        Traduz o motivo de falha de login da IQ Option para uma mensagem
        clara em PT-BR, preservando o detalhe original. reason pode ser
        JSON ('{"result":false,"message":"...","code":"..."}') ou texto.
        """
        raw = (reason or "").strip()
        detail = ""
        code = ""
        message = ""
        if raw:
            try:
                import json as _json
                parsed = _json.loads(raw)
                if isinstance(parsed, dict):
                    code = str(parsed.get("code", "") or "")
                    message = str(parsed.get("message", "") or "")
            except Exception:
                # texto cru da lib (ex: 'Websocket connection closed.')
                message = raw
            detail = message if message else raw

        lowered = (code + " " + message).lower()

        if ("invalid" in lowered or "wrong" in lowered or "incorrect" in lowered) and (
            "credential" in lowered or "password" in lowered or "login" in lowered
        ):
            friendly = "E-mail ou senha incorretos. NÃO tente novamente sem confirmar as credenciais — tentativas repetidas bloqueiam seu IP."
        elif "duplicate" in lowered:
            friendly = "Sessão duplicada: esta conta já está conectada em outra sessão."
        elif ("2fa" in lowered or "verify" in lowered or "sms" in lowered):
            friendly = "Verificação 2FA/por e-mail exigida pela IQ Option."
        elif "banned" in lowered or "block" in lowered:
            friendly = "Conta ou IP bloqueado pela IQ Option. Aguarde antes de tentar novamente."
        elif "too_many" in lowered or "too many" in lowered or "attempt" in lowered or "rate" in lowered or "limit" in lowered:
            friendly = "Muitas tentativas de login — IP temporariamente bloqueado. Aguarde antes de tentar."
        elif "maintenance" in lowered:
            friendly = "IQ Option em manutenção no momento."
        else:
            ws_reason = self._get_ws_error_reason()
            if raw and raw in ("Websocket connection closed.", ""):
                friendly = "Falha de rede encontra a IQ Option (WebSocket não respondeu)."
            elif ws_reason:
                friendly = f"Falha no login (WebSocket): {ws_reason}"
            else:
                friendly = "Falha no login. Verifique rede/credenciais antes de tentar novamente."

        return f"{friendly} [motivo: {detail or 'não informado pelo broker'}]" if detail else friendly

    def _get_ws_error_reason(self) -> Optional[str]:
        """Lê websocket_error_reason do estado indexado por object_id (fork victalejo)."""
        try:
            import iqoptionapi.global_value as _gv
            if isinstance(_gv.websocket_error_reason, dict):
                if self._api and getattr(self._api.api, "object_id", None) is not None:
                    return _gv.websocket_error_reason.get(self._api.api.object_id)
                return next((v for v in _gv.websocket_error_reason.values() if v), None)
            return getattr(_gv, "websocket_error_reason", None)
        except Exception:
            return None

    def _record_login_failure(self, email: Optional[str]) -> None:
        """Registra falha de login e ativa cooldown de 1h após 5 falhas."""
        if not email:
            return
        now = time.time()
        attempts = self._failed_attempts.setdefault(email, [])
        # Limpa falhas com mais de 1h
        attempts[:] = [t for t in attempts if now - t < 3600]
        attempts.append(now)
        if len(attempts) >= 5:
            self._block_until[email] = now + 3600
            print(
                f"[IQOption] cooldown ativado para {email} por 1h (5 falhas).",
                flush=True,
            )

    def _clear_login_failures(self, email: Optional[str]) -> None:
        """Limpa falhas de login após conexão bem-sucedida."""
        if not email:
            return
        self._failed_attempts.pop(email, None)
        self._block_until.pop(email, None)

    async def connect(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Conecta ao IQ Option.

        A lib iqoptionapi (fork victalejo) indexa o estado global por
        object_id/id(wss) — cada instância IQ_Option mantém SSID, balance_id,
        locks e buffers próprios. Múltiplas sessões simultâneas são suportadas.

        O lock por instância evita apenas connect() concorrente na MESMA
        instância (ex: auto-reconnect disputando com um connect manual).
        """
        async with self._login_lock:
            try:
                from .quadcode_compat import apply_patches, create_iq_option

                self._email = config.get("email")
                self._password = config.get("password")

                # Verifica cooldown de bloqueio por e-mail (evita tentativas em cascata
                # que bloqueariam o IP da VPS por 1h na corretora).
                now = time.time()
                email = config.get("email") or self._email
                if email and email in self._block_until and self._block_until[email] > now:
                    wait = int(self._block_until[email] - now)
                    raise BrokerError(
                        f"Conta ou IP bloqueado por muitas tentativas de login falhas. "
                        f"Aguarde {wait}s antes de tentar novamente.",
                        code=ErrorCodes.INVALID_CREDENTIALS,
                        broker=self.BROKER_NAME,
                    )
                # White-label Quadcode (ex: Polarium): SSID pré-extraído,
                # host e perfil do broker (ver quadcode_compat)
                self._ssid = config.get("ssid")
                self._host = config.get("host")
                self._broker_profile = (
                    config.get("broker_profile")
                    or self.default_broker_profile
                    or os.environ.get("BROKER_PROFILE")
                )
                account_type = config.get("account_type", "practice")

                if not self._ssid and (not self._email or not self._password):
                    raise BrokerError(
                        "Email and password are required (or ssid for "
                        "white-label Quadcode sessions)",
                        code=ErrorCodes.INVALID_CREDENTIALS,
                        broker=self.BROKER_NAME,
                    )

                apply_patches()
                self._api = create_iq_option(
                    email=self._email,
                    password=self._password,
                    ssid=self._ssid,
                    broker_profile=self._broker_profile,
                    host=self._host,
                )

                # Connect - roda em background thread, o while loop da lib
                # pode demorar mas vai completar quando o WebSocket receber dados.
                # CAPTURA o retorno (ok, reason): o motivo real de falha de
                # login vem aqui (senha errada, conta bloqueada, 2FA etc.) e
                # NÃO pode ser descartado — evita retries cegos que bloqueiam
                # o IP na corretora.
                connect_ok = None
                connect_reason: Optional[str] = None
                try:
                    _ok, _reason = await asyncio.wait_for(
                        asyncio.to_thread(self._api.connect),
                        timeout=30.0,
                    )
                    connect_ok = _ok
                    connect_reason = _reason if isinstance(_reason, str) else None
                except asyncio.TimeoutError:
                    # Timeout nos while loops internos, mas o WebSocket pode estar conectado
                    pass

                if connect_ok is False:
                    # Login negado pelo broker — surface o motivo real
                    self._api = None
                    self._connected = False
                    self._authenticated = False
                    reason = self._format_login_reason(connect_reason)
                    print(f"[IQOption] login negado: {reason}", flush=True)
                    # Registra falha para cooldown por e-mail.
                    self._record_login_failure(email)
                    raise BrokerError(
                        reason,
                        code=ErrorCodes.INVALID_CREDENTIALS,
                        broker=self.BROKER_NAME,
                    )

                # Verificar se está conectado
                try:
                    is_connected = await asyncio.wait_for(
                        asyncio.to_thread(self._api.check_connect),
                        timeout=5.0,
                    )
                    if not is_connected:
                        self._api = None
                        self._connected = False
                        self._authenticated = False
                        reason = self._format_login_reason(None)
                        raise BrokerError(
                            reason,
                            code=ErrorCodes.CONNECTION_FAILED,
                            broker=self.BROKER_NAME,
                        )
                except asyncio.TimeoutError:
                    self._api = None
                    self._connected = False
                    self._authenticated = False
                    raise BrokerError(
                        "Connection check timeout: IQ Option não confirmou o WebSocket em 30s.",
                        code=ErrorCodes.TIMEOUT,
                        broker=self.BROKER_NAME,
                    )

                self._connected = True
                self._authenticated = True

                balance_mode = self._resolve_balance_mode(account_type)
                # change_balance depende do profile WS (get_profile_ansyc) que
                # chega de forma assíncrona logo após o login — tentar 3x com
                # backoff para não falhar por race de settle.
                switched = False
                last_err: Optional[Exception] = None
                for attempt in range(3):
                    try:
                        await asyncio.wait_for(
                            asyncio.to_thread(self._api.change_balance, balance_mode),
                            timeout=10.0,
                        )
                        switched = True
                        break
                    except Exception as e:
                        last_err = e
                        print(f"[IQOption] change_balance({balance_mode}) tentativa {attempt + 1}/3 falhou: {e!r}", flush=True)
                        await asyncio.sleep(2.0 * (attempt + 1))
                if not switched:
                    raise BrokerError(
                        f"Failed to switch to {balance_mode} account",
                        code=ErrorCodes.CONNECTION_FAILED,
                        broker=self.BROKER_NAME,
                        original_error=last_err,
                    )

                self._account_type = AccountType(account_type)
                # Limpa falhas de login após conexão bem-sucedida
                self._clear_login_failures(self._email)

                # Aquece cache de ativos logo após o login — sessões longas
                # podem não responder a get-initialization-data de novo.
                try:
                    import time as _time
                    warm = await asyncio.wait_for(
                        asyncio.to_thread(self._api.get_all_init_v2, 0.2),
                        timeout=10.0,
                    )
                    if isinstance(warm, dict) and warm:
                        self._init_v2_cache = warm
                        self._init_v2_cache_at = _time.time()
                    print(
                        f"[IQOption] init_v2 warmup "
                        f"{'ok' if self._init_v2_cache else 'falhou'}",
                        flush=True,
                    )
                except Exception as e:
                    print(f"[IQOption] init_v2 warmup skip: {e!r}", flush=True)

                # Task periódica: refresh de ativos + auto-heal da sessão
                self._start_refresh_task()

                return {
                    "status": ConnectionStatus.READY.value,
                    "broker": self.BROKER_NAME,
                    "account_type": account_type,
                    "balance_mode": balance_mode,
                    "message": "Connected successfully",
                }

            except ImportError:
                raise BrokerError(
                    "iqoptionapi library not installed. Run: pip install iqoptionapi",
                    code=ErrorCodes.NOT_SUPPORTED,
                    broker=self.BROKER_NAME,
                )
            except BrokerError:
                raise
            except Exception as e:
                # Clean up on error
                self._api = None
                self._connected = False
                self._authenticated = False
                raise BrokerError(
                    self._format_connect_error(e),
                    code=ErrorCodes.CONNECTION_FAILED,
                    broker=self.BROKER_NAME,
                    original_error=e,
                )

    async def disconnect(self) -> None:
        """Desconecta do IQ Option"""
        await self._stop_refresh_task()
        await self._stop_stream_poll_task()
        if self._api:
            try:
                await asyncio.to_thread(self._api.disconnect)
            except Exception:
                pass
            finally:
                self._api = None
                self._connected = False
                self._authenticated = False
                self._subscriptions.clear()
                self._streams.clear()
                self._init_v2_cache = None
                self._init_v2_cache_at = 0.0

    # ------------------------------------------------------------------
    # Task periódica: refresh de ativos + auto-heal
    # ------------------------------------------------------------------

    def _start_refresh_task(self) -> None:
        """Cria (se necessário) a task de refresh/auto-heal da sessão."""
        if self._refresh_task and not self._refresh_task.done():
            return
        self._refresh_task = asyncio.create_task(self._assets_refresh_loop())

    async def _stop_refresh_task(self) -> None:
        """Cancela a task de refresh (usado no disconnect/shutdown)."""
        task = self._refresh_task
        self._refresh_task = None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def _assets_refresh_loop(self) -> None:
        """
        Loop periódico (intervalo via env IQ_REFRESH_SEC, padrão 300s):
        - mantém o cache de ativos quente (fetch forçado a cada tick);
        - verifica a saúde do WebSocket (check_connect) e reconecta com
          backoff quando a sessão cai (auto-heal).
        Desiste após MAX_HEAL_ATTEMPTS falhas seguidas — reconexão manual.
        """
        import time as _time

        max_heal_attempts = 5
        failures = 0
        print(
            f"[IQOption] refresh task iniciada (intervalo={self._refresh_interval_sec:.0f}s)",
            flush=True,
        )
        try:
            while True:
                # Backoff progressivo em falhas; base no sucesso.
                if failures == 0:
                    wait = self._refresh_interval_sec
                else:
                    wait = min(60.0 * (2 ** min(failures - 1, 3)), 600.0)
                await asyncio.sleep(wait)

                if not self._email or not self._password:
                    # Desconectado manualmente / sem credenciais — encerra.
                    break

                try:
                    alive = False
                    if self._api and self._connected:
                        try:
                            alive = bool(
                                await asyncio.wait_for(
                                    asyncio.to_thread(self._api.check_connect),
                                    timeout=5.0,
                                )
                            )
                        except Exception:
                            alive = False

                    if alive:
                        failures = 0
                        # Sessão OK: atualiza cache de ativos (max_age=0 força
                        # fetch novo; o lock coalescing evita rajadas).
                        await self._fetch_init_v2(timeout_sec=8.0, max_age_sec=0.0)
                        print(
                            f"[IQOption] refresh task: cache de ativos atualizado "
                            f"({_time.strftime('%H:%M:%S')})",
                            flush=True,
                        )
                    else:
                        failures += 1
                        if failures > max_heal_attempts:
                            print(
                                "[IQOption] auto-heal desistiu após 5 tentativas — "
                                "reconecte manualmente",
                                flush=True,
                            )
                            break
                        print(
                            f"[IQOption] auto-heal: sessão inativa, reconectando "
                            f"(tentativa {failures}/{max_heal_attempts})",
                            flush=True,
                        )
                        await self._heal_reconnect()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    failures += 1
                    print(
                        f"[IQOption] refresh task erro ({failures}): {e!r}",
                        flush=True,
                    )
                    if failures > max_heal_attempts:
                        print(
                            "[IQOption] refresh task desistiu após erros seguidos",
                            flush=True,
                        )
                        break
        except asyncio.CancelledError:
            print("[IQOption] refresh task cancelada", flush=True)
            raise

    def _session_config(self, account_type: str) -> Dict[str, Any]:
        """Config de connect() para auto-heal/reconnect — preserva ssid,
        host e perfil Quadcode usados na sessão original."""
        config: Dict[str, Any] = {
            "email": self._email,
            "password": self._password,
            "account_type": account_type,
        }
        if self._ssid:
            config["ssid"] = self._ssid
        if self._host:
            config["host"] = self._host
        if self._broker_profile:
            config["broker_profile"] = self._broker_profile
        return config

    async def _heal_reconnect(self) -> None:
        """Derruba a sessão morta e reconecta com as credenciais em cache."""
        if not self._ssid and not (self._email and self._password):
            return
        if self._api:
            try:
                await asyncio.to_thread(self._api.disconnect)
            except Exception:
                pass
            self._api = None
            self._connected = False
            self._authenticated = False
        account_type = (
            self._account_type.value
            if hasattr(self._account_type, "value")
            else str(self._account_type or "practice")
        )
        try:
            await self.connect(self._session_config(account_type))
            print("[IQOption] auto-heal: reconectado com sucesso", flush=True)
        except Exception as e:
            print(f"[IQOption] auto-heal falhou: {e!r}", flush=True)
            raise

    async def get_status(self) -> Dict[str, Any]:
        """
        Obtém status da conexão

        Returns:
            Status atual
        """
        if not self._api:
            return {"status": ConnectionStatus.DISCONNECTED.value}

        try:
            is_connected = await asyncio.to_thread(self._api.check_connect)
            return {
                "status": ConnectionStatus.READY.value if is_connected else ConnectionStatus.DISCONNECTED.value,
                "broker": self.BROKER_NAME,
                "account_type": self._account_type.value,
            }
        except Exception as e:
            return {
                "status": ConnectionStatus.ERROR.value,
                "error": str(e),
            }

    async def get_account(self) -> Account:
        """Obtém informações da conta"""
        self._ensure_connected()

        try:
            profile_msg = None
            try:
                profile_msg = self._api.api.profile.msg
            except Exception:
                pass

            if profile_msg:
                # profile.msg = {isSuccessful, message, result: {id, currency, ...}}
                result = profile_msg.get("result")
                if not isinstance(result, dict):
                    result = {}
                acc_id = result.get("id") or profile_msg.get("id") or ""
                currency = result.get("currency") or profile_msg.get("currency") or "USD"
                return Account(
                    id=str(acc_id),
                    broker=self.BROKER_NAME,
                    type=self._account_type,
                    currency=currency,
                    status=ConnectionStatus.READY,
                )

            return Account(
                id="",
                broker=self.BROKER_NAME,
                type=self._account_type,
                currency="USD",
                status=ConnectionStatus.READY,
            )
        except Exception as e:
            raise BrokerError(
                f"Failed to get account: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def get_balance(self) -> Balance:
        """Obtém saldo da conta - lê do cache do WebSocket"""
        self._ensure_connected()
        await self._ensure_live_session()

        try:
            amount = None
            try:
                # get_balance() tem while-loops da lib sem proteção — race com
                # timeout próprio para não travar a rota quando a ws cai
                raw_balance = await asyncio.wait_for(
                    asyncio.to_thread(self._api.get_balance),
                    timeout=15.0,
                )
                if raw_balance and isinstance(raw_balance, (int, float)):
                    amount = float(raw_balance)
            except Exception:
                pass

            # Fallback: tentar leitura do cache do WebSocket se disponivel
            if amount is None:
                try:
                    import iqoptionapi.global_value as gv
                    raw = self._api.api.balances_raw
                    if raw is not None:
                        oid = getattr(self._api.api, "object_id", None)
                        if isinstance(gv.balance_id, dict) and oid is not None:
                            current_balance_id = gv.balance_id.get(oid)
                        else:
                            current_balance_id = gv.balance_id
                        for bal in raw.get("msg", []):
                            if bal["id"] == current_balance_id:
                                amount = float(bal["amount"])
                                break
                except Exception:
                    pass

            return Balance(
                available=amount if amount is not None else 0.0,
                currency="USD",
                total=amount if amount is not None else 0.0,
                updated_at=datetime.utcnow(),
            )
        except Exception as e:
            raise BrokerError(
                f"Failed to get balance: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def _fetch_init_v2(
        self, timeout_sec: float = 8.0, max_age_sec: float = 90.0, force: bool = False
    ) -> Optional[Dict[str, Any]]:
        """
        Obtém turbo/binary actives com cache TTL.

        get_all_init_v2 usa while-loop na lib — em sessões longas a resposta
        "initialization-data" pode nunca chegar e o wait estoura. Cache
        evita travar /assets e place_order (antes: 25s por ordem).
        """
        import time as _time

        async with self._init_v2_lock:
            now = _time.time()
            if (
                not force
                and self._init_v2_cache is not None
                and (now - self._init_v2_cache_at) < max_age_sec
            ):
                return self._init_v2_cache

            if not self._api:
                return self._init_v2_cache

            try:
                data = await asyncio.wait_for(
                    asyncio.to_thread(self._api.get_all_init_v2, 0.2),
                    timeout=timeout_sec,
                )
            except asyncio.TimeoutError:
                # Mantém cache anterior se houver (stale better than nothing)
                return self._init_v2_cache

            if isinstance(data, dict) and data:
                self._init_v2_cache = data
                self._init_v2_cache_at = now
                return data
            return self._init_v2_cache

    def _get_instruments_once(
        self, itype: str, timeout: float = 10.0
    ) -> Optional[Dict[str, Any]]:
        """
        Uma tentativa de get-instruments SEM o while-loop perigoso da
        stable_api (spin + connect() em falha). Usa send_websocket_request
        direto, com request_id próprio, várias variantes de payload e
        janela limitada por variante. Retorna o dict ou None.
        """
        import time as _t

        base = getattr(self._api, "api", None)
        if base is None:
            return None
        # IQOptionAPI (api.py) expõe send_websocket_request/instruments/
        # result; o wrapper stable_api.IQ_Option não expõe.
        api = base
        variants = [
            ("v4+rid", {"type": itype, "is_regulated": 1}, "4.0", True),
            ("v5+rid", {"type": itype, "is_regulated": 1}, "5.0", True),
            (
                "v4+reg",
                {"type": itype, "is_regulated": 1, "is_buyback": 1},
                "4.0",
                True,
            ),
            ("v4-rid", {"type": itype}, "4.0", False),
        ]
        per_variant = max(2.0, timeout / max(1, len(variants)))
        saw_reject = False

        for label, body, version, use_rid in variants:
            t0 = _t.time()
            rid = f"ins-{itype}-{_t.time_ns()}" if use_rid else ""
            try:
                api.instruments = None
                api.send_websocket_request(
                    "sendMessage",
                    {
                        "name": "get-instruments",
                        "version": version,
                        "body": body,
                    },
                    request_id=rid,
                )
            except Exception as exc:  # noqa: BLE001
                print(
                    f"[IQOption] instruments/{itype} [{label}] erro: {exc!r}",
                    flush=True,
                )
                continue
            while api.instruments is None and _t.time() - t0 < per_variant:
                # resposta definitiva chegou (True/False) → não espera mais
                if use_rid and api.result.get(rid) is not None:
                    break
                _t.sleep(0.05)
            elapsed = _t.time() - t0
            result = api.result.get(rid) if use_rid else None
            if result is False:
                saw_reject = True
            data = api.instruments
            if isinstance(data, dict) and data:
                print(
                    f"[IQOption] instruments/{itype} [{label}] ok em "
                    f"{elapsed:.1f}s",
                    flush=True,
                )
                return data
            print(
                f"[IQOption] instruments/{itype} [{label}] sem payload em "
                f"{elapsed:.1f}s result={result}",
                flush=True,
            )
        if saw_reject:
            # IQ recusou get-instruments (conta sem esse recurso / API mudou)
            self._instruments_dead = True
        return None

    async def _fetch_instruments(
        self, timeout_sec: float = 10.0, max_age_sec: float = 90.0
    ) -> Dict[str, Dict[str, Any]]:
        """
        Catálogo dinâmico crypto/forex/cfd com cache TTL + cache negativo.

        IQ recusou get-instruments nesta conta (result=False); o cache
        negativo (_instruments_dead) pula a tentativa por 6h. Nunca
        derruba /assets.
        """
        import time as _time

        async with self._instruments_lock:
            now = _time.time()
            if now < self._instruments_dead_until:
                return self._instruments_cache
            if self._instruments_dead:
                # TTL do cache negativo expirou — volta a tentar
                self._instruments_dead = False
            if self._instruments_cache and (
                now - self._instruments_cache_at
            ) < max_age_sec:
                return self._instruments_cache

            if not self._api:
                return self._instruments_cache

            merged: Dict[str, Dict[str, Any]] = dict(self._instruments_cache)
            fetched = False
            for itype in ("crypto", "forex", "cfd"):
                if self._instruments_dead:
                    break
                try:
                    data = await asyncio.to_thread(
                        self._get_instruments_once, itype, timeout_sec
                    )
                except Exception:
                    # falha inesperada — mantém o que já temos
                    continue
                if not isinstance(data, dict):
                    continue
                entries = data.get("instruments")
                if not isinstance(entries, list):
                    continue
                for ins in entries:
                    if not isinstance(ins, dict):
                        continue
                    # 'id' é o nome do ativo; 'active_id' o id numérico da IQ
                    name = str(ins.get("id") or ins.get("name") or "").strip()
                    if not name:
                        continue
                    merged[name] = {"type": itype, "ins": ins}
                    fetched = True

            if fetched:
                self._instruments_cache = merged
                self._instruments_cache_at = now
            if self._instruments_dead:
                self._instruments_dead_until = now + 21600.0
                print(
                    "[IQOption] get-instruments recusado pela IQ — "
                    "catálogo CFD indisponível, nova tentativa em 6h",
                    flush=True,
                )
            return self._instruments_cache

    async def get_assets(self) -> List[Asset]:
        """
        Lista ativos disponíveis

        Returns:
            Lista de ativos
        """
        self._ensure_connected()

        try:
            # get_all_open_time(polling) trava no bucket digital (bug da lib).
            # get_all_init_v2 com cache evita bloqueio em sessão longa.
            assets = []
            seen: Dict[str, Asset] = {}
            all_assets = await self._fetch_init_v2(timeout_sec=8.0)
            if not getattr(self, "_v2_keys_logged", False) and isinstance(
                all_assets, dict
            ):
                _summary = {
                    k: (
                        len(v.get("actives", {}))
                        if isinstance(v, dict)
                        and isinstance(v.get("actives"), dict)
                        else type(v).__name__
                    )
                    for k, v in all_assets.items()
                }
                print(f"[IQOption] init_v2 buckets: {_summary}", flush=True)
                self._v2_keys_logged = True

            # Agregar buckets turbo/binary/blitz (OTC e mercado regular).
            # Blitz é o mercado de curto prazo atual (M1-M5); binary = Digital.
            bucket_types = {
                "turbo": AssetType.TURBO,
                "binary": AssetType.BINARY,
                "blitz": AssetType.BLITZ,
            }
            if isinstance(all_assets, dict):
                for bucket, bucket_type in bucket_types.items():
                    block = all_assets.get(bucket)
                    if not isinstance(block, dict):
                        continue
                    entries = block.get("actives")
                    if not isinstance(entries, dict):
                        continue
                    for _aid, active in entries.items():
                        if not isinstance(active, dict):
                            continue
                        raw_name = str(active.get("name", "") or "")
                        symbol = raw_name.split(".")[-1] if raw_name else ""
                        if not symbol:
                            continue
                        is_open = bool(active.get("enabled")) and not bool(
                            active.get("is_suspended")
                        )
                        try:
                            active_id = int(_aid)
                        except (TypeError, ValueError):
                            active_id = None
                        existing = seen.get(symbol)
                        if existing is None:
                            seen[symbol] = Asset(
                                symbol=symbol,
                                name=symbol,
                                type=bucket_type,
                                status=AssetStatus.OPEN
                                if is_open
                                else AssetStatus.CLOSED,
                                active_id=active_id,
                                payout=0,
                                min_amount=1,
                                max_amount=1000,
                                expiration=[1, 5],
                            )
                        elif is_open:
                            seen[symbol] = Asset(
                                symbol=symbol,
                                name=symbol,
                                type=existing.type,
                                status=AssetStatus.OPEN,
                                active_id=existing.active_id
                                if existing.active_id is not None
                                else active_id,
                                payout=existing.payout,
                                min_amount=1,
                                max_amount=1000,
                                expiration=[1, 5],
                            )

            # Catálogo dinâmico crypto/forex/cfd — sem open-time por ativo,
            # status fica 'unknown' (UI mostra n/d).
            for name, meta in (await self._fetch_instruments()).items():
                if not name or name in seen:
                    continue
                raw = meta.get("ins") if isinstance(meta, dict) else None
                active_id = None
                if isinstance(raw, dict):
                    try:
                        active_id = int(raw.get("active_id"))
                    except (TypeError, ValueError):
                        active_id = None
                itype = str(meta.get("type", "") or "") if isinstance(meta, dict) else ""
                asset_type = getattr(AssetType, itype.upper(), None) if itype else None
                seen[name] = Asset(
                    symbol=name,
                    name=name,
                    type=asset_type if asset_type is not None else AssetType.BINARY,
                    status=AssetStatus.UNKNOWN,
                    active_id=active_id,
                    payout=0,
                    min_amount=1,
                    max_amount=1000,
                    expiration=[1, 5],
                )

            assets = list(seen.values())
            return assets

        except Exception as e:
            raise BrokerError(
                f"Failed to get assets: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def get_asset(self, symbol: str) -> Asset:
        """
        Obtém informações de um ativo específico

        Args:
            symbol: Símbolo do ativo

        Returns:
            Dados do ativo
        """
        self._ensure_connected()

        try:
            data = await self._get_asset_data(symbol)
            if isinstance(data, dict):
                return Asset(
                    symbol=symbol,
                    name=symbol,
                    type=AssetType.BINARY,
                    status=AssetStatus.OPEN if data.get("open", False) else AssetStatus.CLOSED,
                    payout=data.get("payout", 0),
                    min_amount=1,
                    max_amount=1000,
                    expiration=[1, 5],
                )

            # Fallback: catálogo dinâmico (crypto/forex/cfd) — sem open-time
            # por símbolo, status desconhecido (UI exibe n/d).
            meta = (await self._fetch_instruments()).get(symbol)
            if isinstance(meta, dict):
                raw = meta.get("ins")
                active_id = None
                if isinstance(raw, dict):
                    try:
                        active_id = int(raw.get("active_id"))
                    except (TypeError, ValueError):
                        active_id = None
                itype = str(meta.get("type", "") or "")
                asset_type = (
                    getattr(AssetType, itype.upper(), None) if itype else None
                )
                return Asset(
                    symbol=symbol,
                    name=symbol,
                    type=asset_type if asset_type is not None else AssetType.BINARY,
                    status=AssetStatus.UNKNOWN,
                    active_id=active_id,
                    payout=0,
                    min_amount=1,
                    max_amount=1000,
                    expiration=[1, 5],
                )

            raise BrokerError(
                f"Asset {symbol} not found",
                code=ErrorCodes.ASSET_NOT_FOUND,
                broker=self.BROKER_NAME,
            )

        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get asset: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    def _get_candles_once(
        self, active_id: int, interval: int, count: int, end_time: int
    ) -> Optional[List[Dict[str, Any]]]:
        """
        get-candles SEM o while-loop da stable_api (busy-wait infinito +
        connect() em falha — cada connect() conta para o rate limit de
        login da IQ e bloqueia o IP por 60min). Envia o pedido direto no
        WebSocket e espera com polling + timeout de 20s.
        """
        import time as _t

        if not self._api:
            return None
        api_raw = self._api.api
        try:
            api_raw.candles.candles_data = None
            api_raw.getcandles(
                int(active_id), int(interval), int(count), int(end_time)
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[IQOption] get-candles envio falhou: {exc!r}", flush=True)
            return None
        deadline = _t.time() + 20.0
        while _t.time() < deadline:
            data = api_raw.candles.candles_data
            if data is not None:
                return data
            _t.sleep(0.05)
        return None

    def _sync_actives_from_v2(self) -> None:
        """
        Popula iqoptionapi.constants.ACTIVES a partir do cache do init_v2
        (buckets turbo/binary/blitz). A lib só preenche ACTIVES via
        get_instruments/get_all_init (indisponíveis neste fluxo); sem o
        mapeamento, stable_api.get_candles/buy lancam KeyError e o while
        da lib chama connect() em loop infinito (busy-wait, sem resposta).
        """
        data = self._init_v2_cache
        if not isinstance(data, dict):
            return
        import iqoptionapi.constants as _OP

        for bucket in ("turbo", "binary", "blitz"):
            block = data.get(bucket)
            if not isinstance(block, dict):
                continue
            entries = block.get("actives")
            if not isinstance(entries, dict):
                continue
            for _aid, active in entries.items():
                if not isinstance(active, dict):
                    continue
                raw_name = str(active.get("name", "") or "")
                symbol = raw_name.split(".")[-1] if raw_name else ""
                if not symbol:
                    continue
                try:
                    active_id = int(_aid)
                except (TypeError, ValueError):
                    continue
                _OP.ACTIVES.setdefault(symbol, active_id)

    async def get_candles(
        self, asset: str, timeframe: int, count: int, end_time: Optional[int] = None
    ) -> List[Candle]:
        """
        Obtém candles históricos

        Args:
            asset: Ativo
            timeframe: Timeframe em minutos
            count: Quantidade de candles
            end_time: Timestamp final (epoch segundos). Se None, usa o relógio
                do servidor IQ — com fallback para o relógio local quando o
                timeSync ainda não sincronizou (server_timestamp None).

        Returns:
            Lista de candles
        """
        self._ensure_connected()

        try:
            # Converter timeframe para segundos
            interval = timeframe * 60

            # Garante mapeamento symbol -> active_id (senão a lib cai
            # em KeyError + connect() em loop e nunca responde)
            if not self._init_v2_cache:
                await self._fetch_init_v2(timeout_sec=8.0)
            self._sync_actives_from_v2()
            import iqoptionapi.constants as _OP
            if asset not in _OP.ACTIVES:
                raise BrokerError(
                    f"Ativo {asset} indisponível nesta conta "
                    "(ausente do catálogo IQ)",
                    code=ErrorCodes.ASSET_NOT_FOUND,
                    broker=self.BROKER_NAME,
                )

            # Obter timestamp final
            if end_time is None:
                import time as _time

                try:
                    end_time = await asyncio.to_thread(self._api.get_server_timestamp)
                except Exception:
                    # timesync.server_timestamp None → None / 1000 (TypeError);
                    # timeSync ainda não recebido → AttributeError
                    end_time = None
                # None ou timestamp implausível (antes de 2001) → relógio local
                if not isinstance(end_time, (int, float)) or end_time < 1_000_000_000:
                    end_time = int(_time.time())

            # Obter candles: polling próprio com timeout (sem o busy-wait
            # infinito nem connect() em loop da stable_api)
            async with self._candles_lock:
                active_id = _OP.ACTIVES[asset]
                candles_data = await asyncio.to_thread(
                    self._get_candles_once,
                    active_id,
                    interval,
                    count,
                    end_time,
                )
            if candles_data is None:
                raise BrokerError(
                    f"Timeout: IQ Option não respondeu candles de "
                    f"{asset} em 20s",
                    code=ErrorCodes.UNKNOWN_ERROR,
                    broker=self.BROKER_NAME,
                )

            candles = []
            if candles_data:
                for candle in candles_data:
                    candles.append(
                        Candle(
                            asset=asset,
                            timeframe=f"M{timeframe}",
                            timestamp=candle.get("from", 0),
                            open=candle.get("open", 0),
                            high=candle.get("max", 0),
                            low=candle.get("min", 0),
                            close=candle.get("close", 0),
                            volume=candle.get("volume", None),
                        )
                    )

            return candles

        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get candles: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    # ------------------------------------------------------------------
    # Streaming de candles em tempo real (canal candle-generated)
    # ------------------------------------------------------------------

    # Velas mantidas por par no dict realtime da lib (dict_queue_add)
    _STREAM_MAXDICT = 300
    # Espera pela 1ª vela confirmada (mesmo prazo da stable_api)
    _STREAM_CONFIRM_SEC = 15.0

    def _stream_key(self, asset: str, interval: int) -> str:
        return f"{asset}:{interval}"

    def _start_stream_sync(self, active: str, size: int) -> bool:
        """
        Envia subscribeMessage (candle-generated) e aguarda a 1ª vela.

        Executa em thread via to_thread (o loop da lib é bloqueante).
        Diferente da stable_api.start_candles_stream, NÃO usa o
        get_candles da lib (busy-wait infinito com connect() em falha —
        cada connect() conta para o rate limit de login da IQ) nem
        faz seed de histórico: o dict realtime enche com os próximos
        ticks.

        Returns:
            True se a lib confirmou (candle_generated_check),
            False se enviado mas sem confirmação no prazo (o caller
            pode cair para fallback REST).
        """
        import time as _t

        import iqoptionapi.constants as _OP

        api_raw = self._api.api
        # maxdict ANTES do subscribe: dict_queue_add faz int < maxdict e o
        # defaultdict devolveria dict (TypeError em toda mensagem recebida).
        api_raw.real_time_candles_maxdict_table[str(active)][int(size)] = (
            self._STREAM_MAXDICT
        )
        # Registro para o re_subscribe_stream() do connect() da lib
        # (formatação idêntica à da stable_api: "ACTIVE,tamanho").
        list_key = f"{active},{size}"
        if list_key not in self._api.subscribe_candle:
            self._api.subscribe_candle.append(list_key)

        deadline = _t.time() + self._STREAM_CONFIRM_SEC
        while _t.time() < deadline:
            try:
                if api_raw.candle_generated_check[str(active)][int(size)] is True:
                    return True
            except Exception:
                pass
            try:
                api_raw.subscribe(_OP.ACTIVES[active], size)
            except Exception as exc:
                raise BrokerError(
                    f"Falha ao assinar stream de candles de {active}: {exc}",
                    code=ErrorCodes.WEBSOCKET_ERROR,
                    broker=self.BROKER_NAME,
                    original_error=exc,
                )
            _t.sleep(1.0)
        return False

    def _stop_stream_sync(self, active: str, size: int) -> None:
        """Encerra a assinatura candle-generated (sem loops da stable_api)."""
        import iqoptionapi.constants as _OP

        api_raw = self._api.api
        list_key = f"{active},{size}"
        try:
            if list_key in self._api.subscribe_candle:
                self._api.subscribe_candle.remove(list_key)
        except Exception:
            pass
        try:
            api_raw.candle_generated_check[str(active)][int(size)] = {}
        except Exception:
            pass
        try:
            api_raw.unsubscribe(_OP.ACTIVES[active], size)
        except Exception:
            pass

    def _read_realtime_msg_sync(
        self, active: str, size: int
    ) -> Optional[Dict[str, Any]]:
        """Lê a vela mais recente do dict realtime da lib (leitura de dict)."""
        try:
            table = self._api.api.real_time_candles[str(active)][int(size)]
            if not table:
                return None
            latest = table[max(table.keys())]
            return latest if isinstance(latest, dict) else None
        except Exception:
            return None

    @staticmethod
    def _msg_to_candle(
        asset: str, timeframe: int, msg: Dict[str, Any]
    ) -> Optional[Candle]:
        """
        Converte o payload candle-generated em Candle. Os campos variam
        entre canais (ex.: candles-generated usa "value" no lugar de
        "close" e "max"/"min" como no histórico) — cada um tem fallback.
        """
        try:
            close = msg.get("close")
            if close is None:
                close = msg.get("value")
            if close is None:
                return None
            high = msg.get("max")
            if high is None:
                high = msg.get("high")
            low = msg.get("min")
            if low is None:
                low = msg.get("low")
            raw_volume = msg.get("volume")
            return Candle(
                asset=asset,
                timeframe=f"M{timeframe}",
                timestamp=int(msg.get("from", 0) or 0),
                open=float(msg.get("open", 0) or 0),
                high=float(high or 0),
                low=float(low or 0),
                close=float(close),
                volume=float(raw_volume) if raw_volume is not None else None,
            )
        except Exception:
            return None

    def _ensure_stream_poll_task(self) -> None:
        """Cria (se necessário) a task que lê velas realtime e dispara callbacks."""
        if self._stream_poll_task and not self._stream_poll_task.done():
            return
        self._stream_poll_task = asyncio.create_task(self._stream_poll_loop())

    async def _stop_stream_poll_task(self) -> None:
        """Cancela a task de polling de velas realtime (disconnect/shutdown)."""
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
        A cada 0.4s lê o dict realtime da lib e dispara os callbacks das
        inscrições ativas quando a vela muda (timestamp, close, high, low).
        A push chega pela thread do websocket-client da lib; aqui só
        fazemos leitura de dict — nada bloqueia o event loop. Encerra sozinha
        quando não há inscrições de stream ativas.
        """
        try:
            while True:
                await asyncio.sleep(0.4)
                subs = [
                    s
                    for s in self._subscriptions.values()
                    if s.get("active") and s.get("stream")
                ]
                if not subs:
                    break
                for sub in subs:
                    try:
                        asset = sub["asset"]
                        timeframe = int(sub["timeframe"])
                        msg = self._read_realtime_msg_sync(
                            asset, timeframe * 60
                        )
                        if not msg:
                            continue
                        candle = self._msg_to_candle(asset, timeframe, msg)
                        if candle is None or candle.timestamp <= 0:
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
                        print(f"[IQOption] stream callback falhou: {exc!r}", flush=True)
        except asyncio.CancelledError:
            pass

    async def subscribe_candles(
        self, asset: str, timeframe: int, callback: Callable
    ) -> str:
        """
        Inscreve-se para receber candles em tempo real (candle-generated).

        Args:
            asset: Ativo (ex.: EURUSD-OTC)
            timeframe: Timeframe em minutos (1, 5, 15, 30…)
            callback: Chamado com um Candle a cada atualização. Pode ser
                síncrono ou async (o retorno awaitable é aguardado).

        Returns:
            ID da inscrição (para unsubscribe_candles)
        """
        self._ensure_connected()

        try:
            interval = int(timeframe) * 60
            # Tamanhos aceitos pelo canal (stable_api.size, em segundos)
            if interval not in getattr(self._api, "size", []):
                raise BrokerError(
                    f"Timeframe {timeframe}min não suportado pelo stream da "
                    f"IQ Option (intervalos válidos em segundos: "
                    f"{getattr(self._api, 'size', [])})",
                    code=ErrorCodes.NOT_SUPPORTED,
                    broker=self.BROKER_NAME,
                )
            # Garante mapeamento symbol -> active_id (senão KeyError no canal)
            if not self._init_v2_cache:
                await self._fetch_init_v2(timeout_sec=8.0)
            self._sync_actives_from_v2()
            import iqoptionapi.constants as _OP

            if asset not in _OP.ACTIVES:
                raise BrokerError(
                    f"Ativo {asset} indisponível nesta conta "
                    "(ausente do catálogo IQ)",
                    code=ErrorCodes.ASSET_NOT_FOUND,
                    broker=self.BROKER_NAME,
                )

            subscription_id = str(uuid4())
            key = self._stream_key(asset, interval)
            async with self._stream_lock:
                entry = self._streams.get(key)
                if not entry or not entry.get("started"):
                    confirmed = await asyncio.wait_for(
                        asyncio.to_thread(self._start_stream_sync, asset, interval),
                        timeout=self._STREAM_CONFIRM_SEC + 25.0,
                    )
                    entry = self._streams.setdefault(
                        key, {"refs": 0, "started": False, "confirmed": False}
                    )
                    entry["started"] = True
                    entry["confirmed"] = bool(confirmed)
                    if not confirmed:
                        print(
                            f"[IQOption] stream {asset} M{timeframe}: assinatura "
                            "enviada sem confirmação da 1ª vela (mercado "
                            "parado?) — dados podem atrasar até o próximo tick",
                            flush=True,
                        )
                entry["refs"] = int(entry.get("refs", 0)) + 1
                self._subscriptions[subscription_id] = {
                    "asset": asset,
                    "timeframe": timeframe,
                    "callback": callback,
                    "active": True,
                    "stream": True,
                    "last": None,
                }
                self._ensure_stream_poll_task()
            return subscription_id

        except BrokerError:
            raise
        except asyncio.TimeoutError:
            raise BrokerError(
                f"Timeout ao iniciar stream de candles de {asset}",
                code=ErrorCodes.TIMEOUT,
                broker=self.BROKER_NAME,
            )
        except KeyError as exc:
            raise BrokerError(
                f"Ativo {asset} ausente do catálogo IQ: {exc}",
                code=ErrorCodes.ASSET_NOT_FOUND,
                broker=self.BROKER_NAME,
                original_error=exc,
            )
        except Exception as e:
            raise BrokerError(
                f"Failed to subscribe candles: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def unsubscribe_candles(self, subscription_id: str) -> None:
        """
        Cancela inscrição de candles. A assinatura na IQ só é encerrada
        quando a última inscrição do par (refcount) é removida.

        Args:
            subscription_id: ID da inscrição
        """
        async with self._stream_lock:
            sub = self._subscriptions.pop(subscription_id, None)
            if not sub or not sub.get("stream"):
                return
            sub["active"] = False
            interval = int(sub["timeframe"]) * 60
            key = self._stream_key(sub["asset"], interval)
            entry = self._streams.get(key)
            if entry:
                entry["refs"] = int(entry.get("refs", 0)) - 1
                if entry["refs"] <= 0:
                    self._streams.pop(key, None)
                    if self._api and self._connected:
                        try:
                            await asyncio.wait_for(
                                asyncio.to_thread(
                                    self._stop_stream_sync, sub["asset"], interval
                                ),
                                timeout=10.0,
                            )
                        except Exception:
                            pass
            still_streaming = any(
                s.get("stream") and s.get("active")
                for s in self._subscriptions.values()
            )
        if not still_streaming:
            await self._stop_stream_poll_task()

    async def read_realtime_candle(
        self, asset: str, timeframe: int
    ) -> Optional[Candle]:
        """
        Lê a última vela realtime da lib sem bloquear (útil para health/
        fallback do endpoint WebSocket). Retorna None se ainda não há
        dados para o par.

        Args:
            asset: Ativo
            timeframe: Timeframe em minutos
        """
        if not self._api or not self._connected:
            return None
        msg = self._read_realtime_msg_sync(asset, int(timeframe) * 60)
        if not msg:
            return None
        return self._msg_to_candle(asset, int(timeframe), msg)

    async def place_order(self, order: OrderRequest) -> OrderResponse:
        """
        Envia ordem

        Args:
            order: Dados da ordem

        Returns:
            Resposta da ordem
        """
        self._ensure_connected()

        try:
            # Verificar se ativo está aberto (cache TTL — não bloqueia ordem).
            # Com expiration: M1-M5 checam turbo/Blitz; >5min checam binary/Digital.
            asset_data = await self._get_asset_data(order.asset, order.expiration)
            if asset_data and not asset_data.get("open", False):
                if asset_data.get("is_suspended"):
                    raise BrokerError(
                        f"Ativo {order.asset} suspenso pela IQ Option "
                        f"(horário/mercado). Escolha outro ativo.",
                        code=ErrorCodes.MARKET_CLOSED,
                        broker=self.BROKER_NAME,
                    )
                raise BrokerError(
                    f"Ativo {order.asset} fechado no momento",
                    code=ErrorCodes.MARKET_CLOSED,
                    broker=self.BROKER_NAME,
                )
            if asset_data is None and not self._is_otc(order.asset):
                # Ativo regular não encontrado no book em nenhum bucket:
                # tratar como fechado para falhar rápido e claro.
                raise BrokerError(
                    f"Ativo {order.asset} não encontrado ou mercado fechado",
                    code=ErrorCodes.MARKET_CLOSED,
                    broker=self.BROKER_NAME,
                )
            # OTC não encontrado no book: segue a operação mesmo assim e
            # deixa a IQ Option responder (rejeição real, se houver).

            # Direção: buyv3 da lib faz direction.lower() esperando "call"/"put"
            direction = "call" if order.direction == OrderDirection.CALL else "put"

            result = await self._send_buy(order.amount, order.asset, direction, order.expiration)
            print(f"[IQOption] buy raw result={result!r}", flush=True)

            if result and result[0]:
                order_id = str(result[1])
                self._last_order_amounts[order_id] = float(order.amount or 0.0)
                return OrderResponse(
                    id=order_id,
                    status=OrderStatus.ACCEPTED,
                    broker=self.BROKER_NAME,
                    connection_id=order.connection_id,
                    request_id=order.request_id,
                    idempotency_key=order.idempotency_key,
                )
            else:
                # buy() devolve (False, message) — preservar o motivo real
                # (ex: 'insufficient balance', 'asset expired', etc.)
                reason = None
                if isinstance(result, (list, tuple)) and len(result) > 1:
                    reason = str(result[1]) if result[1] is not None else None
                print(f"[IQOption] order rejected for {order.asset}: reason={reason!r}")
                return OrderResponse(
                    status=OrderStatus.REJECTED,
                    broker=self.BROKER_NAME,
                    connection_id=order.connection_id,
                    request_id=order.request_id,
                    idempotency_key=order.idempotency_key,
                    error=reason or "Order rejected by broker (sem mensagem do broker)",
                )

        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to place order: {str(e)}",
                code=ErrorCodes.ORDER_REJECTED,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def _send_buy(
        self,
        amount: float,
        symbol: str,
        direction: str,
        expiration: int,
    ) -> tuple:
        """
        Envia uma ordem binária com janela de ACK própria (12s).

        O stable_api.buy() da lib desiste em 5s ('buy late 5 sec') mesmo
        quando a IQ Option processa a ordem — causando falsas rejeições.
        Replicamos o mesmo fluxo (buyv3 + buy_multi_option) com espera
        mais longa:
          - (True, order_id) quando o ws devolve a posição
          - (False, message) quando o broker devolve erro explícito
          - (False, None) se estourar a janela
        """
        import random

        self._sync_actives_from_v2()
        req_id = str(random.randint(100000, 999999))
        api_raw = self._api.api

        def _send():
            import iqoptionapi.constants as _OP

            active_id = _OP.ACTIVES.get(symbol)
            if active_id is None:
                raise BrokerError(
                    f"Unknown active: {symbol}",
                    code=ErrorCodes.ASSET_NOT_FOUND,
                    broker=self.BROKER_NAME,
                )
            api_raw.buyv3(float(amount), active_id, direction, int(expiration), req_id)

        api_raw.buy_multi_option = {req_id: {}}
        await asyncio.to_thread(_send)

        deadline = asyncio.get_event_loop().time() + 12.0
        while asyncio.get_event_loop().time() < deadline:
            payload = api_raw.buy_multi_option.get(req_id) or {}
            if payload.get("id"):
                return True, str(payload["id"])
            if payload.get("message"):
                return False, payload["message"]
            await asyncio.sleep(0.2)
        return False, None

    async def cancel_order(self, order_id: str) -> None:
        """
        Cancela uma ordem

        Args:
            order_id: ID da ordem
        """
        self._ensure_connected()

        # IQ Option pode não suportar cancelamento direto
        raise BrokerError(
            "Order cancellation not supported by IQ Option",
            code=ErrorCodes.NOT_SUPPORTED,
            broker=self.BROKER_NAME,
        )

    async def _ensure_live_session(self) -> None:
        """
        Garante WebSocket vivo para leituras dependentes de socket
        (ex: check_win_v4). Reconecta UMA vez com as credenciais
        armazenadas se a sessão caiu (login válido, não depende de
        senha errada).
        """
        try:
            alive = bool(await asyncio.to_thread(self._api.check_connect))
        except Exception:
            alive = False
        if alive:
            return

        print("[IQOption] WebSocket morto ao consultar ordem — reconectando...", flush=True)
        auth_type = self._account_type.value if hasattr(self._account_type, 'value') else str(self._account_type)
        await self.connect(self._session_config(auth_type))

    async def get_order(self, order_id: str) -> OrderResponse:
        """
        Obtém status de uma ordem binária.

        USA check_win_v4 da lib (socket_option_closed): enquanto a opção
        está em aberto, retorna PENDING; quando fecha, retorna CLOSED.
        """
        self._ensure_connected()
        await self._ensure_live_session()

        result = await self._query_order_result_blocking(order_id)
        if result is not None:
            return OrderResponse(
                id=order_id,
                status=OrderStatus.CLOSED,
                broker=self.BROKER_NAME,
            )
        return OrderResponse(
            id=order_id,
            status=OrderStatus.OPEN,
            broker=self.BROKER_NAME,
        )

    async def get_order_result(self, order_id: str) -> OrderResult:
        """
        Obtém o resultado final (WIN/LOSS/DRAW) de uma ordem binária.

        Bloqueia (em thread separada) até a opção fechar via check_win_v4.
        Múltiplas consultas simultâneas para o mesmo id são ok: cada thread
        espera o payload do WebSocket e as seguintes retornam instantâneas.
        """
        self._ensure_connected()
        await self._ensure_live_session()
        return await self._query_order_result_blocking(order_id)

    async def _query_order_result_blocking(self, order_id: str) -> OrderResult:
        """
        Chama check_win_v4 (bloqueante até o fechamento) e mapeia
        ('win'|'loose'|'equal', profit) para OrderResult.
        O wait roda em thread para não congelar o event loop (as demais
        sessões continuam respondendo enquanto uma aguarda resultado).
        """
        import threading

        holder: Dict[str, Any] = {"error": None}
        done = threading.Event()

        def _worker():
            try:
                # socket_option_closed é indexado pelo ID NUMÉRICO do ws
                # (msg["id"] int) — passar string casara KeyError silencioso
                # e a thread esperaria eternamente.
                oid = int(order_id)
                win, profit = self._api.check_win_v4(oid)
                holder["win"] = win
                holder["profit"] = profit
            except Exception as exc:  # pragma: no cover - lib interna
                holder["error"] = exc
            finally:
                done.set()

        thread = threading.Thread(target=_worker, daemon=True)
        thread.start()

        # Espera em thread separada para não bloquear o event loop
        finished = await asyncio.to_thread(done.wait, self._wait_result_timeout_sec)
        if not finished:
            raise BrokerError(
                "Timed out waiting for order result",
                code=ErrorCodes.TIMEOUT,
                broker=self.BROKER_NAME,
            )

        if holder.get("error"):
            raise BrokerError(
                f"Failed to get order result: {holder['error']}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=holder["error"],
            )

        win = str(holder.get("win", "")).lower()
        profit = float(holder.get("profit") or 0.0)

        if win == "win":
            result_type = OrderResultType.WIN
        elif win == "loose":
            result_type = OrderResultType.LOSS
        else:
            result_type = OrderResultType.DRAW

        return OrderResult(
            order_id=order_id,
            status=OrderStatus.CLOSED,
            result=result_type,
            profit=profit,
            payout=round(profit / self._last_amount(order_id) * 100, 2) if profit and self._last_amount(order_id) else 0.0,
        )

    def _last_amount(self, order_id: str) -> float:
        """Valor apostado na ordem (armazenado em place_order) para derivar payout."""
        return self._last_order_amounts.get(order_id, 0.0)

    def _ensure_connected(self) -> None:
        """Verifica se está conectado"""
        if not self._connected or not self._api:
            raise BrokerError(
                "Not connected to IQ Option",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )

    @staticmethod
    def _resolve_balance_mode(account_type: str) -> str:
        """
        Mapeia AccountType interno (practice/demo/real) para o
        Balance_MODE aceito pela iqoptionapi (PRACTICE | REAL | TOURNAMENT).
        'demo' é tratado como 'practice' pois a IQ Option não tem conta demo
        separada — apenas a conta virtual PRACTICE.
        """
        mode = (account_type or "practice").lower()
        if mode in ("practice", "demo"):
            return "PRACTICE"
        if mode == "real":
            return "REAL"
        return "PRACTICE"

    @staticmethod
    def _format_connect_error(e: Exception) -> str:
        """
        Formata o erro de conexão para o usuário.

        Bug conhecido da lib iqoptionapi (stable_api.py:142): quando o
        WebSocket falha, `json.loads(reason)` gera um JSONDecodeError
        ("Expecting value: line 1 column 2") que mascara o motivo real
        da falha — que fica em global_value.websocket_error_reason.
        Traduz esses casos para uma mensagem útil.
        """
        msg = str(e)
        reason = None
        try:
            import iqoptionapi.global_value as _gv
            if isinstance(_gv.websocket_error_reason, dict):
                reason = next((v for v in _gv.websocket_error_reason.values() if v), None)
            else:
                reason = getattr(_gv, "websocket_error_reason", None)
        except Exception:
            reason = None

        if "Expecting value" in msg and reason:
            return f"IQ Option inacessível (WebSocket): {reason}"
        if "Expecting value" in msg:
            return (
                "IQ Option inacessível (WebSocket): não foi possível conectar a "
                "iqoption.com. Verifique rede/proxy/firewall."
            )
        return f"Connection error: {msg}"

    async def _get_asset_data(
        self, symbol: str, expiration: Optional[int] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Obtém estado do ativo (enabled/is_suspended) nos buckets init_v2.

        Usa cache get_all_init_v2 (TTL 90s). Timeout curto para não atrasar
        place_order (antes: 25s por ordem quando a lib não respondia).

        Com expiration: ordens M1-M5 (buyv3 option_type_id=3) são do mercado
        curto prazo (turbo/Blitz) — status vem de turbo+blitz; ordens >5min
        (binary/Digital) vêm do bucket binary. Sem expiration: qualquer bucket.
        Retorna {"open": bool, "is_suspended": bool, ...}.
        """
        try:
            all_assets = await self._fetch_init_v2(timeout_sec=6.0)
            if not isinstance(all_assets, dict):
                return None

            if expiration is None:
                primary: tuple = ("turbo", "binary", "blitz")
                secondary: tuple = ()
            elif int(expiration) <= 5:
                primary, secondary = ("turbo", "blitz"), ("binary",)
            else:
                primary, secondary = ("binary",), ("turbo", "blitz")

            def _scan(buckets):
                first_closed = None
                for bucket in buckets:
                    block = all_assets.get(bucket)
                    if not isinstance(block, dict):
                        continue
                    entries = block.get("actives")
                    if not isinstance(entries, dict):
                        continue
                    for _aid, active in entries.items():
                        if not isinstance(active, dict):
                            continue
                        raw_name = str(active.get("name", "") or "")
                        name = raw_name.split(".")[-1] if raw_name else ""
                        if name != symbol:
                            continue
                        is_open = bool(active.get("enabled")) and not bool(
                            active.get("is_suspended")
                        )
                        data = {
                            "open": is_open,
                            "enabled": bool(active.get("enabled")),
                            "is_suspended": bool(active.get("is_suspended")),
                            "name": raw_name,
                            "bucket": bucket,
                        }
                        if is_open:
                            return data
                        if first_closed is None:
                            first_closed = data
                return first_closed

            result = _scan(primary)
            if result is None:
                result = _scan(secondary)
            return result
        except Exception:
            return None

    def _is_otc(self, symbol: str) -> bool:
        """Assets '-OTC' da IQ Option têm mercado permanente (não seguem o horário)."""
        return symbol.strip().upper().endswith("-OTC")
