"""
Adapter para Pocket Option Broker

Utiliza a biblioteca chema-creator/PocketOptionApi (WebSocket síncrono)
para conexão com a plataforma Pocket Option.

A lib roda em thread de background (síncrona); todos os chamadas são
envolvidas com asyncio.to_thread para não bloquear o event loop do FastAPI.

Conexão por SSID (session string capturada do navegador):
    POST /connections
    {
      "broker": "pocketoption",
      "ssid": "42[\"auth\",{\"session\":\"...\",\"isDemo\":1,\"uid\":123,...}]",
      "account_type": "demo"
    }

Formatos aceitos para o SSID:
    1. Formato antigo (session/isDemo/uid):
       42["auth",{"session":"...","isDemo":1,"uid":123,...}]
    2. Formato novo (sessionToken/uid string):
       42["auth",{"sessionToken":"...","uid":"123",...}]

Referências:
    - https://github.com/chema-creator/PocketOptionApi
"""
import asyncio
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from uuid import uuid4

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
    OrderResult,
    OrderResultType,
    OrderStatus,
)
from ...core.errors import BrokerError, ErrorCodes

import logging
logger = logging.getLogger(__name__)


# Mapeamento de timeframe em minutos para segundos (formato da lib)
_TIMEFRAME_TO_SECONDS = {
    1: 60,
    5: 300,
    15: 900,
    30: 1800,
    60: 3600,
}

# Mapeamento inverso: segundos → timeframe label
_SECONDS_TO_TIMEFRAME = {v: f"M{k}" for k, v in _TIMEFRAME_TO_SECONDS.items()}


class PocketOptionAdapter(BrokerAdapter):
    """Adapter para Pocket Option Broker (WebSocket síncrono via chema-creator/PocketOptionApi)"""

    BROKER_NAME = "pocketoption"

    def __init__(self):
        self._api = None
        self._connected = False
        self._authenticated = False
        self._account_type = AccountType.DEMO
        self._subscriptions: Dict[str, Dict[str, Any]] = {}
        self._ssid: Optional[str] = None
        self._cached_balance = 0.0
        self._cached_assets: Dict[str, Dict[str, Any]] = {}
        self._account_id: Optional[str] = None
        self._last_order_amounts: Dict[str, float] = {}
        # Serializa chamadas à lib (socket é single-thread)
        self._api_lock: asyncio.Lock = asyncio.Lock()

    async def connect(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Conecta ao Pocket Option via SSID ou e-mail/senha.

        Args:
            config: {
                "ssid": str,           # String de auth capturada do navegador (opcional)
                "email": str,          # E-mail da conta (opcional — usa Playwright)
                "password": str,       # Senha da conta (opcional — usa Playwright)
                "account_type": str    # "demo" ou "real"
            }
        """
        try:
            raw_ssid = config.get("ssid")
            email = config.get("email")
            password = config.get("password")
            account_type = config.get("account_type", "demo")

            # Se não tem SSID mas tem e-mail/senha, usar Playwright para capturar
            if not raw_ssid and email and password:
                logger.info("[PocketOption] No SSID provided, attempting Playwright login...")
                raw_ssid, login_error = await self._login_via_playwright(
                    email, password, account_type
                )
                if login_error:
                    raise BrokerError(
                        f"Playwright login failed: {login_error}",
                        code=ErrorCodes.INVALID_CREDENTIALS,
                        broker=self.BROKER_NAME,
                    )

            if not raw_ssid:
                raise BrokerError(
                    "SSID or email+password is required for Pocket Option connection",
                    code=ErrorCodes.INVALID_CREDENTIALS,
                    broker=self.BROKER_NAME,
                )

            # Normalizar SSID para formato que a lib espera
            self._ssid = self._normalize_ssid(raw_ssid, account_type)

            # Import da lib (lazy — evita erro se não instalada)
            try:
                from pocketoptionapi import PocketOption
            except ImportError as e:
                raise BrokerError(
                    "pocketoptionapi library not installed. "
                    "Run: pip install git+https://github.com/chema-creator/PocketOptionApi.git",
                    code=ErrorCodes.NOT_SUPPORTED,
                    broker=self.BROKER_NAME,
                    original_error=e,
                )

            # Criar instância da lib
            self._api = PocketOption(self._ssid)

            # Monkey-patch: enviar auth no formato que o servidor espera
            # (o servidor Pocket Option mudou: usa sessionToken, não session)
            self._patch_auth_message(raw_ssid)

            # Conectar (método síncrono da lib)
            success, error = await asyncio.to_thread(self._api.connect)

            if not success:
                raise BrokerError(
                    f"Failed to connect to Pocket Option: {error}",
                    code=ErrorCodes.CONNECTION_FAILED,
                    broker=self.BROKER_NAME,
                )

            # Aguardar conexão e sincronização de tempo
            deadline = time.time() + 30.0
            while time.time() < deadline:
                is_connected = await asyncio.to_thread(self._api.check_connect)
                is_time_synced = await asyncio.to_thread(self._api.is_time_synced)
                if is_connected and is_time_synced:
                    break
                await asyncio.sleep(0.5)
            else:
                raise BrokerError(
                    "Timeout waiting for Pocket Option connection/time sync",
                    code=ErrorCodes.TIMEOUT,
                    broker=self.BROKER_NAME,
                )

            self._connected = True
            self._authenticated = True
            self._account_type = AccountType(account_type)

            # Carregar ativos iniciais
            await self._load_assets()

            return {
                "status": ConnectionStatus.READY.value,
                "broker": self.BROKER_NAME,
                "account_type": account_type,
                "message": "Connected to Pocket Option",
            }

        except BrokerError:
            self._cleanup()
            raise
        except Exception as e:
            self._cleanup()
            raise BrokerError(
                f"Connection error: {str(e)}",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def disconnect(self) -> None:
        """Desconecta do Pocket Option"""
        if self._api:
            try:
                await asyncio.to_thread(self._api.disconnect_websocket)
            except Exception:
                pass
            finally:
                self._cleanup()

    async def get_status(self) -> Dict[str, Any]:
        """Obtém status da conexão"""
        if not self._api or not self._connected:
            return {"status": ConnectionStatus.DISCONNECTED.value}

        try:
            is_connected = await asyncio.to_thread(self._api.check_connect)
            if not is_connected:
                self._connected = False
                return {"status": ConnectionStatus.DISCONNECTED.value}

            return {
                "status": ConnectionStatus.READY.value,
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
            # Pocket Option não expõe ID de conta diretamente via lib
            # Usamos o UID do SSID como fallback
            account_id = self._account_id or "unknown"
            return Account(
                id=account_id,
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
        """Obtém saldo da conta"""
        self._ensure_connected()

        try:
            balance = await asyncio.to_thread(self._api.get_balance)
            if balance is None:
                # Retry após pequeno delay
                await asyncio.sleep(0.5)
                balance = await asyncio.to_thread(self._api.get_balance)

            if balance is None:
                raise BrokerError(
                    "Failed to get balance from Pocket Option",
                    code=ErrorCodes.UNKNOWN_ERROR,
                    broker=self.BROKER_NAME,
                )

            self._cached_balance = float(balance)
            return Balance(
                available=float(balance),
                currency="USD",
                total=float(balance),
                updated_at=datetime.now(timezone.utc),
            )
        except BrokerError:
            raise
        except Exception as e:
            raise BrokerError(
                f"Failed to get balance: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def get_assets(self) -> List[Asset]:
        """Lista ativos disponíveis"""
        self._ensure_connected()

        try:
            if not self._cached_assets:
                await self._load_assets()

            assets = []
            for symbol, data in self._cached_assets.items():
                assets.append(
                    Asset(
                        symbol=symbol,
                        name=data.get("name", symbol),
                        type=self._map_asset_type(data.get("category", "")),
                        status=AssetStatus.OPEN if data.get("is_available", True) else AssetStatus.CLOSED,
                        active_id=data.get("id"),
                        payout=float(data.get("payout", 0)),
                        min_amount=1.0,
                        max_amount=10000.0,
                        expiration=[1, 5, 15],
                    )
                )
            return assets
        except Exception as e:
            raise BrokerError(
                f"Failed to get assets: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    async def get_asset(self, symbol: str) -> Asset:
        """Obtém informações de um ativo específico"""
        self._ensure_connected()

        try:
            assets = await self.get_assets()
            for asset in assets:
                if asset.symbol == symbol:
                    return asset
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

    async def get_candles(
        self, asset: str, timeframe: int, count: int
    ) -> List[Candle]:
        """
        Obtém candles históricos

        Args:
            asset: Símbolo do ativo (ex: "EURUSD_otc")
            timeframe: Timeframe em minutos (1, 5, 15, 30, 60)
            count: Quantidade de candles

        Returns:
            Lista de candles
        """
        self._ensure_connected()

        try:
            # Converter timeframe para segundos
            period_seconds = _TIMEFRAME_TO_SECONDS.get(timeframe)
            if period_seconds is None:
                raise BrokerError(
                    f"Unsupported timeframe: {timeframe}m. Supported: {list(_TIMEFRAME_TO_SECONDS.keys())}",
                    code=ErrorCodes.NOT_SUPPORTED,
                    broker=self.BROKER_NAME,
                )

            # Obter candles via lib (síncrono)
            timeframe_label = _SECONDS_TO_TIMEFRAME.get(period_seconds, f"M{timeframe}")

            raw_candles = await asyncio.to_thread(
                self._api.get_historical_candles,
                asset,
                period_seconds,
                None,  # start_time
                45000,  # offset (grande para evitar timeout)
                1,      # count_request
            )

            if not raw_candles:
                return []

            # Converter para modelo Candle
            candles = []
            for c in raw_candles[-count:]:  # Pegar últimos `count`
                if isinstance(c, dict):
                    candles.append(
                        Candle(
                            asset=asset,
                            timeframe=timeframe_label,
                            timestamp=int(c.get("timestamp", 0)),
                            open=float(c.get("open", 0)),
                            high=float(c.get("high", 0)),
                            low=float(c.get("low", 0)),
                            close=float(c.get("close", 0)),
                            volume=float(c.get("volume", 0)) if c.get("volume") else None,
                        )
                    )
                elif isinstance(c, (list, tuple)) and len(c) >= 5:
                    # Formato: [timestamp, open, high, low, close]
                    candles.append(
                        Candle(
                            asset=asset,
                            timeframe=timeframe_label,
                            timestamp=int(c[0]),
                            open=float(c[1]),
                            high=float(c[2]),
                            low=float(c[3]),
                            close=float(c[4]),
                            volume=float(c[5]) if len(c) > 5 else None,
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

    async def subscribe_candles(
        self, asset: str, timeframe: int, callback: Callable
    ) -> str:
        """
        Inscreve-se para receber candles em tempo real

        Args:
            asset: Símbolo do ativo
            timeframe: Timeframe em minutos
            callback: Função de retorno

        Returns:
            ID da inscrição
        """
        self._ensure_connected()

        subscription_id = str(uuid4())

        # Converter timeframe
        period_seconds = _TIMEFRAME_TO_SECONDS.get(timeframe, 60)

        # Inscrever na lib (método síncrono)
        try:
            await asyncio.to_thread(self._api.subscribe, asset, period_seconds)
        except Exception as e:
            raise BrokerError(
                f"Failed to subscribe to {asset}: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

        # Armazenar inscrição
        self._subscriptions[subscription_id] = {
            "asset": asset,
            "timeframe": timeframe,
            "callback": callback,
            "active": True,
        }

        return subscription_id

    async def unsubscribe_candles(self, subscription_id: str) -> None:
        """Cancela inscrição de candles"""
        if subscription_id in self._subscriptions:
            self._subscriptions[subscription_id]["active"] = False
            del self._subscriptions[subscription_id]

    async def place_order(self, order: OrderRequest) -> OrderResponse:
        """
        Envia ordem (CALL/PUT)

        Args:
            order: Dados da ordem

        Returns:
            Resposta da ordem
        """
        self._ensure_connected()

        try:
            # Converter direção para formato da lib
            # direction pode ser str ou OrderDirection (use_enum_values=True)
            direction = order.direction
            if hasattr(direction, "value"):
                direction = direction.value
            direction = str(direction).lower()  # "call" ou "put"

            # Expiração em segundos (a lib usa segundos, o modelo usa minutos)
            expiration_seconds = order.expiration * 60

            # Enviar ordem (síncrono)
            result, success = await asyncio.to_thread(
                self._api.buy,
                order.amount,
                order.asset,
                direction,
                expiration_seconds,
            )

            if not success or not result:
                raise BrokerError(
                    f"Order rejected by Pocket Option: {result}",
                    code=ErrorCodes.ORDER_REJECTED,
                    broker=self.BROKER_NAME,
                )

            # Armazenar amount para resultado futuro
            order_id = str(result.get("id", result.get("requestId", uuid4())))
            self._last_order_amounts[order_id] = order.amount

            return OrderResponse(
                id=order_id,
                status=OrderStatus.ACCEPTED,
                broker=self.BROKER_NAME,
                connection_id=order.connection_id,
                request_id=order.request_id,
                idempotency_key=order.idempotency_key,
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

    async def cancel_order(self, order_id: str) -> None:
        """
        Cancela uma ordem — Pocket Option não suporta cancelamento
        """
        raise BrokerError(
            "Order cancellation not supported by Pocket Option",
            code=ErrorCodes.NOT_SUPPORTED,
            broker=self.BROKER_NAME,
        )

    async def get_order_result(self, order_id: str) -> Optional[OrderResult]:
        """
        Obtém resultado de uma ordem (WIN/LOSS/DRAW)

        Args:
            order_id: ID da ordem

        Returns:
            Resultado da ordem ou None se ainda aberta
        """
        self._ensure_connected()

        try:
            # Verificar resultado via lib
            result = await asyncio.to_thread(self._api.check_win, order_id)

            if not result:
                return None

            # Determinar resultado
            profit = float(result.get("profit", 0))
            if profit > 0:
                result_type = OrderResultType.WIN
            elif profit < 0:
                result_type = OrderResultType.LOSS
            else:
                result_type = OrderResultType.DRAW

            amount = self._last_order_amounts.pop(order_id, 0.0)

            return OrderResult(
                order_id=order_id,
                status=OrderStatus.CLOSED,
                result=result_type,
                profit=profit,
                payout=float(result.get("payout", 0)),
                amount=amount,
                direction=OrderDirection.CALL if result.get("action") == "call" else OrderDirection.PUT,
                asset=result.get("asset"),
                broker=self.BROKER_NAME,
                closed_at=datetime.now(timezone.utc),
            )

        except Exception as e:
            raise BrokerError(
                f"Failed to get order result: {str(e)}",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker=self.BROKER_NAME,
                original_error=e,
            )

    # ─── Helpers privados ────────────────────────────────────────────────

    async def _login_via_playwright(
        self, email: str, password: str, account_type: str
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Faz login na Pocket Option via Playwright e captura o SSID.

        Returns:
            (ssid, error) — ssid é a string de auth ou None se falhou
        """
        try:
            from .po_login import login_and_capture_ssid
        except ImportError as e:
            return None, f"Playwright login module not available: {e}"

        is_demo = account_type in ("demo", "practice")
        ssid, error = await login_and_capture_ssid(
            email=email,
            password=password,
            is_demo=is_demo,
        )
        return ssid, error

    def _patch_auth_message(self, raw_ssid: str) -> None:
        """
        Monkey-patch no método _build_auth_message da lib.

        O servidor Pocket Option mudou o formato: agora espera
        sessionToken (não session) e campos diferentes.
        Esta função intercepta a mensagem de auth e envia no formato
        exato que o browser usa.
        """
        try:
            import json
            import re

            # Extrair dados do SSID original do browser
            json_start = raw_ssid.find("[")
            if json_start == -1:
                return

            json_str = raw_ssid[json_start:]
            data = json.loads(json_str)

            if not isinstance(data, list) or len(data) < 2 or data[0] != "auth":
                return

            original_auth = data[1]
            if not isinstance(original_auth, dict):
                return

            # Montar payload no formato que o servidor espera
            # (formato exato do browser)
            session_token = original_auth.get("sessionToken") or original_auth.get("session", "")
            uid = original_auth.get("uid", 0)
            lang = original_auth.get("lang", "pt")
            current_url = original_auth.get("currentUrl", "cabinet/quick-high-low/BRL")
            is_chart = original_auth.get("isChart", 1)

            # Converter uid para int se string
            if isinstance(uid, str):
                try:
                    uid = int(uid)
                except ValueError:
                    pass

            # Payload no formato do browser
            auth_payload = {
                "sessionToken": session_token,
                "uid": uid,
                "lang": lang,
                "currentUrl": current_url,
                "isChart": is_chart,
            }

            # Interceptar o método _build_auth_message do websocket client
            # Estrutura: PocketOption.api.websocket_client._build_auth_message
            ws_client = self._api.api.websocket_client
            if ws_client:
                ws_client._build_auth_message = lambda: f'42{json.dumps(["auth", auth_payload])}'
                print(f"[PocketOption] Auth message patched: sessionToken={session_token[:20]}..., uid={uid}")

        except Exception as e:
            print(f"[PocketOption] Warning: Failed to patch auth message: {e}")

    def _normalize_ssid(self, raw_ssid: str, account_type: str) -> str:
        """
        Normaliza o SSID capturado do navegador para o formato que a lib espera.

        A lib `pocketoptionapi` espera:
            42["auth",{"session":"...","isDemo":1,"uid":123,"platform":2,...}]

        O navegador Pocket Option envia:
            42["auth",{"sessionToken":"...","uid":"123","lang":"pt",...}]

        Esta função converte o formato do navegador para o formato da lib.
        """
        try:
            # Tentar extrair JSON da string
            # Formato: 42["auth",{...}]
            json_start = raw_ssid.find("[")
            if json_start == -1:
                # Não é formato 42[...], retornar como está
                return raw_ssid

            json_str = raw_ssid[json_start:]
            data = json.loads(json_str)

            if not isinstance(data, list) or len(data) < 2 or data[0] != "auth":
                return raw_ssid

            auth_data = data[1]
            if not isinstance(auth_data, dict):
                return raw_ssid

            # Verificar se já tem formato correto (session + isDemo)
            if "session" in auth_data and "isDemo" in auth_data:
                return raw_ssid

            # Converter formato novo (sessionToken) para formato antigo (session)
            session = auth_data.get("sessionToken") or auth_data.get("session", "")
            uid = auth_data.get("uid", 0)

            # Converter uid de string para int se necessário
            if isinstance(uid, str):
                try:
                    uid = int(uid)
                except ValueError:
                    uid = 0

            # Determinar isDemo baseado no account_type ou padrão
            is_demo = 1 if account_type in ("demo", "practice") else 0

            # Se não tem isDemo no SSID, usar account_type
            if "isDemo" not in auth_data:
                is_demo = 1 if account_type in ("demo", "practice") else 0
            else:
                is_demo = int(auth_data["isDemo"])

            # Construir payload no formato que a lib espera
            normalized_auth = {
                "session": session,
                "isDemo": is_demo,
                "uid": uid,
                "platform": 2,
                "isFastHistory": True,
                "isOptimized": True,
            }

            # Reconstruir string no formato 42["auth",{...}]
            normalized = f'42{json.dumps(["auth", normalized_auth])}'

            return normalized

        except (json.JSONDecodeError, ValueError, TypeError) as e:
            # Se falhar na conversão, retornar original
            print(f"[PocketOption] Warning: Failed to normalize SSID: {e}")
            return raw_ssid

    async def _load_assets(self) -> None:
        """Carrega catálogo de ativos da lib"""
        try:
            raw_assets = await asyncio.to_thread(self._api.get_assets)
            if raw_assets:
                self._cached_assets = raw_assets
        except Exception as e:
            print(f"[PocketOption] Warning: failed to load assets: {e}")

    def _map_asset_type(self, category: str) -> AssetType:
        """Mapeia categoria da lib para AssetType"""
        category_lower = category.lower()
        if "forex" in category_lower:
            return AssetType.FOREX
        elif "crypto" in category_lower:
            return AssetType.CRYPTO
        elif "cfd" in category_lower:
            return AssetType.CFD
        elif "turbo" in category_lower:
            return AssetType.TURBO
        else:
            return AssetType.BINARY

    def _ensure_connected(self) -> None:
        """Verifica se está conectado"""
        if not self._connected or not self._api:
            raise BrokerError(
                "Not connected to Pocket Option",
                code=ErrorCodes.CONNECTION_FAILED,
                broker=self.BROKER_NAME,
            )

    def _cleanup(self) -> None:
        """Limpa estado após desconexão"""
        self._api = None
        self._connected = False
        self._authenticated = False
        self._subscriptions.clear()
        self._cached_assets.clear()
        self._last_order_amounts.clear()
