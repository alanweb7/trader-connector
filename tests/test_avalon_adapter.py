"""
Testes para o AvalonAdapter (white-label Quadcode)

O adapter usa REST httpx (login) + WebSocket websockets nativos — os
testes mockam _send_message/_request e o httpx.Client.
"""
import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import time

from src.adapters.avalon import AvalonAdapter
from src.adapters.avalon.avalon_adapter import _avalon_asset_status, _get_expiration
from src.core.errors import BrokerError, ErrorCodes
from src.core.models import (
    AccountType,
    AssetStatus,
    AssetType,
    ConnectionStatus,
    OrderDirection,
    OrderRequest,
    OrderStatus,
)


def _connected_adapter() -> AvalonAdapter:
    adapter = AvalonAdapter()
    adapter._connected = True
    adapter._authenticated = True
    adapter._ssid = "test-ssid"
    adapter._ws = MagicMock()
    return adapter


class TestAvalonAdapter:
    """Testes do adapter Avalon Broker"""

    def test_adapter_initialization(self):
        """Testa inicialização do adapter"""
        adapter = AvalonAdapter()
        assert adapter.BROKER_NAME == "avalon"
        assert adapter._ws is None
        assert adapter._connected is False
        assert adapter._authenticated is False
        assert adapter._ssid is None

    @pytest.mark.asyncio
    async def test_not_connected_error(self):
        """Testa erro quando não conectado"""
        adapter = AvalonAdapter()
        with pytest.raises(BrokerError):
            await adapter.get_balance()

    @pytest.mark.asyncio
    async def test_connect_requires_credentials(self):
        """Connect sem ssid nem e-mail/senha é rejeitado"""
        adapter = AvalonAdapter()
        with pytest.raises(BrokerError) as exc_info:
            await adapter.connect({"account_type": "practice"})
        assert exc_info.value.code == ErrorCodes.INVALID_CREDENTIALS

    @pytest.mark.asyncio
    async def test_disconnect(self):
        """Testa limpeza de estado no disconnect"""
        adapter = _connected_adapter()
        adapter._subscriptions = {"test": {"active": True}}
        adapter._event_handlers = {"position-changed": []}
        adapter._client_session_id = "sess-1"
        adapter._pending = {}

        await adapter.disconnect()

        assert adapter._connected is False
        assert adapter._authenticated is False
        assert adapter._ssid is None
        assert adapter._client_session_id is None
        assert len(adapter._subscriptions) == 0
        assert len(adapter._event_handlers) == 0

    @pytest.mark.asyncio
    async def test_get_status_disconnected(self):
        """Testa status quando desconectado"""
        adapter = AvalonAdapter()
        status = await adapter.get_status()
        assert status["status"] == ConnectionStatus.DISCONNECTED.value

    @pytest.mark.asyncio
    async def test_get_status_connected(self):
        """Testa status quando conectado"""
        adapter = _connected_adapter()
        status = await adapter.get_status()
        assert status["status"] == ConnectionStatus.READY.value
        assert status["broker"] == "avalon"
        assert status["ssid"] is True

    def test_map_asset_type(self):
        """Testa mapeamento de tipos de ativo"""
        adapter = AvalonAdapter()
        assert adapter._map_asset_type({"instrument_type": "forex"}) == AssetType.FOREX
        assert adapter._map_asset_type({"instrument_type": "crypto"}) == AssetType.CRYPTO
        assert adapter._map_asset_type({"instrument_type": "cfd"}) == AssetType.CFD
        assert adapter._map_asset_type({"instrument_type": "turbo"}) == AssetType.TURBO
        assert adapter._map_asset_type({"instrument_type": "digital"}) == AssetType.DIGITAL
        assert adapter._map_asset_type({"instrument_type": "binary"}) == AssetType.BINARY
        assert adapter._map_asset_type({}) == AssetType.BINARY

    @pytest.mark.asyncio
    async def test_get_account(self):
        """Testa obtenção de dados da conta"""
        adapter = _connected_adapter()
        adapter._account_id = "acc-777"
        adapter._currency = "USD"

        account = await adapter.get_account()

        assert account.id == "acc-777"
        assert account.broker == "avalon"
        assert account.type == AccountType.PRACTICE
        assert account.currency == "USD"

    @pytest.mark.asyncio
    async def test_get_balance(self):
        """Testa leitura de saldo via balances.get-balances"""
        adapter = _connected_adapter()
        adapter._send_message = AsyncMock(
            return_value=[
                {"id": 11, "type": "practice", "currency": "USD", "amount": 10000.0},
                {"id": 22, "type": "real", "currency": "USD", "amount": 500.5},
            ]
        )

        balance = await adapter.get_balance()

        assert balance.available == 10000.0
        assert balance.currency == "USD"
        # user_balance_id do tipo da conexão fica pronto para ordens
        assert adapter._balance_ids["practice"] == 11
        adapter._send_message.assert_awaited_once()
        args = adapter._send_message.await_args
        assert args.args[0] == "balances.get-balances"

    @pytest.mark.asyncio
    async def test_get_assets(self):
        """Testa catálogo de ativos (get-actives-list v5.0) + status real"""
        adapter = _connected_adapter()
        adapter._send_message = AsyncMock(
            return_value={
                "actives": [
                    # payload real: sem is_suspended; status vem da agenda
                    {"id": 1, "name": "EURUSD", "is_paused": False,
                     "expiration_days": [1, 1, 1, 1, 1, 1, 1],
                     "time_from": "00:00:00", "time_to": "00:00:00"},
                    {"id": 76, "name": "GBPUSD", "is_paused": True},
                    {"id": "bad", "name": "BROKEN"},
                ]
            }
        )

        assets = await adapter.get_assets()

        assert len(assets) == 2
        assert assets[0].symbol == "EURUSD"
        assert assets[0].active_id == 1
        assert assets[0].status == "open"
        assert assets[1].status == "closed"
        # cache para resolução de ordens/candles
        assert adapter._assets_by_symbol["EURUSD"] == 1
        args = adapter._send_message.await_args
        assert args.args[0] == "get-actives-list"
        assert args.kwargs.get("version") == "5.0" or args.args[2] == "5.0"

    @pytest.mark.asyncio
    async def test_get_asset_not_found(self):
        """Testa ativo inexistente"""
        adapter = _connected_adapter()
        adapter._send_message = AsyncMock(return_value={"actives": []})

        with pytest.raises(BrokerError) as exc_info:
            await adapter.get_asset("NOPE")
        assert exc_info.value.code == ErrorCodes.ASSET_NOT_FOUND

    @pytest.mark.asyncio
    async def test_get_candles(self):
        """Testa histórico de candles (get-candles v2.0)"""
        adapter = _connected_adapter()
        adapter._assets_by_symbol = {"EURUSD": 76}
        adapter._send_message = AsyncMock(
            return_value={
                "candles": [
                    {"from": 1000, "open": 1.1, "max": 1.2, "min": 1.0,
                     "close": 1.15, "volume": 10},
                    {"from": 1060, "open": 1.15, "max": 1.3, "min": 1.1,
                     "close": 1.25, "volume": 12},
                ]
            }
        )

        candles = await adapter.get_candles("EURUSD", 1, 2)

        assert len(candles) == 2
        assert candles[0].timestamp == 1000
        assert candles[0].open == 1.1
        assert candles[0].high == 1.2
        assert candles[0].low == 1.0
        assert candles[0].close == 1.15
        assert candles[1].timestamp == 1060  # ordenado ascendente
        assert candles[0].timeframe == "M1"
        assert candles[0].asset == "EURUSD"

        args = adapter._send_message.await_args
        assert args.args[0] == "get-candles"
        body = args.args[1]
        assert body["active_id"] == 76
        assert body["size"] == 60
        assert body["count"] == 2
        assert args.args[2] == "2.0"

    @pytest.mark.asyncio
    async def test_get_candles_asset_not_found(self):
        """Testa candles de ativo desconhecido"""
        adapter = _connected_adapter()
        adapter._send_message = AsyncMock(return_value={"actives": []})

        with pytest.raises(BrokerError) as exc_info:
            await adapter.get_candles("NOPE", 1, 10)
        assert exc_info.value.code == ErrorCodes.ASSET_NOT_FOUND

    @pytest.mark.asyncio
    async def test_subscribe_candles(self):
        """Testa inscrição em candles (polling)"""
        adapter = _connected_adapter()
        adapter._assets_by_symbol = {"EURUSD": 76}

        callback = MagicMock()
        sub_id = await adapter.subscribe_candles("EURUSD", 1, callback)

        assert sub_id is not None
        assert sub_id in adapter._subscriptions
        assert adapter._subscriptions[sub_id]["asset"] == "EURUSD"
        assert adapter._subscriptions[sub_id]["timeframe"] == 1
        assert adapter._subscriptions[sub_id]["callback"] == callback

        # encerra a task de polling criada pelo subscribe
        await adapter.unsubscribe_candles(sub_id)
        assert adapter._stream_poll_task is None

    @pytest.mark.asyncio
    async def test_unsubscribe_candles(self):
        """Testa cancelamento de inscrição"""
        adapter = _connected_adapter()
        adapter._subscriptions = {"test-id": {"active": True}}

        await adapter.unsubscribe_candles("test-id")

        assert "test-id" not in adapter._subscriptions

    @pytest.mark.asyncio
    async def test_place_order_success(self):
        """Testa abertura de opção (binary-options.open-option v1.0)"""
        adapter = _connected_adapter()
        adapter._assets_by_symbol = {"EURUSD": 76}
        adapter._balance_ids = {"practice": 11}
        adapter._send_message = AsyncMock(return_value={"id": "deal-42"})

        order = OrderRequest(
            asset="EURUSD",
            direction=OrderDirection.CALL,
            amount=10.0,
            expiration=1,
        )

        response = await adapter.place_order(order)

        assert response.id == "deal-42"
        assert response.status == OrderStatus.ACCEPTED
        assert response.broker == "avalon"

        args = adapter._send_message.await_args
        assert args.args[0] == "binary-options.open-option"
        body = args.args[1]
        assert body["price"] == 10.0
        assert body["active_id"] == 76
        assert body["direction"] == "call"
        assert body["option_type_id"] in (1, 3)
        assert body["user_balance_id"] == 11
        assert body["expired"] > 0

    @pytest.mark.asyncio
    async def test_place_order_rejected(self):
        """Testa ordem recusada pelo servidor (msg=false)"""
        adapter = _connected_adapter()
        adapter._assets_by_symbol = {"EURUSD": 76}
        adapter._balance_ids = {"practice": 11}
        adapter._send_message = AsyncMock(
            side_effect=BrokerError(
                "Avalon request failed: server returned false",
                code=ErrorCodes.UNKNOWN_ERROR,
                broker="avalon",
            )
        )

        order = OrderRequest(
            asset="EURUSD",
            direction=OrderDirection.PUT,
            amount=10.0,
            expiration=1,
        )

        with pytest.raises(BrokerError) as exc_info:
            await adapter.place_order(order)
        assert exc_info.value.code == ErrorCodes.ORDER_REJECTED

    @pytest.mark.asyncio
    async def test_place_order_put_direction(self):
        """Testa direção PUT mapeada para 'put'"""
        adapter = _connected_adapter()
        adapter._assets_by_symbol = {"EURUSD": 76}
        adapter._balance_ids = {"practice": 11}
        adapter._send_message = AsyncMock(return_value={"deal_id": 99})

        order = OrderRequest(
            asset="EURUSD",
            direction=OrderDirection.PUT,
            amount=5.0,
            expiration=5,
        )

        response = await adapter.place_order(order)

        assert response.id == "99"  # aceita deal_id como id
        body = adapter._send_message.await_args.args[1]
        assert body["direction"] == "put"

    @pytest.mark.asyncio
    async def test_cancel_order_not_supported(self):
        """Opções não têm cancelamento"""
        adapter = _connected_adapter()
        with pytest.raises(BrokerError) as exc_info:
            await adapter.cancel_order("order-1")
        assert exc_info.value.code == ErrorCodes.NOT_SUPPORTED

    def test_get_expiration_turbo_and_binary(self):
        """Expiração: durações curtas viram turbo (idx<5), longas binary"""
        now = time.time()
        exp1, idx1 = _get_expiration(now, 1)
        exp5, idx5 = _get_expiration(now, 5)
        exp15, idx15 = _get_expiration(now, 15)

        assert exp1 > now
        assert exp5 > now
        assert exp15 > now
        assert idx1 < 5  # turbo
        assert idx5 < 5  # 5min ainda é turbo
        assert idx15 >= 5  # binary (quarter-hour)

    # ------------------------------------------------------------------ #
    # Login REST
    # ------------------------------------------------------------------ #
    @staticmethod
    def _mock_httpx_client(status_code=200, payload=None, cookie_ssid=None):
        client = MagicMock()
        resp = MagicMock()
        resp.status_code = status_code
        resp.json.return_value = payload if payload is not None else {}
        resp.cookies.get.return_value = cookie_ssid
        client.post.return_value = resp
        return client

    def test_rest_login_success_cookie(self):
        """Login REST devolve ssid via Set-Cookie"""
        adapter = AvalonAdapter()
        mock_client = self._mock_httpx_client(cookie_ssid="ssid-abc")

        with patch(
            "src.adapters.avalon.avalon_adapter.httpx.Client"
        ) as MockHttpx:
            MockHttpx.return_value.__enter__.return_value = mock_client
            ssid = adapter._rest_login("user@x.com", "secret")

        assert ssid == "ssid-abc"
        mock_client.post.assert_called_once()
        call = mock_client.post.call_args
        assert call.args[0].endswith("/v2/login")
        assert call.kwargs["json"] == {
            "identifier": "user@x.com",
            "password": "secret",
        }

    def test_rest_login_success_body_ssid(self):
        """Login REST devolve ssid no corpo da resposta"""
        adapter = AvalonAdapter()
        mock_client = self._mock_httpx_client(
            payload={"ssid": "ssid-body", "user": {"id": 42}}
        )

        with patch(
            "src.adapters.avalon.avalon_adapter.httpx.Client"
        ) as MockHttpx:
            MockHttpx.return_value.__enter__.return_value = mock_client
            ssid = adapter._rest_login("user@x.com", "secret")

        assert ssid == "ssid-body"
        assert adapter._account_id == "42"

    def test_rest_login_invalid_credentials(self):
        """Credenciais inválidas -> INVALID_CREDENTIALS"""
        adapter = AvalonAdapter()
        mock_client = self._mock_httpx_client(
            status_code=401, payload={"code": "invalid_credentials"}
        )

        with patch(
            "src.adapters.avalon.avalon_adapter.httpx.Client"
        ) as MockHttpx:
            MockHttpx.return_value.__enter__.return_value = mock_client
            with pytest.raises(BrokerError) as exc_info:
                adapter._rest_login("user@x.com", "wrong")

        assert exc_info.value.code == ErrorCodes.INVALID_CREDENTIALS

    def test_rest_login_2fa_not_supported(self):
        """2FA ativo -> NOT_SUPPORTED (exige SSID manual)"""
        adapter = AvalonAdapter()
        mock_client = self._mock_httpx_client(
            status_code=200, payload={"code": "verify", "token": "tok"}
        )

        with patch(
            "src.adapters.avalon.avalon_adapter.httpx.Client"
        ) as MockHttpx:
            MockHttpx.return_value.__enter__.return_value = mock_client
            with pytest.raises(BrokerError) as exc_info:
                adapter._rest_login("user@x.com", "secret")

        assert exc_info.value.code == ErrorCodes.NOT_SUPPORTED
        assert "2FA" in str(exc_info.value)

    def test_rest_login_no_ssid(self):
        """Resposta sem ssid -> AUTHENTICATION_FAILED"""
        adapter = AvalonAdapter()
        mock_client = self._mock_httpx_client(status_code=200, payload={})

        with patch(
            "src.adapters.avalon.avalon_adapter.httpx.Client"
        ) as MockHttpx:
            MockHttpx.return_value.__enter__.return_value = mock_client
            with pytest.raises(BrokerError) as exc_info:
                adapter._rest_login("user@x.com", "secret")

        assert exc_info.value.code == ErrorCodes.AUTHENTICATION_FAILED

    # ------------------------------------------------------------------ #
    # WebSocket (mensagens)
    # ------------------------------------------------------------------ #
    @pytest.mark.asyncio
    async def test_request_sends_request_id_and_resolves(self):
        """_request envia request_id e resolve com o campo msg"""
        adapter = _connected_adapter()
        sent = {}

        class FakeWs:
            async def send(self, payload):
                sent.update(__import__("json").loads(payload))

        adapter._ws = FakeWs()

        async def respond():
            # espera o _request registrar o pendente e enviar
            for _ in range(50):
                rid = sent.get("request_id")
                if rid and rid in adapter._pending:
                    break
                await asyncio.sleep(0.01)
            fut = adapter._pending[sent["request_id"]]
            fut.set_result({"name": "sendMessage", "msg": {"ok": True}})

        task = asyncio.create_task(respond())
        result = await adapter._request(
            {"name": "sendMessage", "msg": {"name": "get-stats", "version": "1.0", "body": {}}}
        )
        await task

        assert result == {"ok": True}
        assert sent["name"] == "sendMessage"
        assert sent["msg"]["name"] == "get-stats"
        assert sent["request_id"].startswith("av-")

    @pytest.mark.asyncio
    async def test_request_timeout(self):
        """_request sem resposta estoura TIMEOUT"""
        adapter = _connected_adapter()

        class FakeWs:
            async def send(self, payload):
                pass

        adapter._ws = FakeWs()

        with pytest.raises(BrokerError) as exc_info:
            await adapter._request(
                {"name": "sendMessage", "msg": {"name": "x", "body": {}}},
                timeout=0.1,
            )
        assert exc_info.value.code == ErrorCodes.TIMEOUT

    @pytest.mark.asyncio
    async def test_recv_loop_dispatches_events(self):
        """Eventos push disparam os handlers registrados"""
        adapter = AvalonAdapter()
        received = []

        adapter._event_handlers["position-changed"] = [
            lambda payload: received.append(payload)
        ]

        class FakeWs:
            def __init__(self, messages):
                self._messages = messages

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._messages:
                    raise StopAsyncIteration
                return self._messages.pop(0)

        adapter._ws = FakeWs(
            [
                b'{"name":"position-changed","msg":{"id":1}}',
                b"not-json",
                b'{"name":"other","msg":{}}',
            ]
        )
        await adapter._recv_loop()

        assert received == [{"id": 1}]

    @pytest.mark.asyncio
    async def test_recv_loop_authenticated_bool_true(self):
        """authenticated com msg:true (bool) resolve o handshake sem erro"""
        adapter = AvalonAdapter()
        adapter._handshake_fut = asyncio.get_running_loop().create_future()

        class FakeWs:
            def __init__(self, messages):
                self._messages = messages

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._messages:
                    raise StopAsyncIteration
                return self._messages.pop(0)

        adapter._ws = FakeWs([b'{"name":"authenticated","msg":true}'])
        await adapter._recv_loop()

        assert adapter._handshake_fut.result() is True


class TestAvalonAssetStatus:
    """Regras de status do catálogo Avalon (_avalon_asset_status).

    Payload real (get-actives-list v5.0): is_paused, expiration_days
    [seg..dom], time_from/time_to em UTC. Datas fixas em UTC —
    2026-12-29 é terça-feira (weekday=1).
    """

    TUE_DAY = datetime(2026, 12, 29, 15, 0, tzinfo=timezone.utc)
    TUE_NIGHT = datetime(2026, 12, 29, 23, 30, tzinfo=timezone.utc)
    SAT_DAY = datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc)
    SUN_MORNING = datetime(2026, 12, 27, 10, 0, tzinfo=timezone.utc)
    SUN_NIGHT = datetime(2026, 12, 27, 23, 0, tzinfo=timezone.utc)
    FRI_NIGHT = datetime(2026, 12, 25, 23, 0, tzinfo=timezone.utc)

    @staticmethod
    def _raw(**kwargs):
        base = {"is_paused": False, "expiration_days": [1] * 7,
                "time_from": "00:00:00", "time_to": "00:00:00"}
        base.update(kwargs)
        return base

    def test_paused_sempre_fechado(self):
        raw = self._raw(is_paused=True)
        assert _avalon_asset_status(raw, self.TUE_DAY) == AssetStatus.CLOSED

    def test_dia_da_semana(self):
        # seg-sex (como MSFT): sábado fechado, terça aberto
        raw = self._raw(expiration_days=[1, 1, 1, 1, 1, 0, 0])
        assert _avalon_asset_status(raw, self.SAT_DAY) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.TUE_DAY) == AssetStatus.OPEN
        # days all-zero = sem restrição de dia (não fecha nada)
        raw_zero = self._raw(expiration_days=[0] * 7)
        assert _avalon_asset_status(raw_zero, self.SAT_DAY) == AssetStatus.OPEN

    def test_janela_horaria_utc(self):
        # MSFT de verdade: seg-sex, 14:40–21:00 UTC
        raw = self._raw(expiration_days=[1, 1, 1, 1, 1, 0, 0],
                        time_from="14:40:00", time_to="21:00:00")
        assert _avalon_asset_status(raw, self.TUE_NIGHT) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.TUE_DAY) == AssetStatus.OPEN

    def test_janela_duracao_zero_fechada(self):
        # AUS200/FRANCE40: 12:20:00-12:20:00 (janela sem duração)
        raw = self._raw(expiration_days=[0] * 7,
                        time_from="12:20:00", time_to="12:20:00")
        assert _avalon_asset_status(raw, self.TUE_DAY) == AssetStatus.CLOSED

    def test_otc_days_all_zero_fechado_no_fim_de_semana_nao(self):
        # EURUSD-OTC: days all-zero + 00:00-00:00 cotam 24/7
        raw = self._raw(expiration_days=[0] * 7, is_otc=True, type="Forex")
        assert _avalon_asset_status(raw, self.SUN_MORNING) == AssetStatus.OPEN
        assert _avalon_asset_status(raw, self.TUE_NIGHT) == AssetStatus.OPEN

    def test_crypto_24_7(self):
        raw = self._raw(expiration_days=[0] * 7, type="Crypto")
        assert _avalon_asset_status(raw, self.SAT_DAY) == AssetStatus.OPEN

    def test_forex_24_5_sem_agenda_no_payload(self):
        raw = self._raw(expiration_days=[0] * 7, type="Forex")
        assert _avalon_asset_status(raw, self.SAT_DAY) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.SUN_MORNING) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.SUN_NIGHT) == AssetStatus.OPEN
        assert _avalon_asset_status(raw, self.FRI_NIGHT) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.TUE_NIGHT) == AssetStatus.OPEN

    def test_acao_eua_pregao_regular(self):
        # GOLD/EEM: days all-zero + 00:00-00:00 -> segue NYSE/Nasdaq
        raw = self._raw(expiration_days=[0] * 7, type="Stock",
                        exchange="exchange_NYSE")
        # dezembro (horário padrão): pregão 14:30–21:00 UTC
        assert _avalon_asset_status(raw, self.TUE_DAY) == AssetStatus.OPEN
        assert _avalon_asset_status(raw, self.TUE_NIGHT) == AssetStatus.CLOSED
        assert _avalon_asset_status(raw, self.SAT_DAY) == AssetStatus.CLOSED
        # julho (horário de verão): pregão 13:30–20:00 UTC
        july = datetime(2026, 7, 14, 15, 0, tzinfo=timezone.utc)
        assert _avalon_asset_status(raw, july) == AssetStatus.OPEN
        july_late = datetime(2026, 7, 14, 20, 30, tzinfo=timezone.utc)
        assert _avalon_asset_status(raw, july_late) == AssetStatus.CLOSED

    def test_payload_sem_agenda_abre(self):
        # payloads antigos/minimalistas (sem days/janela) continuam abertos
        assert _avalon_asset_status({"id": 1, "name": "EURUSD"},
                                    self.TUE_NIGHT) == AssetStatus.OPEN
