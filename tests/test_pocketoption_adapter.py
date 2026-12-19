"""
Testes para o PocketOptionAdapter
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from src.adapters.pocketoption import PocketOptionAdapter
from src.core.errors import BrokerError, ErrorCodes
from src.core.models import (
    AccountType,
    AssetType,
    ConnectionStatus,
    OrderDirection,
    OrderRequest,
    OrderStatus,
)


class TestPocketOptionAdapter:
    """Testes do adapter Pocket Option"""

    def test_adapter_initialization(self):
        """Testa inicialização do adapter"""
        adapter = PocketOptionAdapter()
        assert adapter.BROKER_NAME == "pocketoption"
        assert adapter._api is None
        assert adapter._connected is False
        assert adapter._authenticated is False

    def test_not_connected_error(self):
        """Testa erro quando não conectado"""
        adapter = PocketOptionAdapter()
        with pytest.raises(BrokerError) as exc_info:
            import asyncio
            asyncio.run(adapter.get_balance())
        assert exc_info.value.code == ErrorCodes.CONNECTION_FAILED
        assert exc_info.value.broker == "pocketoption"

    @pytest.mark.asyncio
    async def test_connect_requires_ssid(self):
        """Testa que conexão requer SSID"""
        adapter = PocketOptionAdapter()
        with pytest.raises(BrokerError) as exc_info:
            await adapter.connect({})
        assert exc_info.value.code == ErrorCodes.INVALID_CREDENTIALS

    @pytest.mark.asyncio
    async def test_connect_missing_library(self):
        """Testa erro quando biblioteca não instalada"""
        adapter = PocketOptionAdapter()
        with patch.dict('sys.modules', {'pocketoptionapi': None}):
            with pytest.raises(BrokerError) as exc_info:
                await adapter.connect({"ssid": "test"})
            # Pode ser NOT_SUPPORTED ou ImportError tratado
            assert exc_info.value.broker == "pocketoption"

    @pytest.mark.asyncio
    async def test_disconnect_cleanup(self):
        """Testa limpeza após desconexão"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._authenticated = True
        adapter._api = MagicMock()
        adapter._subscriptions = {"test": {}}
        adapter._cached_assets = {"EURUSD": {}}

        await adapter.disconnect()

        assert adapter._api is None
        assert adapter._connected is False
        assert adapter._authenticated is False
        assert len(adapter._subscriptions) == 0
        assert len(adapter._cached_assets) == 0

    @pytest.mark.asyncio
    async def test_get_status_disconnected(self):
        """Testa status quando desconectado"""
        adapter = PocketOptionAdapter()
        status = await adapter.get_status()
        assert status["status"] == ConnectionStatus.DISCONNECTED.value

    def test_map_asset_type(self):
        """Testa mapeamento de categorias de ativos"""
        adapter = PocketOptionAdapter()
        assert adapter._map_asset_type("forex") == AssetType.FOREX
        assert adapter._map_asset_type("crypto") == AssetType.CRYPTO
        assert adapter._map_asset_type("cfd") == AssetType.CFD
        assert adapter._map_asset_type("turbo") == AssetType.TURBO
        assert adapter._map_asset_type("binary") == AssetType.BINARY
        assert adapter._map_asset_type("unknown") == AssetType.BINARY

    @pytest.mark.asyncio
    async def test_get_candles_unsupported_timeframe(self):
        """Testa erro para timeframe não suportado"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()

        with pytest.raises(BrokerError) as exc_info:
            await adapter.get_candles("EURUSD_otc", 7, 100)  # 7 minutos não suportado
        assert exc_info.value.code == ErrorCodes.NOT_SUPPORTED

    @pytest.mark.asyncio
    async def test_cancel_order_not_supported(self):
        """Testa que cancelamento não é suportado"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()

        with pytest.raises(BrokerError) as exc_info:
            await adapter.cancel_order("test-order-id")
        assert exc_info.value.code == ErrorCodes.NOT_SUPPORTED

    @pytest.mark.asyncio
    async def test_subscribe_candles(self):
        """Testa inscrição em candles"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()
        adapter._api.subscribe = MagicMock()

        callback = MagicMock()
        sub_id = await adapter.subscribe_candles("EURUSD_otc", 1, callback)

        assert sub_id is not None
        assert sub_id in adapter._subscriptions
        assert adapter._subscriptions[sub_id]["asset"] == "EURUSD_otc"
        assert adapter._subscriptions[sub_id]["timeframe"] == 1
        assert adapter._subscriptions[sub_id]["callback"] == callback

    @pytest.mark.asyncio
    async def test_unsubscribe_candles(self):
        """Testa cancelamento de inscrição"""
        adapter = PocketOptionAdapter()
        adapter._subscriptions = {"test-id": {"active": True}}

        await adapter.unsubscribe_candles("test-id")

        assert "test-id" not in adapter._subscriptions

    @pytest.mark.asyncio
    async def test_place_order_success(self):
        """Testa envio de ordem bem-sucedido"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()
        adapter._api.buy = MagicMock(return_value=({"id": "order-123"}, True))

        order = OrderRequest(
            asset="EURUSD_otc",
            direction=OrderDirection.CALL,
            amount=10.0,
            expiration=1,
        )

        response = await adapter.place_order(order)

        assert response.id == "order-123"
        assert response.status == OrderStatus.ACCEPTED
        assert response.broker == "pocketoption"
        assert "order-123" in adapter._last_order_amounts
        assert adapter._last_order_amounts["order-123"] == 10.0

    @pytest.mark.asyncio
    async def test_place_order_rejected(self):
        """Testa ordem rejeitada"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()
        adapter._api.buy = MagicMock(return_value=({}, False))

        order = OrderRequest(
            asset="EURUSD_otc",
            direction=OrderDirection.PUT,
            amount=10.0,
            expiration=1,
        )

        with pytest.raises(BrokerError) as exc_info:
            await adapter.place_order(order)
        assert exc_info.value.code == ErrorCodes.ORDER_REJECTED

    @pytest.mark.asyncio
    async def test_get_account(self):
        """Testa obtenção de dados da conta"""
        adapter = PocketOptionAdapter()
        adapter._connected = True
        adapter._api = MagicMock()
        adapter._account_id = "test-uid-123"

        account = await adapter.get_account()

        assert account.id == "test-uid-123"
        assert account.broker == "pocketoption"
        assert account.type == AccountType.DEMO
        assert account.currency == "USD"
