"""
Adapter para Bullex (white-label Quadcode).

Reusa todo o fluxo do IQOptionAdapter — a plataforma é a mesma (canais
"authenticate"/buy/buy-options idênticos); muda o perfil de endpoints
(ws.trade.bull-ex.com / auth.trade.bull-ex.com) e o nome do broker nas
respostas. Hosts descobertos via GET https://api.trade.bull-ex.com/v1/endpoints.

Conecta por SSID (sem senha) ou por email/senha:
    POST /connections
    {
      "broker": "bullex",
      "ssid": "SEU_SSID_AQUI",
      "account_type": "practice"
    }

Hosts configuráveis via .env (se a corretora trocar de subdomínio):
    BULLEX_WS_HOST, BULLEX_AUTH_BASE, BULLEX_ORIGIN
"""
from ..iqoption.iqoption_adapter import IQOptionAdapter


class BullexAdapter(IQOptionAdapter):
    """Bullex — IQOptionAdapter sobre o perfil 'bullex'."""

    BROKER_NAME = "bullex"
    default_broker_profile = "bullex"
