"""
Serviço de login automático na Pocket Option via Playwright.

Usa um browser headless para:
1. Abrir pocketoption.com
2. Fazer login com e-mail/senha
3. Capturar a mensagem de auth do WebSocket (SSID)
4. Retornar o SSID para o adapter conectar

Requer playwright instalado:
    pip install playwright
    playwright install chromium
"""
import asyncio
import json
import re
import logging
from typing import Optional, Tuple

logger = logging.getLogger(__name__)

# URL de login da Pocket Option
LOGIN_URL = "https://pocketoption.com/en/login/"
CABINET_URL = "https://pocketoption.com/en/cabinet/quick-high-low/BRL"


async def login_and_capture_ssid(
    email: str,
    password: str,
    is_demo: bool = True,
    timeout: float = 45.0,
) -> Tuple[Optional[str], Optional[str]]:
    """
    Faz login na Pocket Option e captura o SSID do WebSocket.

    Args:
        email: E-mail da conta
        password: Senha da conta
        is_demo: True para conta demo, False para real
        timeout: Timeout total em segundos

    Returns:
        (ssid, error) — ssid é a string de auth ou None se falhou
    """
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        return None, "playwright not installed. Run: pip install playwright && playwright install chromium"

    ssid_captured = asyncio.Event()
    ssid_result: dict = {"ssid": None}

    async with async_playwright() as p:
        # Lançar Chromium headless
        browser = await p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
            ],
        )

        try:
            context = await browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                locale="pt-BR",
                viewport={"width": 1280, "height": 720},
            )

            page = await context.new_page()

            # Capturar mensagens WebSocket para extrair o SSID
            async def on_websocket(ws):
                logger.info(f"[PO-Login] WebSocket opened: {ws.url}")

                def on_frame_sent(frame):
                    # Procurar pela mensagem de auth: 42["auth",{...}]
                    if "42" in frame and "auth" in frame and "sessionToken" in frame:
                        logger.info("[PO-Login] Auth message captured!")
                        ssid_result["ssid"] = frame
                        ssid_captured.set()

                def on_frame_received(frame):
                    # Também capturar respostas que contenham dados de sessão
                    if "sessionToken" in frame or ("auth" in frame and "42" in frame):
                        logger.info("[PO-Login] Auth response captured!")
                        if not ssid_result["ssid"]:
                            ssid_result["ssid"] = frame
                            ssid_captured.set()

                ws.on("framesent", on_frame_sent)
                ws.on("framereceived", on_frame_received)

            page.on("websocket", on_websocket)

            # 1. Abrir página de login
            logger.info("[PO-Login] Opening login page...")
            await page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=15000)

            # 2. Preencher e-mail e senha
            logger.info("[PO-Login] Filling credentials...")
            await page.fill("#email", email)
            await page.fill("#password", password)

            # 3. Clicar em Sign In
            logger.info("[PO-Login] Submitting...")
            await page.click("button[type='submit']")

            # 4. Aguardar redirecionamento para o cabinet
            logger.info("[PO-Login] Waiting for redirect...")
            try:
                await page.wait_for_url("**/cabinet/**", timeout=20000)
            except Exception:
                # Pode já estar logado ou haver CAPTCHA
                current_url = page.url
                if "login" in current_url:
                    # Verificar se há mensagem de erro
                    error_msg = await page.text_content(".ajax-message") or ""
                    if error_msg.strip():
                        return None, f"Login failed: {error_msg.strip()}"
                    # Verificar se há CAPTCHA
                    captcha_visible = await page.is_visible(".js-recaptcha-block:not(.hidden)")
                    if captcha_visible:
                        return None, "CAPTCHA required — cannot auto-login. Use SSID instead."
                    return None, f"Login did not redirect. Current URL: {current_url}"

            # 5. Aguardar WebSocket conectar e enviar auth
            logger.info("[PO-Login] Waiting for WebSocket auth...")
            try:
                await asyncio.wait_for(ssid_captured.wait(), timeout=15.0)
            except asyncio.TimeoutError:
                # Tentar forçar reconexão do WebSocket
                await page.reload(wait_until="domcontentloaded")
                try:
                    await asyncio.wait_for(ssid_captured.wait(), timeout=15.0)
                except asyncio.TimeoutError:
                    return None, "Timeout waiting for WebSocket auth message"

            ssid = ssid_result["ssid"]
            if not ssid:
                return None, "SSID not captured from WebSocket"

            # 6. Validar formato do SSID
            if '42["auth"' not in ssid and "42['auth'" not in ssid:
                # Tentar extrair de outro formato
                auth_match = re.search(r'42\["auth",\s*\{.*?\}\]', ssid)
                if auth_match:
                    ssid = auth_match.group(0)
                else:
                    return None, f"Captured message is not an auth message: {ssid[:100]}"

            logger.info(f"[PO-Login] SSID captured successfully: {ssid[:60]}...")
            return ssid, None

        finally:
            await browser.close()


def is_playwright_available() -> bool:
    """Verifica se o Playwright está instalado."""
    try:
        import playwright  # noqa: F401
        return True
    except ImportError:
        return False
