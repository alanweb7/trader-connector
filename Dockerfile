FROM python:3.11-slim

WORKDIR /app

# Instalar dependências do sistema (incluindo as do Playwright/Chromium)
RUN apt-get update && apt-get install -y \
    gcc \
    git \
    # Playwright/Chromium dependencies
    libnss3 \
    libnspr4 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libcups2 \
    libdrm2 \
    libxkbcommon0 \
    libxcomposite1 \
    libxdamage1 \
    libxfixes3 \
    libxrandr2 \
    libgbm1 \
    libpango-1.0-0 \
    libcairo2 \
    libasound2 \
    libatspi2.0-0 \
    libxshmfence1 \
    fonts-liberation \
    fonts-noto-color-emoji \
    && rm -rf /var/lib/apt/lists/*

# Copiar arquivos de dependência
COPY pyproject.toml .
COPY src/ src/

# Instalar dependências
RUN pip install --no-cache-dir .

# Instalar pocketoptionapi SEM dependências (o setup.py fixa
# websocket-client==0.56 que conflita com iqoptionapi >=1.5).
# As deps reais (pandas, tzlocal, backoff) já vieram via pyproject.toml.
RUN pip install --no-cache-dir --no-deps \
    git+https://github.com/chema-creator/PocketOptionApi.git

# Instalar Chromium do Playwright (para login automático Pocket Option)
# --with-deps não funciona no buildx/QEMU; as deps do sistema já estão
# instaladas via apt-get acima.
RUN playwright install chromium

# Copiar resto do código
COPY . .

# Expor porta
EXPOSE 8000

# Comando para executar
CMD ["uvicorn", "src.server:app", "--host", "0.0.0.0", "--port", "8000"]