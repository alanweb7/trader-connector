FROM python:3.11-slim

WORKDIR /app

# Instalar dependências do sistema
RUN apt-get update && apt-get install -y \
    gcc \
    git \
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

# Copiar resto do código
COPY . .

# Expor porta
EXPOSE 8000

# Comando para executar
CMD ["uvicorn", "src.server:app", "--host", "0.0.0.0", "--port", "8000"]