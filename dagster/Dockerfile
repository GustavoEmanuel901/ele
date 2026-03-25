FROM python:3.10-slim

# Instalar dependências do sistema
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Instalar Dagster e dependências com versões específicas
RUN pip install --no-cache-dir \
    dagster==1.7.0 \
    dagster-webserver==1.7.0 \
    pandas==2.1.4 \
    httpx==0.25.2 \
    sqlalchemy==2.0.23 \
    psycopg2-binary==2.9.9 \
    pendulum==2.1.2

# Criar diretório de trabalho
WORKDIR /opt/dagster/app

# Criar diretório para logs
RUN mkdir -p /opt/dagster/storage/logs

# Expor porta
EXPOSE 3000

# Comando para iniciar
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000"]