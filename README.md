# ELE - Sistema de ETL com FastAPI e Dagster

Um projeto completo de pipeline ETL (Extract, Transform, Load) que integra uma API FastAPI, orquestração com Dagster e duas bases de dados PostgreSQL para processamento de dados de energia.

## 📋 Visão Geral do Projeto

O sistema é composto por:

- **API FastAPI**: Fornece acesso aos dados da base de dados fonte
- **Banco de Dados Fonte (PostgreSQL)**: Armazena os dados brutos originais
- **Banco de Dados Alvo (PostgreSQL)**: Armazena dados processados e agregados
- **Dagster**: Orquestra o pipeline de ETL e agendamento de tarefas
- **Scripts ETL**: Processam dados da API e armazenam no banco alvo

## 🏗️ Arquitetura

```
┌─────────────────────────────────────────────────────────────┐
│                    Docker Compose Network                    │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────────┐       ┌──────────────────┐            │
│  │  Source DB       │       │  Target DB       │            │
│  │  (PostgreSQL)    │       │  (PostgreSQL)    │            │
│  │  Port: 5432      │       │  Port: 5433      │            │
│  └──────────────────┘       └──────────────────┘            │
│           △                          △                       │
│           │                          │                       │
│  ┌────────┴──────────┐      ┌───────┴──────────┐            │
│  │   FastAPI        │      │    Dagster       │            │
│  │   (API)          │      │    (Orquestrador)│            │
│  │   Port: 8000     │      │    Port: 3000    │            │
│  │                  │      │                  │            │
│  └──────────────────┘      └──────────────────┘            │
│           │                          │                       │
│           └──────────┬───────────────┘                       │
│                      │                                       │
│              ETL Scripts/Assets                              │
│                                                               │
└─────────────────────────────────────────────────────────────┘
```

## 🚀 Como Executar o Projeto

### Pré-requisitos

- **Docker** e **Docker Compose** instalados
- **Git** (opcional, para clonar o repositório)
- Porta 5432, 5433, 8000 e 3000 disponíveis

### Opção 1: Executar com Docker Compose (Recomendado)

A forma mais simples de executar tudo junto:

```bash
# 1. Clone ou navegue para o diretório do projeto
cd ele

# 2. Inicie todos os serviços
docker-compose up -d

# 3. Aguarde alguns segundos para os serviços iniciarem
# Verifique se tudo está funcionando:
docker-compose ps
```

**Espere 30-60 segundos para todos os containers ficarem prontos.**


## 📡 Acessando os Serviços

Após iniciar o projeto com sucesso, você pode acessar:

| Serviço | URL | Descrição |
|---------|-----|-----------|
| **FastAPI** | http://localhost:8000 | API para consultar dados da base fonte |
| **FastAPI Docs** | http://localhost:8000/docs | Documentação interativa (Swagger UI) |
| **Dagster UI** | http://localhost:3000 | Interface de orquestração de pipelines |
| **Source DB** | localhost:5432 | PostgreSQL com dados originais |
| **Target DB** | localhost:5433 | PostgreSQL com dados agregados |

## 🔌 Conectando aos Bancos de Dados

### Banco de Dados Fonte

```
Host: localhost
Port: 5432
Database: source_db
User: source_user
Password: source_pass
```

### Banco de Dados Alvo

```
Host: localhost
Port: 5433
Database: target_db
User: target_user
Password: target_pass
```

Exemplo de conexão com `psql`:

```bash
# Conectar ao banco fonte
psql -h localhost -p 5432 -U source_user -d source_db

# Conectar ao banco alvo
psql -h localhost -p 5433 -U target_user -d target_db
```

Usar scrips de criação de banco de dados da pasta init-scripts para montar os bancos

## 📚 Endpoints da API

### GET `/`
Retorna mensagem de status da API.

**Response:**
```json
{
  "message": "Source Database API is running"
}
```

### GET `/health`
Verifica a saúde da API e conexão com o banco de dados.

**Response:**
```json
{
  "status": "healthy",
  "database": "connected"
}
```

### GET `/data`
Obtém dados filtrados por intervalo de datas e variáveis específicas.

**Parâmetros:**
- `start_date` (required): Data inicial (formato: YYYY-MM-DD HH:MM:SS)
- `end_date` (required): Data final (formato: YYYY-MM-DD HH:MM:SS)
- `variables` (optional): Variáveis desejadas separadas por vírgula (wind_speed, power, ambient_temperature)

**Exemplo:**
```bash
curl "http://localhost:8000/data?start_date=2024-01-01%2000:00:00&end_date=2024-01-02%2000:00:00&variables=wind_speed,power"
```

**Response:**
```json
[
  {
    "timestamp": "2024-01-01T10:30:00",
    "wind_speed": 5.2,
    "power": 1250.5,
    "ambient_temperature": 22.3
  },
  {
    "timestamp": "2024-01-01T10:31:00",
    "wind_speed": 5.3,
    "power": 1260.2,
    "ambient_temperature": 22.4
  }
]
```

## 🔄 Pipeline ETL com Dagster

O Dagster orquestra o pipeline ETL com as seguintes funcionalidades:

1. **Extração**: Busca dados da API FastAPI
2. **Transformação**: Realiza agregações (média, mínimo, máximo, desvio padrão)
3. **Carregamento**: Armazena dados agregados no banco alvo

### Variáveis Agregadas

O sistema calcula as seguintes estatísticas para cada período:

- **Wind Speed**: média, mínimo, máximo, desvio padrão
- **Power**: média, mínimo, máximo, desvio padrão

## 🛑 Parando os Serviços

```bash
# Parar todos os containers
docker-compose stop

# Parar e remover todos os containers
docker-compose down

# Remover todos os containers, volumes e networks
docker-compose down -v
```

## 📊 Scripts ETL

### `etl/scripts/etl_scripts.py`
Script principal para:
- Inicializar banco de dados alvo
- Buscar dados da API
- Processar e agregar dados
- Armazenar no banco alvo

### `etl/scripts/dagster_assets.py`
Define os assets do Dagster para orquestração de tarefas.

## 🔧 Configuração e Variáveis de Ambiente

As configurações estão definidas no `docker-compose.yml`:

### Variáveis de Ambiente

| Variável | Valor | Serviço |
|----------|-------|---------|
| `POSTGRES_DB` | source_db / target_db | Bancos de dados |
| `POSTGRES_USER` | source_user / target_user | Usuários |
| `POSTGRES_PASSWORD` | source_pass / target_pass | Senhas |
| `DATABASE_URL` | postgresql://... | API FastAPI |
| `SOURCE_DB_URL` | postgresql://... | Dagster |
| `TARGET_DB_URL` | postgresql://... | Dagster |
| `API_BASE_URL` | http://api:8000 | Dagster |

## 🐛 Troubleshooting

### "Port already in use"
Se alguma porta estiver em uso, você pode modificar as portas no `docker-compose.yml`:

```yaml
ports:
  - "5432:5432"  # Mudar primeiro número para outra porta
```

### "Connection refused"
Aguarde 30-60 segundos para todos os containers ficarem prontos. Verifique com:

```bash
docker-compose ps
docker-compose logs
```

### Visualizar Logs de um Serviço Específico

```bash
docker-compose logs api
docker-compose logs dagster
docker-compose logs source-db
```

### Remover e Reiniciar do Zero

```bash
docker-compose down -v
docker-compose up -d
```

## 📁 Estrutura de Diretórios

```
ele/
├── api/                    # API FastAPI
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       └── main.py
├── etl/                    # Scripts e configuração de ETL
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── dagster.yaml
│   ├── workspace.yml
│   └── scripts/
│       ├── etl_scripts.py
│       └── dagster_assets.py
├── dagster/                # Configuração Dagster
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── dagster.yaml
│   └── workspace.yml
├── dagster-home/           # Home do Dagster (persistência)
│   └── storage/
├── init-scripts/           # Scripts de inicialização de BD
│   ├── source/
│   │   └── init-source-db.sql
│   └── target/
│       └── create-target-db.sql
└── docker-compose.yml      # Orquestração dos containers
```

