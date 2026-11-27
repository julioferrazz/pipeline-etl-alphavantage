# Alpha Vantage Stock ETL

Pipeline de Engenharia de Dados (ETL) em Python orquestrado com **Apache Airflow** e **Docker**. Extrai cotações diárias do mercado financeiro através da API da **Alpha Vantage**, realiza a limpeza, tipagem e armazenamento em **Parquet** com **Pandas/PyArrow**, e persiste os registros em um banco **PostgreSQL 16** utilizando estratégia de *staging* e *upsert* idempotente.

---

## O que a API está puxando?

A extração consome o endpoint **`TIME_SERIES_DAILY`** da [Alpha Vantage](https://www.alphavantage.co/), utilizando:
- **Função (`function`):** `TIME_SERIES_DAILY` (série histórica diária)
- **Ativo(s) (`symbol`):** `IBM` por padrão *(suporta múltiplos ativos simultâneos via parâmetros do Airflow ou CLI)*
- **Tamanho (`outputsize`):** `compact` (retorna os últimos **100 pregões** por ativo)

Para cada dia negociado, o pipeline coleta e processa os seguintes campos:

| Coluna | Tipo no Banco | Descrição |
| :--- | :--- | :--- |
| `date` | `DATE` | Data do pregão (parte da chave primária) |
| `symbol` | `VARCHAR` | Código/ticker da ação (parte da chave primária) |
| `open` | `NUMERIC(10,2)` | Preço de abertura |
| `high` | `NUMERIC(10,2)` | Preço máximo atingido no dia |
| `low` | `NUMERIC(10,2)` | Preço mínimo atingido no dia |
| `close` | `NUMERIC(10,2)` | Preço de fechamento |
| `volume` | `BIGINT` | Volume total de ações negociadas |

---

## Principais Pontos da Arquitetura

- **Orquestração (`dags/alphavantage_etl_dag.py`):** DAG `alphavantage_pipeline_etl` escrita com **TaskFlow API** (`@dag`, `@task`), agendamento diário (`@daily`), retentativas automáticas em caso de falha na API, seleção dinâmica de ativos via `Param` (*Trigger DAG w/ config*), **Dynamic Task Mapping (`.expand()`)** para processar múltiplos ativos e controle de concorrência (`max_active_tis_per_dag=1`) na etapa de carga.
- **Extração (`src/extract.py`):** Requisição HTTP com `timeout=40`, validação de status e tratamento específico para mensagens de erro ou limite de requisições da Alpha Vantage (`Error Message`, `Information`, `Note`). Salva o retorno bruto em `data/raw/{symbol}_daily.json`.
- **Transformação (`src/transform.py`):** Converte o JSON para DataFrame Pandas, remove prefixos numéricos das colunas (ex.: `1. open` → `open`), converte tipos, arredonda valores monetários para 2 casas decimais, ordena cronologicamente e salva em **Parquet** (`data/processed/{symbol}_daily.parquet`) via PyArrow.
- **Carga Idempotente (`src/load.py` e `sql/Query.sql`):**
  1. Lê o arquivo `.parquet` gerado pela transformação e carrega os dados na tabela intermediária `staging_stock_prices`.
  2. Garante a criação da tabela final `daily_stock_prices` com chave primária composta `(symbol, date)`.
  3. Executa um **upsert** (`INSERT ... ON CONFLICT (symbol, date) DO UPDATE`), evitando duplicidades e atualizando valores caso o pipeline seja reexecutado.
- **Containerização (`Dockerfile` e `docker-compose.yml`):** Orquestra o banco **PostgreSQL 16** (`postgres:16-alpine` com *healthcheck* e volume persistente) e o container **Apache Airflow** (`apache/airflow:2.10.4-python3.12`) rodando em modo `standalone` na porta `8080`, com exemplos desativados (`AIRFLOW__CORE__LOAD_EXAMPLES: "False"`).

---

## Diagrama da Arquitetura

```mermaid
flowchart TD
    subgraph Orchestration["Orquestração"]
        AF["Apache Airflow<br/>(DAG Agendada)"]
    end

    subgraph Source["Fonte Externa"]
        API["Alpha Vantage API"]
    end

    subgraph Ingestion["Ingestão (Python / Docker)"]
        EXT["extract.py"]
        RAW[("Raw Layer<br/>JSON Bruto")]
    end

    subgraph Lakehouse["Databricks (Processamento & Lakehouse)"]
        BRZ[("Bronze<br/>Dados Brutos")]
        SLV[("Silver (PySpark)<br/>Limpeza, Tipagem & Dedup")]
        GLD[("Gold<br/>Métricas & Indicadores")]
    end

    subgraph Serving["Serving"]
        PG[("PostgreSQL 16<br/>daily_stock_prices")]
    end

    AF -. "1. Dispara extração" .-> EXT
    API --> EXT
    EXT --> RAW
    RAW -- "2. Ingestão" --> BRZ
    AF -. "3. Dispara Jobs" .-> SLV
    BRZ --> SLV
    SLV --> GLD
    GLD -- "4. Upsert / Sync" --> PG
```

---

## Estrutura do Projeto

```text
alphavantage-etl/
├── dags/
│   └── alphavantage_etl_dag.py  # DAG do Apache Airflow (TaskFlow + Dynamic Mapping)
├── data/
│   ├── raw/                     # JSONs brutos extraídos da API
│   └── processed/               # Arquivos Parquet tratados
├── sql/
│   ├── Query.sql                # DDL da tabela final e query de upsert
│   └── analytics.sql            # Consultas analíticas sobre os dados
├── src/
│   ├── extract.py               # Módulo de extração da API
│   ├── transform.py             # Módulo de limpeza, tipagem e geração de Parquet
│   └── load.py                  # Módulo de carga no PostgreSQL
├── .env.example                 # Modelo de variáveis de ambiente
├── docker-compose.yml           # Orquestração dos serviços (Postgres + Airflow)
├── Dockerfile                   # Imagem Apache Airflow + dependências do ETL
├── main.py                      # Execução direta via CLI (--symbols)
└── requirements.txt             # Dependências Python
```

---

## Como Rodar via Docker

### Pré-requisitos
- [Docker](https://www.docker.com/) e **Docker Compose** instalados.
- Uma chave de API gratuita da [Alpha Vantage](https://www.alphavantage.co/support/#api-key).

### 1. Configure as variáveis de ambiente

Crie um arquivo `.env` na raiz do projeto a partir do `.env.example`:

```bash
cp .env.example .env
```

Preencha o `.env` com sua chave da API e as credenciais do banco (mantenha `POSTGRES_HOST=postgres` para a comunicação entre os containers):

```env
ALPHA_VANTAGE_API_KEY=sua_chave_aqui
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=stocks_db
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
```

### 2. Suba os serviços (PostgreSQL + Apache Airflow)

Na raiz do projeto, execute:

```bash
docker compose up --build -d
```

O Docker Compose irá:
1. Subir o container do **PostgreSQL** (`postgres:16-alpine`) e aguardar o banco ficar saudável (*healthcheck*).
2. Construir a imagem do serviço **`etl`** (`apache/airflow:2.10.4-python3.12`) e iniciar o **Apache Airflow** em modo `standalone`.
3. Mapear os diretórios locais `./data`, `./dags`, `./src` e `./sql` para dentro do container.

### 3. Acesse e execute o pipeline

* **Via Interface Web do Airflow:**
  1. Acesse **`http://localhost:8080`** no navegador.
  2. Obtenha o usuário e senha gerados pelo modo `standalone` nos logs do container:
     ```bash
     docker compose logs etl | grep -i password
     ```
     *(No PowerShell: `docker compose logs etl | Select-String "password"`)*
  3. Ative a DAG **`alphavantage_pipeline_etl`** e clique em **Trigger DAG w/ config** para escolher a lista de ativos desejada (ex.: `["IBM", "AAPL"]`).

* **Via CLI dentro do container (execução direta sem aguardar agendamento):**
  ```bash
  docker compose exec etl python main.py --symbols IBM AAPL
  ```

### Comandos úteis do Docker

- **Acompanhar os logs do Airflow:**
  ```bash
  docker compose logs -f etl
  ```
- **Consultar os dados diretamente no PostgreSQL do container:**
  ```bash
  docker compose exec postgres psql -U postgres -d stocks_db -c "SELECT * FROM daily_stock_prices ORDER BY date DESC LIMIT 10;"
  ```
- **Encerrar os containers:**
  ```bash
  docker compose down
  ```
- **Encerrar os containers e apagar os dados persistidos do banco:**
  ```bash
  docker compose down -v
  ```
