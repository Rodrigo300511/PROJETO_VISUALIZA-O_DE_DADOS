# PNAD ETL Pipeline — Contexto do Projeto

## O que este projeto faz

Pipeline ETL completo para dois domínios de dados públicos brasileiros:

1. **Mercado de trabalho** — PNAD Contínua (IBGE): extrai indicadores trimestrais via API REST, normaliza e persiste em três camadas (Bronze → Silver → Gold), expõe via UI web e MCP server.
2. **Educação** — IDEB (INEP/MEC): baixa planilhas Excel públicas do portal do INEP, transforma em mart analítico por município, integra com a camada Gold do PNAD para análise cruzada.

## Arquitetura

### Medalion Architecture

```
IBGE API (JSON aninhado)
    ↓
[Bronze] MongoDB Atlas — snapshot imutável do JSON bruto
    ↓
[Silver] MongoDB Atlas — documentos normalizados, tipados, indexados
    ↓
[Gold]   SQLite local  — star schema relacional para SQL analytics

INEP Excel (download HTTP direto)
    ↓
[Gold]   SQLite local  — mart educação × empregabilidade por município
```

### Estrutura de Diretórios

```
pnad_etl/
├── pipeline.py              # Orquestrador Prefect — ETL PNAD Contínua
├── pipeline_educacao.py     # Orquestrador Prefect — ETL IDEB (INEP)
├── app.py                   # Interface Streamlit (3 abas: ETL / AI / Educação)
├── pnad_gold.db             # SQLite Gold layer (PNAD + Educação)
├── requirements.txt
├── .env / .env.example
└── src/
    ├── extract/
    │   ├── base_extractor.py      # ABC: interface para extractors
    │   ├── ibge_extractor.py      # Client HTTP da API IBGE c/ retry
    │   └── inep_extractor.py      # Download IDEB + Censo Escolar do INEP
    ├── transform/
    │   ├── pnad_transformer.py    # Normalização PNAD e geração de chave única
    │   └── educacao_transformer.py # Consolida IDEB EF1 + EF2 + EM em documentos
    ├── load/
    │   ├── base_loader.py         # ABC: interface para loaders
    │   ├── mongo_loader.py        # Upsert bulk no MongoDB (Bronze + Silver)
    │   ├── sqlite_loader.py       # INSERT OR REPLACE no SQLite (Gold PNAD)
    │   └── educacao_loader.py     # INSERT OR REPLACE no SQLite (Gold Educação + mart)
    └── mcp/
        └── mcp_server.py          # FastMCP server — ferramentas PNAD + Educação
```

## Stack Tecnológica

| Componente | Tecnologia |
|---|---|
| Linguagem | Python 3.13 |
| HTTP / Resiliência | `requests` + `tenacity` (exponential backoff) |
| NoSQL | MongoDB Atlas (`pymongo`) — Bronze e Silver |
| SQL | SQLite3 nativo — Gold |
| Orquestração | Prefect 3 |
| UI | Streamlit |
| IA / LLM | FastMCP + OpenAI SDK |
| Config | `python-dotenv` |

## Fluxo de Dados — PNAD Contínua

### Extração (`IBGEExtractor`)
- Chama a API IBGE Agregados v3 (tabela 4093 — PNAD Contínua)
- Parâmetros configuráveis via `.env`: `IBGE_AGREGADO`, `IBGE_PERIODOS`, `IBGE_VARIAVEIS`, `IBGE_LOCALIDADES`, `IBGE_CLASSIFICACAO`
- Retry automático com backoff exponencial em falhas HTTP

### Transformação (`PNADTransformer`)
- Desnormaliza JSON aninhado em documentos planos
- Converte período: `"202301"` → `"2023T1"` (trimestre sem zero à esquerda — formato canônico)
- Trata valores nulos: strings `"..."`, `"-"`, `"X"`, `""`, `"NA"`, `"nd"` → `valor=None, valor_disponivel=False`
- Gera `chave_unica` = MD5(`periodo_raw_uf_variavel_sexo`) — chave determinística para idempotência

### Carga (Loaders PNAD)
- **Bronze** — insert append-only no MongoDB; preserva JSON original intacto
- **Silver** — bulk upsert no MongoDB filtrando por `chave_unica`; cria índices em `(uf, periodo)`, `(variavel_codigo, periodo)`, `(sexo, uf, periodo)`
- **Gold** — `INSERT OR REPLACE` no SQLite; filtra apenas `valor_disponivel == True`

### Schema Gold PNAD (SQLite)

```sql
dim_variavel (variavel_codigo PK, variavel, unidade)
dim_uf       (uf_codigo PK, uf, nivel_territorial)
fato_pnad    (chave_unica PK, variavel_codigo FK, uf_codigo FK,
              periodo, sexo_codigo, sexo, valor REAL, unidade, data_carga)
```

**Estado atual:** `dim_variavel` = 3 · `dim_uf` = 28 · `fato_pnad` = 11.160 linhas

## Fluxo de Dados — Educação (IDEB)

### Extração (`INEPExtractor`)
- Baixa planilhas Excel públicas do portal `download.inep.gov.br`
- Segmentos: `anos_iniciais`, `anos_finais`, `ensino_medio`
- Tenta 2023 primeiro, cai para 2021 e 2019 como fallback
- **SSL**: o INEP usa certificado ICP-Brasil não incluso no bundle padrão do Python — `verify=False` + `urllib3.disable_warnings()` apenas para este extractor
- Filtra automaticamente para UF = `"PE"` (Pernambuco)
- Colunas de ano no formato INEP: `VL_OBSERVADO_2021` (underscore, não espaço) — regex usa `[_\s]*`

### Transformação (`EducacaoTransformer`)
- Concatena DataFrames de EF1 + EF2 + EM (quando disponível)
- Gera `chave_unica` = MD5(`municipio_codigo_rede_segmento_ano`)
- Enriquece com taxas de rendimento e distorção (quando disponíveis no Censo Escolar)

### Carga (`EducacaoLoader`)
- Popula `dim_municipio` e `fato_educacao`
- Reconstrói `mart_educacao_empregabilidade` via LEFT JOIN entre IDEB municipal e PNAD estadual (PE)
- Migração automática de colunas: `ALTER TABLE ADD COLUMN` com `try/except` para idempotência

### Schema Gold Educação (SQLite)

```sql
dim_municipio  (municipio_codigo PK, municipio, uf)

fato_educacao  (chave_unica PK, municipio_codigo FK,
                municipio, uf, rede, segmento, ano,
                ideb, meta_ideb,
                taxa_aprovacao, taxa_reprovacao, taxa_abandono,
                distorcao_idade_serie, fonte_ideb, fonte_censo, data_carga)

mart_educacao_empregabilidade (
    municipio_codigo, ano PK,
    ideb_anos_iniciais, meta_ideb_iniciais,
    ideb_anos_finais,  meta_ideb_finais,
    ideb_ensino_medio, meta_ideb_em,
    taxa_aprovacao, taxa_reprovacao, taxa_abandono, distorcao_idade_serie,
    desocupacao_uf, informalidade_uf, participacao_uf,  -- nível estadual PE
    periodo_pnad, nota_metodologica, data_atualizacao
)
```

> **Limitação metodológica registrada em dados:** `desocupacao_uf`, `informalidade_uf` e `participacao_uf` representam Pernambuco como estado (PNAD Contínua não é representativa ao nível municipal). Essa limitação é gravada no campo `nota_metodologica` de cada linha do mart.

## Interfaces de Acesso

### 1. CLI via Prefect
```bash
python pipeline.py            # ETL PNAD
python pipeline_educacao.py   # ETL IDEB
```

### 2. Streamlit UI (`app.py`)
```bash
streamlit run app.py
```
- **Aba "Pipeline ETL"** — trigger manual do ETL PNAD com status em tempo real
- **Aba "AI Analyst"** — chat com GPT-4o-mini + ferramentas MCP para consultas em linguagem natural
- **Aba "Educação × Empregabilidade"** — análise visual da pergunta *"municípios com melhor educação têm maior empregabilidade em Pernambuco?"*; inclui jornada histórica de PE, correlação temporal IDEB × PNAD, distribuição municipal e ranking Top 5 / Bottom 5

### 3. MCP Server (`src/mcp/mcp_server.py`)
Ferramentas PNAD:
- `consultar_pnad(variavel, uf, sexo, periodo)` — query parametrizada
- `listar_periodos()` — trimestres disponíveis
- `listar_ufs()` — estados com dados
- `top_desocupacao(periodo, n)` — ranking de estados por desemprego
- `comparar_sexo(variavel, uf, periodo)` — gap de gênero

Ferramentas Educação:
- `top_municipios_ideb(segmento, ano, top_n, ordenacao)` — ranking municipal por IDEB
- `resumo_educacao_pernambuco(ano)` — estatísticas descritivas + contexto PNAD
- `evolucao_municipio_educacao(municipio, segmento)` — série temporal por município
- `correlacao_educacao(ano)` — correlações de Pearson IDEB × empregabilidade
- `melhor_relacao_educacao_empregabilidade(ano, top_n)` — municípios com melhor combinação

## Variáveis de Ambiente (`.env`)

| Variável | Descrição |
|---|---|
| `DB_USER`, `DB_PASSWORD` | Credenciais MongoDB Atlas |
| `MONGO_URI` | URI de conexão (ou construída a partir de user/password) |
| `MONGO_DB_NAME` | Nome do banco (padrão: `ibge_pnad`) |
| `MONGO_BRONZE_COLLECTION` | Coleção Bronze |
| `MONGO_SILVER_COLLECTION` | Coleção Silver |
| `SQLITE_DB_PATH` | Caminho do SQLite (padrão: `pnad_gold.db`) |
| `IBGE_BASE_URL` | URL base da API IBGE |
| `IBGE_AGREGADO` | Código da tabela PNAD (4093) |
| `IBGE_PERIODOS`, `IBGE_VARIAVEIS`, `IBGE_LOCALIDADES`, `IBGE_CLASSIFICACAO` | Parâmetros de extração |

## Convenções de Dados

### Formato de período
- **Canônico**: `"2023T1"`, `"2023T2"`, `"2023T3"`, `"2023T4"` (trimestre sem zero à esquerda)
- **Raw IBGE** (armazenado em `periodo_raw`): `"202301"`, `"202302"`, `"202303"`, `"202304"`
- O MCP server aceita ambos os formatos via regex `T0?{tri}`

### Campos Silver / Gold PNAD
| Campo | Exemplo de valor |
|---|---|
| `periodo` | `"2023T1"` |
| `periodo_raw` | `"202301"` |
| `uf` | `"Pernambuco"`, `"São Paulo"`, `"Brasil"` |
| `nivel_territorial` | `"Unidade da Federação"` (estados), `"Brasil"` (nacional) |
| `sexo` | `"Total"`, `"Homens"`, `"Mulheres"` |
| `variavel_codigo` | `"4099"` (desocupação), `"12466"` (informalidade), `"4096"` (participação) |

### Campos Gold Educação
| Campo | Exemplo de valor |
|---|---|
| `segmento` | `"anos_iniciais"`, `"anos_finais"`, `"ensino_medio"` |
| `rede` | `"Pública"`, `"Privada"`, `"Total"` |
| `ano` | `2005`, `2007`, ..., `2021`, `2023` (bienal) |
| `ideb` | `4.2` (escala 0–10) |
| `municipio_codigo` | `"2600100"` (código IBGE 7 dígitos) |

## Decisões de Design

- **Idempotência PNAD**: `chave_unica` MD5 baseada em `periodo_raw` garante que reexecutar não duplica
- **Idempotência Educação**: `chave_unica` MD5 baseada em `municipio_codigo_rede_segmento_ano`
- **Resiliência**: `tenacity` com backoff exponencial nas chamadas HTTP
- **Abstração**: `BaseExtractor` e `BaseLoader` permitem adicionar novas fontes sem alterar a orquestração
- **Batches**: bulk_write em lotes de 500 documentos para eficiência no MongoDB
- **Ordem de carga Gold**: dimensões sempre gravadas antes das tabelas fato para respeitar FKs
- **SSL INEP**: `verify=False` isolado apenas no `INEPExtractor` — não afeta outras chamadas HTTP do projeto
- **Transparência**: limitação de granularidade (PNAD estadual vs IDEB municipal) registrada tanto no campo `nota_metodologica` do mart quanto na UI da aba de Educação

## Como Executar

```bash
# 1. Instalar dependências
pip install -r requirements.txt

# 2. Configurar variáveis de ambiente
cp .env.example .env
# editar .env com credenciais MongoDB e parâmetros IBGE

# 3. Rodar pipeline PNAD ETL
python pipeline.py

# 4. Rodar pipeline Educação ETL
python pipeline_educacao.py

# 5. Interface web
streamlit run app.py

# 6. MCP Server
python src/mcp/mcp_server.py
```
