# Pipeline ETL — PNAD Contínua + Educação (IBGE / INEP)

Pipeline completo de engenharia de dados para indicadores de empregabilidade da PNAD Contínua Trimestral do IBGE e indicadores educacionais do IDEB (INEP/MEC), com orquestração via Prefect, armazenamento no MongoDB Atlas, interface Streamlit analítica e servidor MCP para consultas em linguagem natural.

---

## Arquitetura

```
┌──────────────────────────────────────────────────────────────────────┐
│                      ARQUITETURA MEDALHÃO                            │
│                                                                      │
│  API IBGE  →  [BRONZE]  →  [SILVER]  →  [GOLD]                      │
│              Raw JSON     Docs curados  Star schema (SQLite)         │
│              MongoDB       MongoDB                                   │
│                                                                      │
│  INEP Excel ──────────────────────────→  [GOLD]                     │
│              (download direto)           Mart analítico (SQLite)     │
└──────────────────────────────────────────────────────────────────────┘
```

### Camadas
| Camada | Descrição | Destino |
|--------|-----------|---------|
| **Bronze** | JSON bruto da API IBGE, sem modificações | MongoDB Atlas |
| **Silver** | Documentos normalizados, tipados, sem nulos | MongoDB Atlas |
| **Gold PNAD** | Star schema relacional pronto para SQL analytics | SQLite (`pnad_gold.db`) |
| **Gold Educação** | Mart educação × empregabilidade por município | SQLite (`pnad_gold.db`) |

---

## Estrutura do Projeto

```
pnad_etl/
├── pipeline.py                    # Flow Prefect — ETL PNAD Contínua (IBGE)
├── pipeline_educacao.py           # Flow Prefect — ETL IDEB (INEP/MEC)
├── app.py                         # Interface Streamlit (3 abas)
├── pnad_gold.db                   # SQLite — camada Gold unificada
├── .env.example
├── requirements.txt
└── src/
    ├── extract/
    │   ├── base_extractor.py      # ABC: interface para extractors
    │   ├── ibge_extractor.py      # Cliente IBGE API v3 com retry/backoff
    │   └── inep_extractor.py      # Download IDEB + Censo Escolar (INEP)
    ├── transform/
    │   ├── pnad_transformer.py    # Normalização PNAD + geração de chave única
    │   └── educacao_transformer.py # Consolida IDEB EF1 + EF2 + EM em documentos Gold
    ├── load/
    │   ├── base_loader.py         # ABC: interface para loaders
    │   ├── mongo_loader.py        # Upsert bulk no MongoDB (Bronze + Silver)
    │   ├── sqlite_loader.py       # INSERT OR REPLACE — Gold PNAD
    │   └── educacao_loader.py     # INSERT OR REPLACE — Gold Educação + mart
    └── mcp/
        └── mcp_server.py          # FastMCP: ferramentas PNAD + Educação para IA
```

---

## Configuração Rápida

### 1. Instalar dependências
```bash
pip install -r requirements.txt
```

### 2. Configurar variáveis de ambiente
```bash
cp .env.example .env
# Edite o .env com suas credenciais MongoDB Atlas
```

### 3. Executar o pipeline PNAD
```bash
python pipeline.py
```

### 4. Executar o pipeline de Educação (IDEB)
```bash
python pipeline_educacao.py
```

### 5. Iniciar a interface Streamlit
```bash
streamlit run app.py
```

### 6. Iniciar o servidor MCP
```bash
python src/mcp/mcp_server.py
```

---

## Pipelines

### Pipeline PNAD (`pipeline.py`)
Extrai trimestralmente indicadores de mercado de trabalho da API IBGE Agregados v3 (tabela 4093):
- **Variáveis**: desocupação (4099), informalidade (12466), participação (4096)
- **Granularidade**: estadual (todas as UFs + Brasil)
- **Fluxo**: `extract → transform → load Bronze → load Silver → load Gold`

### Pipeline Educação (`pipeline_educacao.py`)
Baixa e processa os dados do IDEB do portal do INEP para municípios de Pernambuco:
- **Fontes**: planilhas Excel públicas do INEP (Anos Iniciais, Anos Finais, Ensino Médio)
- **Série histórica**: 2005 – 2023 (bienal)
- **Fluxo**: `extract IDEB → extract Censo Escolar → transform → load Gold + mart`
- **Nota**: o INEP utiliza certificado ICP-Brasil; o extrator desabilita verificação SSL apenas para `download.inep.gov.br`

---

## Schema Gold (SQLite — `pnad_gold.db`)

### Tabelas PNAD
```sql
dim_variavel (variavel_codigo PK, variavel, unidade)
dim_uf       (uf_codigo PK, uf, nivel_territorial)
fato_pnad    (chave_unica PK,
              variavel_codigo FK → dim_variavel,
              uf_codigo FK → dim_uf,
              periodo, sexo_codigo, sexo, valor REAL, unidade, data_carga)
```

### Tabelas Educação
```sql
dim_municipio  (municipio_codigo PK, municipio, uf)
fato_educacao  (chave_unica PK, municipio_codigo FK,
                rede, segmento, ano, ideb, meta_ideb,
                taxa_aprovacao, taxa_reprovacao, taxa_abandono, ...)

mart_educacao_empregabilidade  (municipio_codigo, ano PK,
                                ideb_anos_iniciais, ideb_anos_finais, ideb_ensino_medio,
                                desocupacao_uf, informalidade_uf, participacao_uf,
                                nota_metodologica)
```

> **Transparência metodológica:** os campos `desocupacao_uf`, `informalidade_uf` e `participacao_uf` do mart representam **Pernambuco como estado** (PNAD Contínua não é representativa ao nível municipal). Essa limitação está registrada no campo `nota_metodologica` de cada linha.

---

## Interface Streamlit (`app.py`)

Três abas:

| Aba | Conteúdo |
|-----|----------|
| **Pipeline ETL** | Trigger manual do pipeline PNAD com status em tempo real |
| **AI Analyst** | Chat com GPT-4o-mini + ferramentas MCP para consultas em linguagem natural |
| **Educação × Empregabilidade** | Análise visual completa: jornada de PE (2005–2023), correlação IDEB × desemprego, distribuição municipal, ranking Top 5 / Bottom 5 |

---

## Servidor MCP — Ferramentas Disponíveis

### PNAD (mercado de trabalho)
- `consultar_pnad(variavel, uf, sexo, periodo)` — query parametrizada
- `listar_periodos()` — trimestres disponíveis
- `listar_ufs()` — estados com dados
- `top_desocupacao(periodo, n)` — ranking de estados por desemprego
- `comparar_sexo(variavel, uf, periodo)` — gap de gênero

### Educação (IDEB)
- `top_municipios_ideb(segmento, ano, top_n, ordenacao)` — ranking municipal
- `resumo_educacao_pernambuco(ano)` — estatísticas descritivas + contexto PNAD
- `evolucao_municipio_educacao(municipio, segmento)` — série temporal por município
- `correlacao_educacao(ano)` — correlações de Pearson entre IDEB e empregabilidade
- `melhor_relacao_educacao_empregabilidade(ano, top_n)` — municípios com melhor combinação

O servidor aceita os formatos `"2023T1"`, `"2023T01"`, `"202301"` e `"2023"` para o campo período.

---

## Estratégia de Idempotência

| Pipeline | Chave única | Mecanismo |
|----------|-------------|-----------|
| PNAD | MD5(`periodo_raw_uf_variavel_sexo`) | `update_one(upsert=True)` no MongoDB; `INSERT OR REPLACE` no SQLite |
| Educação | MD5(`municipio_codigo_rede_segmento_ano`) | `INSERT OR REPLACE` no SQLite |

---

## Diferenciais Implementados

- ✅ **Arquitetura Medalhão** — Bronze → Silver → Gold com contratos claros
- ✅ **Dois domínios integrados** — PNAD (emprego estadual) + IDEB (educação municipal) no mesmo banco Gold
- ✅ **Múltiplos bancos** — MongoDB Atlas (NoSQL) + SQLite (relacional Gold)
- ✅ **POO com abstração** — Classes base abstratas para extractors e loaders
- ✅ **Upsert idempotente** — Reexecução segura sem duplicação
- ✅ **Retries configuráveis** — No extrator HTTP e nas tasks Prefect
- ✅ **Transparência metodológica** — Limitações de granularidade documentadas nos dados e na UI
- ✅ **MCP Server** — 10 ferramentas analíticas para agentes de IA
