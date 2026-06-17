"""
mcp_server.py
-------------
Servidor MCP (Model Context Protocol) que expõe os indicadores curados
da PNAD Contínua como tools consultáveis por um cliente de IA (ex: Claude).

Tools disponíveis:
PNAD Contínua (MongoDB Silver):
1. consultar_pnad         — Consulta parametrizada (variável, UF, sexo, período)
2. listar_periodos        — Lista todos os períodos disponíveis
3. listar_ufs             — Lista todos os estados com dados
4. top_desocupacao        — Ranking de estados por taxa de desocupação
5. comparar_sexo          — Compara indicador entre Homens/Mulheres por período

Educação × Empregabilidade (SQLite Gold — INEP / Pernambuco):
6. top_municipios_ideb                    — Ranking de municípios por IDEB
7. resumo_educacao_pernambuco             — Estatísticas descritivas + contexto PNAD estadual
8. evolucao_municipio_educacao            — Série temporal IDEB para um município
9. correlacao_educacao                    — Correlações entre indicadores educacionais
10. melhor_relacao_educacao_empregabilidade — Municípios com maior IDEB + nota metodológica

Uso:
    python src/mcp/mcp_server.py

    Ou configure no Claude Desktop em claude_desktop_config.json:
    {
      "mcpServers": {
        "pnad-indicadores": {
          "command": "python",
          "args": ["caminho/para/src/mcp/mcp_server.py"]
        }
      }
    }
"""

import logging
import os
import re
import sqlite3

from dotenv import load_dotenv
from fastmcp import FastMCP
from pymongo import MongoClient
from pymongo.server_api import ServerApi

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
# Inicialização do servidor MCP e conexão com MongoDB
# ------------------------------------------------------------------

mcp = FastMCP("pnad-indicadores")

_uri = os.getenv("MONGO_URI") or (
    f"mongodb+srv://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}"
    "@cluster0.wmnutcj.mongodb.net/?appName=Cluster0"
)

_client = MongoClient(_uri, server_api=ServerApi("1"), serverSelectionTimeoutMS=10_000)
_db = _client[os.getenv("MONGO_DB_NAME", "ibge_pnad")]
_col = _db[os.getenv("MONGO_SILVER_COLLECTION", "silver_pnad_docs")]

_MAX_RESULTS = 50  # Limite de segurança para não estourar o contexto da IA

# ------------------------------------------------------------------
# Conexão SQLite — Gold layer (educação)
# ------------------------------------------------------------------

_SQLITE_PATH = os.getenv("SQLITE_DB_PATH", "pnad_gold.db")


def _sqlite_query(sql: str, params: tuple = ()) -> list[dict]:
    """Executa uma query no SQLite Gold e retorna lista de dicts."""
    try:
        with sqlite3.connect(_SQLITE_PATH) as con:
            con.row_factory = sqlite3.Row
            cur = con.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    except sqlite3.OperationalError as exc:
        return [{"erro": str(exc), "dica": "Execute pipeline_educacao.py para carregar os dados educacionais."}]

# ------------------------------------------------------------------
# Tool 1 — Consulta parametrizada principal
# ------------------------------------------------------------------

@mcp.tool()
def consultar_pnad(
    variavel: str = None,
    uf: str = None,
    sexo: str = None,
    periodo: str = None,
) -> list:
    """
    Consulta indicadores da PNAD Contínua no banco de dados consolidado.

    Args:
        variavel: Nome ou fragmento do nome da variável (ex: 'Taxa de desocupação')
        uf:       Nome do estado (ex: 'Pernambuco', 'São Paulo') ou 'Brasil'
        sexo:     'Homens', 'Mulheres' ou 'Total'
        periodo:  Trimestre no formato ANOTtrimestre (ex: '2023T1' para 1º tri de 2023)
                  Também aceita o formato bruto IBGE '202301'

    Returns:
        Lista de indicadores correspondentes aos filtros (máx. 50 resultados).

    Exemplos de uso pelo Claude:
        - "Qual a taxa de desocupação das mulheres em Pernambuco no 1T2023?"
          → consultar_pnad(variavel="desocupação", uf="Pernambuco", sexo="Mulheres", periodo="2023T1")
        - "Mostre a desocupação total no Brasil em todos os períodos disponíveis"
          → consultar_pnad(variavel="desocupação", uf="Brasil", sexo="Total")
    """
    query: dict = {}

    if variavel:
        query["variavel"] = {"$regex": variavel, "$options": "i"}
    if uf:
        query["uf"] = {"$regex": f"^{uf}$", "$options": "i"}
    if sexo:
        query["sexo"] = {"$regex": f"^{sexo}$", "$options": "i"}
    if periodo:
        if re.match(r'^\d{4}$', periodo):
            # Apenas o ano: "2023" → todos os trimestres
            query["periodo"] = {"$regex": f"^{periodo}T", "$options": "i"}
        else:
            # Normaliza "2023T1" → regex que aceita "2023T1" e "2023T01"
            m = re.match(r'^(\d{4})T0?(\d+)$', periodo)
            if m:
                ano, tri = m.group(1), int(m.group(2))
                query["$or"] = [
                    {"periodo": {"$regex": f"^{ano}T0?{tri}$", "$options": "i"}},
                    {"periodo_raw": f"{ano}{tri:02d}"},
                ]
            else:
                # Formato raw "202301"
                query["$or"] = [
                    {"periodo_raw": periodo},
                    {"periodo": {"$regex": periodo, "$options": "i"}},
                ]

    projection = {"_id": 0, "chave_unica": 0, "data_carga": 0, "camada": 0, "fonte": 0}
    resultados = list(_col.find(query, projection).limit(_MAX_RESULTS))

    if not resultados:
        return [{"mensagem": "Nenhum dado encontrado para os filtros informados."}]

    return resultados


# ------------------------------------------------------------------
# Tool 2 — Listar períodos disponíveis
# ------------------------------------------------------------------

@mcp.tool()
def listar_periodos() -> list:
    """
    Retorna todos os períodos (trimestres) disponíveis no banco de dados.

    Útil para descobrir qual é o período mais recente disponível.
    """
    periodos_raw = sorted(_col.distinct("periodo"))
    # Normaliza formato armazenado "2023T01" → "2023T1" para o modelo
    periodos = [re.sub(r'T0+(\d+)$', r'T\1', p) for p in periodos_raw]
    return [
        {"chave": "periodos_disponiveis", "valor": periodos},
        {"chave": "mais_recente",         "valor": periodos[-1] if periodos else None},
        {"chave": "mais_antigo",          "valor": periodos[0]  if periodos else None},
        {"chave": "total_periodos",       "valor": len(periodos)},
    ]


# ------------------------------------------------------------------
# Tool 3 — Listar UFs com dados
# ------------------------------------------------------------------

@mcp.tool()
def listar_ufs() -> list:
    """
    Retorna todos os estados (UFs) com dados disponíveis no banco.
    """
    pipeline = [
        {"$group": {"_id": "$uf", "codigo": {"$first": "$uf_codigo"}}},
        {"$sort": {"_id": 1}},
    ]
    return [{"uf": r["_id"], "codigo": r["codigo"]} for r in _col.aggregate(pipeline)]


# ------------------------------------------------------------------
# Tool 4 — Ranking de desocupação
# ------------------------------------------------------------------

@mcp.tool()
def top_desocupacao(periodo: str, sexo: str = "Total", top_n: int = 5) -> list:
    """
    Retorna o ranking dos estados com maior taxa de desocupação em um período.

    Args:
        periodo: Trimestre no formato '2023T1'
        sexo:    'Total', 'Homens' ou 'Mulheres' (padrão: Total)
        top_n:   Quantos estados retornar (padrão: 5, máx: 27)

    Returns:
        Lista ordenada do maior para o menor, com posição no ranking.

    Exemplo: "Quais os 5 estados com maior desocupação feminina em 2023T4?"
        → top_desocupacao(periodo="2023T4", sexo="Mulheres", top_n=5)
    """
    top_n = min(max(top_n, 1), 27)

    match_stage = {
        "variavel": {"$regex": "desocupa", "$options": "i"},
        "sexo": {"$regex": f"^{sexo}$", "$options": "i"},
        "valor_disponivel": True,
        "nivel_territorial": {"$regex": "Unidade|Estado|UF", "$options": "i"},
    }
    # Aplica filtro de período normalizado (aceita "2023T1", "2023T01", "202301")
    m = re.match(r'^(\d{4})T0?(\d+)$', periodo)
    if m:
        ano, tri = m.group(1), int(m.group(2))
        match_stage["$or"] = [
            {"periodo": {"$regex": f"^{ano}T0?{tri}$", "$options": "i"}},
            {"periodo_raw": f"{ano}{tri:02d}"},
        ]
    else:
        match_stage["periodo"] = {"$regex": periodo, "$options": "i"}

    pipeline = [
        {"$match": match_stage},
        {"$sort": {"valor": -1}},
        {"$limit": top_n},
        {
            "$project": {
                "_id": 0,
                "posicao": {"$literal": None},
                "uf": 1,
                "periodo": 1,
                "sexo": 1,
                "valor": 1,
                "unidade": 1,
            }
        },
    ]

    resultados = list(_col.aggregate(pipeline))
    for i, r in enumerate(resultados, start=1):
        r["posicao"] = i

    if not resultados:
        return [{"mensagem": f"Sem dados de desocupação para {periodo} / {sexo}."}]

    return resultados


# ------------------------------------------------------------------
# Tool 5 — Comparação por sexo
# ------------------------------------------------------------------

@mcp.tool()
def comparar_sexo(variavel: str, uf: str, periodo: str) -> list:
    """
    Compara um indicador entre Homens, Mulheres e Total para uma UF e período.

    Args:
        variavel: Fragmento do nome da variável (ex: 'desocupação')
        uf:       Nome do estado (ex: 'Pernambuco') ou 'Brasil'
        periodo:  Trimestre no formato '2023T1'

    Returns:
        Lista com os valores por sexo e a diferença (brecha de gênero).

    Exemplo: "Compare a desocupação por sexo em Pernambuco no 2T2024"
        → comparar_sexo(variavel="desocupação", uf="Pernambuco", periodo="2024T2")
    """
    filtro_periodo: dict = {}
    mp = re.match(r'^(\d{4})T0?(\d+)$', periodo)
    if mp:
        ano, tri = mp.group(1), int(mp.group(2))
        filtro_periodo["$or"] = [
            {"periodo": {"$regex": f"^{ano}T0?{tri}$", "$options": "i"}},
            {"periodo_raw": f"{ano}{tri:02d}"},
        ]
    else:
        filtro_periodo["periodo"] = {"$regex": periodo, "$options": "i"}

    resultados = list(
        _col.find(
            {
                "variavel": {"$regex": variavel, "$options": "i"},
                "uf":       {"$regex": f"^{uf}$", "$options": "i"},
                "valor_disponivel": True,
                **filtro_periodo,
            },
            {"_id": 0, "sexo": 1, "valor": 1, "unidade": 1, "variavel": 1, "periodo": 1},
        )
    )

    if not resultados:
        return [{"mensagem": f"Sem dados para {variavel} em {uf} no período {periodo}."}]

    por_sexo = {r["sexo"]: r["valor"] for r in resultados}
    unidade = resultados[0].get("unidade", "%")
    variavel_nome = resultados[0].get("variavel", variavel)

    brecha = None
    if "Mulheres" in por_sexo and "Homens" in por_sexo:
        brecha = round(por_sexo["Mulheres"] - por_sexo["Homens"], 2)

    interpretacao = (
        f"{'Mulheres' if brecha and brecha > 0 else 'Homens'} têm taxa "
        f"{abs(brecha) if brecha else 0}{unidade} "
        f"{'maior' if brecha and brecha > 0 else 'menor'} que o sexo oposto."
        if brecha is not None
        else "Comparação por sexo indisponível para este filtro."
    )

    return [
        {"chave": "variavel",         "valor": variavel_nome},
        {"chave": "uf",               "valor": uf},
        {"chave": "periodo",          "valor": periodo},
        {"chave": "unidade",          "valor": unidade},
        {"chave": "valores_por_sexo", "valor": por_sexo},
        {"chave": "brecha_genero_pp", "valor": brecha},
        {"chave": "interpretacao",    "valor": interpretacao},
    ]


# ------------------------------------------------------------------
# Tools de Educação — dados INEP (SQLite Gold)
# ------------------------------------------------------------------

@mcp.tool()
def top_municipios_ideb(
    segmento: str = "anos_iniciais",
    ano: int = 2021,
    top_n: int = 10,
    ordenacao: str = "maior",
) -> list:
    """
    Ranking dos municípios de Pernambuco por IDEB.

    Args:
        segmento:   'anos_iniciais' ou 'anos_finais' (padrão: anos_iniciais)
        ano:        Ano do IDEB — disponíveis: 2005, 2007, 2009, 2011, 2013, 2015, 2017, 2019, 2021
        top_n:      Quantidade de municípios a retornar (padrão: 10)
        ordenacao:  'maior' (melhor IDEB) ou 'menor' (pior IDEB)

    Returns:
        Lista ordenada com município, IDEB observado, meta, e diferença meta vs realizado.

    Exemplos:
        - "Quais os 10 municípios de PE com maior IDEB nos anos iniciais em 2021?"
          → top_municipios_ideb(segmento="anos_iniciais", ano=2021, top_n=10)
        - "Quais os municípios com menor IDEB nos anos finais em 2019?"
          → top_municipios_ideb(segmento="anos_finais", ano=2019, top_n=10, ordenacao="menor")
    """
    top_n = min(max(top_n, 1), 184)  # 184 = total de municípios em PE
    order = "ASC" if ordenacao == "menor" else "DESC"

    rows = _sqlite_query(
        f"""
        SELECT
            municipio,
            municipio_codigo,
            rede,
            ano,
            ideb,
            meta_ideb,
            ROUND(ideb - meta_ideb, 2) AS diferenca_meta
        FROM fato_educacao
        WHERE segmento = ? AND ano = ? AND ideb IS NOT NULL
        ORDER BY ideb {order}
        LIMIT ?
        """,
        (segmento, ano, top_n),
    )
    if not rows or "erro" in (rows[0] if rows else {}):
        return rows or [{"mensagem": f"Sem dados IDEB para {segmento}/{ano}."}]

    for i, r in enumerate(rows, 1):
        r["posicao"] = i
    return rows


@mcp.tool()
def resumo_educacao_pernambuco(ano: int = 2021) -> dict:
    """
    Resumo estatístico da educação em Pernambuco: médias, extremos, dispersão.

    Inclui nota metodológica sobre a granularidade dos dados de empregabilidade
    (PNAD Contínua — nível estadual, não municipal).

    Args:
        ano: Ano de referência (padrão: 2021)

    Returns:
        Dict com estatísticas descritivas, contexto PNAD estadual e nota metodológica.
    """
    edu = _sqlite_query(
        """
        SELECT
            segmento,
            COUNT(*)            AS n_municipios,
            ROUND(AVG(ideb), 2) AS ideb_medio,
            ROUND(MIN(ideb), 2) AS ideb_minimo,
            ROUND(MAX(ideb), 2) AS ideb_maximo,
            ROUND(AVG(CASE WHEN ideb >= meta_ideb THEN 1.0 ELSE 0.0 END)*100, 1) AS pct_atingiu_meta
        FROM fato_educacao
        WHERE ano = ? AND ideb IS NOT NULL AND rede = 'Pública'
        GROUP BY segmento
        """,
        (ano,),
    )
    pnad = _sqlite_query(
        """
        SELECT
            ROUND(AVG(CASE WHEN variavel_codigo='4099'  THEN valor END), 2) AS desocupacao_pe,
            ROUND(AVG(CASE WHEN variavel_codigo='12466' THEN valor END), 2) AS informalidade_pe,
            ROUND(AVG(CASE WHEN variavel_codigo='4096'  THEN valor END), 2) AS participacao_pe,
            GROUP_CONCAT(DISTINCT periodo) AS periodos_pnad
        FROM fato_pnad
        WHERE uf='Pernambuco' AND sexo='Total'
          AND (periodo LIKE ? OR periodo LIKE ?)
        """,
        (f"{ano}T%", f"{ano}T0%"),
    )

    return {
        "ano": ano,
        "educacao_municipal_inep": edu if edu else [{"mensagem": "Sem dados educacionais para este ano."}],
        "empregabilidade_estadual_pnad": pnad[0] if pnad else {},
        "nota_metodologica": (
            "Indicadores de empregabilidade (desocupação, informalidade, participação) "
            "referem-se ao estado de Pernambuco como um todo — PNAD Contínua não é "
            "representativa ao nível municipal. IDEB é municipal (INEP)."
        ),
    }


@mcp.tool()
def evolucao_municipio_educacao(
    municipio: str,
    segmento: str = "anos_iniciais",
) -> list:
    """
    Série temporal do IDEB para um município de Pernambuco.

    Args:
        municipio: Nome parcial ou completo do município (ex: 'Recife', 'Caruaru')
        segmento:  'anos_iniciais' ou 'anos_finais' (padrão: anos_iniciais)

    Returns:
        Lista ordenada por ano com IDEB observado, meta e diferença meta vs realizado.

    Exemplo: "Como evoluiu o IDEB de Recife nos anos iniciais?"
        → evolucao_municipio_educacao(municipio="Recife", segmento="anos_iniciais")
    """
    rows = _sqlite_query(
        """
        SELECT
            municipio,
            ano,
            rede,
            ideb,
            meta_ideb,
            ROUND(ideb - meta_ideb, 2) AS diferenca_meta
        FROM fato_educacao
        WHERE municipio LIKE ? AND segmento = ? AND ideb IS NOT NULL
        ORDER BY municipio, ano
        """,
        (f"%{municipio}%", segmento),
    )
    if not rows:
        return [{"mensagem": f"Município '{municipio}' não encontrado nos dados educacionais."}]
    return rows


@mcp.tool()
def correlacao_educacao(ano: int = 2021) -> dict:
    """
    Análise de correlação entre indicadores educacionais de PE.

    Calcula correlações de Pearson entre IDEB, taxas de aprovação/abandono e
    distorção idade-série para os municípios de Pernambuco no ano informado.

    Inclui interpretação e nota metodológica sobre limitação do cruzamento com PNAD.

    Args:
        ano: Ano de referência (padrão: 2021)

    Returns:
        Dict com correlações calculadas, interpretações e alertas metodológicos.
    """
    rows = _sqlite_query(
        """
        SELECT
            ideb_anos_iniciais,
            ideb_anos_finais,
            taxa_aprovacao,
            taxa_abandono,
            taxa_reprovacao,
            distorcao_idade_serie,
            municipio
        FROM mart_educacao_empregabilidade
        WHERE ano = ?
          AND ideb_anos_iniciais IS NOT NULL
        ORDER BY municipio
        """,
        (ano,),
    )

    if not rows or "erro" in (rows[0] if rows else {}):
        return {
            "mensagem": f"Sem dados suficientes para {ano}. Execute pipeline_educacao.py.",
            "ano": ano,
        }

    # Calcula correlações manualmente (sem numpy/scipy no MCP server)
    def pearson(xs, ys):
        n = len(xs)
        if n < 5:
            return None
        xm = sum(xs) / n
        ym = sum(ys) / n
        num   = sum((x - xm) * (y - ym) for x, y in zip(xs, ys))
        den_x = sum((x - xm) ** 2 for x in xs) ** 0.5
        den_y = sum((y - ym) ** 2 for y in ys) ** 0.5
        if den_x == 0 or den_y == 0:
            return None
        return round(num / (den_x * den_y), 3)

    def col(key):
        return [r[key] for r in rows if r.get(key) is not None]

    def pair(key_x, key_y):
        pairs = [(r[key_x], r[key_y]) for r in rows
                 if r.get(key_x) is not None and r.get(key_y) is not None]
        if len(pairs) < 5:
            return None, len(pairs)
        xs, ys = zip(*pairs)
        return pearson(list(xs), list(ys)), len(pairs)

    def interpreta(r):
        if r is None:
            return "insuficiente"
        a = abs(r)
        d = "positiva" if r > 0 else "negativa"
        f = "forte" if a >= 0.7 else ("moderada" if a >= 0.4 else "fraca")
        return f"{d} {f} (r={r})"

    r_ideb_abandono, n1  = pair("ideb_anos_iniciais", "taxa_abandono")
    r_ideb_aprovacao, n2 = pair("ideb_anos_iniciais", "taxa_aprovacao")
    r_ideb_ini_fin, n3   = pair("ideb_anos_iniciais", "ideb_anos_finais")
    r_ideb_distorcao, n4 = pair("ideb_anos_iniciais", "distorcao_idade_serie")

    return {
        "ano": ano,
        "n_municipios": len(rows),
        "correlacoes": {
            "ideb_iniciais_x_abandono":   {"r": r_ideb_abandono,   "n": n1, "interpretacao": interpreta(r_ideb_abandono)},
            "ideb_iniciais_x_aprovacao":  {"r": r_ideb_aprovacao,  "n": n2, "interpretacao": interpreta(r_ideb_aprovacao)},
            "ideb_iniciais_x_finais":     {"r": r_ideb_ini_fin,    "n": n3, "interpretacao": interpreta(r_ideb_ini_fin)},
            "ideb_iniciais_x_distorcao":  {"r": r_ideb_distorcao,  "n": n4, "interpretacao": interpreta(r_ideb_distorcao)},
        },
        "nota_metodologica": (
            "Correlações calculadas entre indicadores educacionais municipais (INEP). "
            "NÃO cruzamos IDEB municipal com desocupação PNAD porque a PNAD não é "
            "representativa ao nível municipal — todos os municípios teriam o mesmo "
            "valor estadual, produzindo correlação espúria."
        ),
    }


@mcp.tool()
def melhor_relacao_educacao_empregabilidade(ano: int = 2021, top_n: int = 10) -> dict:
    """
    Identifica municípios de PE com melhor desempenho educacional relativo.

    Como a PNAD Contínua não é representativa ao nível municipal, não é possível
    calcular uma relação direta educação↔emprego por município. Esta ferramenta
    rankeia municípios por IDEB e exibe o contexto estadual de empregabilidade
    de PE, com nota metodológica clara.

    Args:
        ano:   Ano de referência (padrão: 2021)
        top_n: Municípios a exibir (padrão: 10)

    Returns:
        Dict com top municípios por IDEB + contexto estadual PNAD + explicação metodológica.
    """
    top_municipios = _sqlite_query(
        f"""
        SELECT
            m.municipio,
            m.ideb_anos_iniciais,
            m.ideb_anos_finais,
            m.taxa_aprovacao,
            m.taxa_abandono,
            m.desocupacao_uf,
            m.informalidade_uf,
            m.periodo_pnad
        FROM mart_educacao_empregabilidade m
        WHERE m.ano = ? AND m.ideb_anos_iniciais IS NOT NULL
        ORDER BY m.ideb_anos_iniciais DESC
        LIMIT ?
        """,
        (ano, top_n),
    )

    return {
        "pergunta_respondida": (
            "Municípios com maior IDEB em Pernambuco — a relação direta com "
            "empregabilidade municipal não é calculável porque a PNAD Contínua "
            "não produz estimativas municipais."
        ),
        "top_municipios_por_ideb": top_municipios if top_municipios else [],
        "contexto_estadual_pe": {
            "desocupacao":   top_municipios[0].get("desocupacao_uf")   if top_municipios else None,
            "informalidade": top_municipios[0].get("informalidade_uf") if top_municipios else None,
            "periodo_pnad":  top_municipios[0].get("periodo_pnad")     if top_municipios else None,
        },
        "nota_metodologica": (
            "Os campos desocupacao_uf e informalidade_uf são iguais para todos os "
            "municípios — representam Pernambuco como estado (PNAD Contínua). "
            "Para análise da relação educação × empregabilidade ao nível municipal, "
            "seria necessário usar o Censo Demográfico (disponível apenas a cada 10 anos) "
            "ou Rais/Caged por município."
        ),
    }


# ------------------------------------------------------------------
# Ponto de entrada
# ------------------------------------------------------------------

if __name__ == "__main__":
    logger.info("Iniciando servidor MCP 'pnad-indicadores'...")
    mcp.run()