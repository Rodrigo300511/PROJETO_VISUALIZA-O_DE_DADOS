"""
app.py
------
Interface Streamlit para o Pipeline ETL PNAD Contínua + Chat Analítico com IA.

Abas:
  📊 Pipeline ETL  — Extração, transformação e carga Bronze→Silver→Gold
  🤖 Analista IA   — Consulta analítica em linguagem natural via OpenAI + FastMCP
"""

import asyncio
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from fastmcp import Client
from openai import OpenAI

from src.extract.ibge_extractor import IBGEExtractor
from src.extract.inep_extractor import INEPExtractor
from src.load.educacao_loader import EducacaoLoader
from src.load.mongo_loader import MongoLoader
from src.load.sqlite_loader import SQLiteLoader
from src.mcp.mcp_server import mcp
from src.transform.educacao_transformer import EducacaoTransformer
from src.transform.pnad_transformer import PNADTransformer

load_dotenv()

# ------------------------------------------------------------------
# Configuração da página
# ------------------------------------------------------------------

st.set_page_config(
    page_title="PNAD Contínua — IBGE",
    page_icon="📊",
    layout="centered",
)

# ------------------------------------------------------------------
# Parâmetros fixos do ETL
# ------------------------------------------------------------------

AGREGADO  = "4093"
VARIAVEIS = "4096|4099|12466"
PERIODOS  = "all"

COMBINACOES = [
    {"localidades": "N1[all]", "classificacao": "2[6794]", "label": "Brasil — Total"},
    {"localidades": "N1[all]", "classificacao": "2[4]",    "label": "Brasil — Homens"},
    {"localidades": "N1[all]", "classificacao": "2[5]",    "label": "Brasil — Mulheres"},
    {"localidades": "N3[all]", "classificacao": "2[6794]", "label": "UFs — Total"},
    {"localidades": "N3[all]", "classificacao": "2[4]",    "label": "UFs — Homens"},
    {"localidades": "N3[all]", "classificacao": "2[5]",    "label": "UFs — Mulheres"},
]

# ------------------------------------------------------------------
# Helpers async → sync para o Chat
# ------------------------------------------------------------------

def run_async(coro):
    with ThreadPoolExecutor() as pool:
        return pool.submit(asyncio.run, coro).result()

async def _list_tools():
    async with Client(mcp) as client:
        return await client.list_tools()

async def _call_tool(name: str, args: dict):
    async with Client(mcp) as client:
        return await client.call_tool(name, args)

def to_openai_tool(t) -> dict:
    return {
        "type": "function",
        "function": {
            "name": t.name,
            "description": t.description or "",
            "parameters": t.inputSchema,
        },
    }

# ------------------------------------------------------------------
# System prompt analítico
# ------------------------------------------------------------------

SYSTEM_PROMPT = """Você é um analista sênior de mercado de trabalho brasileiro, especializado
na PNAD Contínua do IBGE. Seu perfil é acadêmico e técnico: você interpreta dados com rigor,
contextualiza resultados e aponta implicações relevantes para pesquisa e política pública.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SOBRE OS DADOS DISPONÍVEIS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Fonte: PNAD Contínua — Tabela 4093 (IBGE)
Cobertura temporal: 2012T1 até o trimestre mais recente
Cobertura geográfica: Brasil + 27 Unidades Federativas
Desagregação por sexo: Total, Homens, Mulheres

Variáveis disponíveis:
- Taxa de desocupação (%): proporção de desocupados na força de trabalho
- Taxa de subutilização (%): desocupados + subocupados + força de trabalho potencial
- Pessoas na força de trabalho (mil pessoas)

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
REGRAS PARA USAR AS TOOLS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

FORMATO DE PERÍODO — CRÍTICO:
- Use SEMPRE o formato ANOTtrimestre: '2018T1', '2018T2', '2018T3', '2018T4'
- NUNCA passe apenas o ano ('2018') como período — a tool não reconhece
- Quando o usuário mencionar apenas o ano (ex: "em 2018"):
    → Chame a tool para CADA trimestre: T1, T2, T3 e T4 separadamente
    → Depois consolide e compare os resultados na resposta
- Quando pedir "pior trimestre" ou "melhor trimestre" de um ano:
    → Busque os 4 trimestres e identifique o maior/menor valor

NOMES DE ESTADOS:
- Use SEMPRE o nome completo: 'Pernambuco', não 'PE'; 'São Paulo', não 'SP'
- Para o agregado nacional use: 'Brasil'

SEXO — valores aceitos exatamente:
- 'Total' (homens + mulheres)
- 'Homens'
- 'Mulheres'

QUANDO NÃO ENCONTRAR DADOS:
- NUNCA declare ausência de dados sem antes fazer ao menos uma chamada real à tool
- Se retornar vazio, tente variações: ajuste o formato do período, verifique o nome do estado
- Só informe ausência após tentativas reais

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
COMO RESPONDER — PADRÃO ANALÍTICO
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Para perguntas simples (um indicador, um período):
- Apresente o valor com unidade e período
- Adicione uma frase de contexto (ex: acima/abaixo da média nacional)

Para perguntas comparativas (entre estados, sexos, períodos):
- Use tabela ou lista numerada com os valores lado a lado
- Calcule e destaque a diferença absoluta e relativa quando relevante
- Aponte qual grupo está em situação mais vulnerável e por quê isso importa

Para perguntas de tendência (evolução ao longo do tempo):
- Organize cronologicamente
- Identifique pontos de inflexão (ex: impacto da pandemia em 2020T2)
- Mencione fatores estruturais conhecidos quando pertinente (reformas, crises, sazonalidade)

Para rankings:
- Apresente tabela com posição, UF e valor
- Compare com a média nacional
- Aponte padrões regionais (Norte/Nordeste vs Sul/Sudeste)

Sempre termine respostas analíticas com uma frase de síntese ou implicação relevante.
Responda sempre em português. Use linguagem técnica mas acessível.
"""

# ------------------------------------------------------------------
# Sugestões organizadas por categoria analítica
# ------------------------------------------------------------------

SUGESTOES = {
    "📍 Ponto no tempo": [
        "Qual era a taxa de desocupação no Brasil no 2T2020 (auge da pandemia)?",
        "Quais os 5 estados com maior desocupação no 4T2023?",
        "Compare desocupação entre Nordeste e Sul no 1T2019",
    ],
    "📈 Tendência temporal": [
        "Como evoluiu a desocupação no Brasil de 2019T1 a 2021T4?",
        "A desocupação em Pernambuco melhorou entre 2020 e 2023?",
        "Qual foi o pior trimestre para o mercado de trabalho brasileiro?",
    ],
    "⚧ Desigualdade de gênero": [
        "Compare a desocupação entre homens e mulheres no Brasil em 2023T4",
        "A brecha de gênero na desocupação aumentou ou diminuiu entre 2018 e 2023?",
        "Em quais estados as mulheres têm maior desvantagem no mercado de trabalho?",
    ],
    "🗺️ Disparidades regionais": [
        "Quais estados têm desocupação estruturalmente acima da média nacional?",
        "Compare a taxa de subutilização entre Maranhão e Santa Catarina",
        "Qual a diferença de desocupação entre o estado mais alto e mais baixo do ranking?",
    ],
}

# ------------------------------------------------------------------
# Função de chat com loop de tool calls
# ------------------------------------------------------------------

def chat(historico: list, pergunta: str) -> str:
    mcp_tools    = run_async(_list_tools())
    openai_tools = [to_openai_tool(t) for t in mcp_tools]

    messages = (
        [{"role": "system", "content": SYSTEM_PROMPT}]
        + historico
        + [{"role": "user", "content": pergunta}]
    )

    while True:
        response = OpenAI(api_key=os.getenv("OPENAI_API_KEY")).chat.completions.create(
            model="gpt-4o-mini",
            messages=messages,
            tools=openai_tools,
            tool_choice="auto",
        )
        msg = response.choices[0].message
        messages.append(msg)

        if not msg.tool_calls:
            return msg.content

        for tc in msg.tool_calls:
            resultado = run_async(
                _call_tool(tc.function.name, json.loads(tc.function.arguments))
            )
            if hasattr(resultado, "content") and resultado.content:
                content = resultado.content[0].text
            elif hasattr(resultado, "__iter__"):
                items = list(resultado)
                content = items[0].text if items else "sem resultado"
            else:
                content = str(resultado)
            messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": content,
            })

# ------------------------------------------------------------------
# Abas principais
# ------------------------------------------------------------------

# ------------------------------------------------------------------
# Helpers — Educação
# ------------------------------------------------------------------

_DB_PATH = os.getenv("SQLITE_DB_PATH", "pnad_gold.db")


@st.cache_data(ttl=300)
def _load_mart() -> pd.DataFrame:
    try:
        with sqlite3.connect(_DB_PATH) as con:
            return pd.read_sql_query(
                "SELECT * FROM mart_educacao_empregabilidade ORDER BY ano, municipio",
                con,
            )
    except Exception:
        return pd.DataFrame()


def _correlacao_texto(r: float) -> str:
    if r is None:
        return "não calculada"
    a = abs(r)
    direcao = "positiva" if r > 0 else "negativa"
    if a >= 0.7:
        forca = "forte"
    elif a >= 0.4:
        forca = "moderada"
    else:
        forca = "fraca"
    return f"{direcao} {forca} (r = {r:.2f})"


# Médias nacionais IDEB — fonte: INEP/MEC (publicação oficial bienal)
# Rede pública. Última atualização referenciada: 2021.
_IDEB_NACIONAL = {
    "anos_iniciais": {2005: 3.8, 2007: 4.2, 2009: 4.6, 2011: 5.0,
                      2013: 5.2, 2015: 5.5, 2017: 5.8, 2019: 5.9, 2021: 6.0},
    "anos_finais":   {2007: 3.8, 2009: 4.0, 2011: 4.1, 2013: 4.2,
                      2015: 4.5, 2017: 4.7, 2019: 4.9, 2021: 5.0},
    "ensino_medio":  {2005: 3.4, 2007: 3.5, 2009: 3.6, 2011: 3.7,
                      2013: 3.7, 2015: 3.7, 2017: 3.8, 2019: 4.2, 2021: 4.4},
}


@st.cache_data(ttl=300)
def _load_pnad_pe_anual() -> pd.DataFrame:
    """Série anual de desocupação, informalidade e participação — PE e Brasil."""
    try:
        with sqlite3.connect(_DB_PATH) as con:
            return pd.read_sql_query(
                """
                SELECT
                    CAST(SUBSTR(periodo, 1, 4) AS INTEGER) AS ano,
                    uf,
                    AVG(CASE WHEN variavel_codigo='4099'  THEN valor END) AS desocupacao,
                    AVG(CASE WHEN variavel_codigo='12466' THEN valor END) AS informalidade,
                    AVG(CASE WHEN variavel_codigo='4096'  THEN valor END) AS participacao
                FROM fato_pnad
                WHERE uf IN ('Pernambuco', 'Brasil') AND sexo='Total'
                GROUP BY ano, uf
                ORDER BY ano, uf
                """,
                con,
            )
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=300)
def _load_ideb_historico() -> pd.DataFrame:
    """IDEB médio, mínimo e máximo por ano e segmento — municípios PE, rede pública."""
    try:
        with sqlite3.connect(_DB_PATH) as con:
            return pd.read_sql_query(
                """
                SELECT
                    ano,
                    segmento,
                    AVG(ideb)   AS ideb_medio,
                    MIN(ideb)   AS ideb_minimo,
                    MAX(ideb)   AS ideb_maximo,
                    COUNT(*)    AS n_municipios
                FROM fato_educacao
                WHERE uf='PE' AND rede='Pública' AND ideb IS NOT NULL
                GROUP BY ano, segmento
                ORDER BY ano, segmento
                """,
                con,
            )
    except Exception:
        return pd.DataFrame()


aba_etl, aba_chat, aba_edu = st.tabs(["📊 Pipeline ETL", "🤖 Analista IA", "🎓 Educação × Empregabilidade"])

# ══════════════════════════════════════════════════════════════════
# ABA 1 — Pipeline ETL
# ══════════════════════════════════════════════════════════════════

with aba_etl:
    st.title("📊 Pipeline ETL — PNAD Contínua (IBGE)")
    st.caption("Arquitetura Medalhão: Bronze → Silver (MongoDB Atlas) → Gold (SQLite)")
    st.write("---")

    st.info(
        "Clique no botão abaixo para carregar **todos os dados disponíveis** da PNAD Contínua "
        f"(tabela {AGREGADO}) nas camadas Bronze, Silver e Gold."
    )
    st.write("---")

    if st.button("🚀 Carregar Todos os Dados", type="primary", use_container_width=True):
        with st.status("Iniciando pipeline...", expanded=True) as status:
            try:
                extractor     = IBGEExtractor()
                transformer   = PNADTransformer()
                mongo_loader  = MongoLoader()
                sqlite_loader = SQLiteLoader()

                raw_data_completo = []
                for i, c in enumerate(COMBINACOES, start=1):
                    st.write(f"🌐 [{i}/{len(COMBINACOES)}] Extraindo **{c['label']}**...")
                    raw = extractor.extract_pnad(
                        agregado=AGREGADO,
                        periodos=PERIODOS,
                        variaveis=VARIAVEIS,
                        localidades=c["localidades"],
                        classificacao=c["classificacao"],
                    )
                    raw_data_completo.extend(raw)
                    st.write(f"   ✅ {len(raw)} bloco(s) retornado(s).")

                st.write(f"📦 Total extraído: **{len(raw_data_completo)}** blocos.")

                st.write("🟫 Gravando camada **Bronze**...")
                bronze_count = mongo_loader.load_bronze(raw_data_completo)
                st.write(f"✅ Bronze: **{bronze_count}** documentos inseridos.")

                st.write("⚙️ Transformando Bronze → Silver...")
                documents = transformer.transform_to_documents(raw_data_completo)
                st.write(f"✅ **{len(documents)}** documentos estruturados.")

                st.write("🥈 Gravando camada **Silver** (upsert idempotente)...")
                silver_count = mongo_loader.load_documents(documents)
                st.write(f"✅ Silver: **{silver_count}** documentos gravados/atualizados.")

                st.write("🥇 Gravando camada **Gold** (SQLite)...")
                gold_count = sqlite_loader.load_documents(documents)
                st.write(f"✅ Gold: **{gold_count}** linhas gravadas.")

                status.update(label="🚀 Pipeline concluído com sucesso!", state="complete")
                st.write("---")
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Chamadas API",     len(COMBINACOES))
                m2.metric("Blocos Extraídos", len(raw_data_completo))
                m3.metric("Docs Silver",      len(documents))
                m4.metric("Linhas Gold",      gold_count)

            except Exception as exc:
                status.update(label="❌ Falha na execução do Pipeline", state="error")
                st.error(f"Erro detectado: {exc}")
                st.exception(exc)

# ══════════════════════════════════════════════════════════════════
# ABA 2 — Analista IA
# ══════════════════════════════════════════════════════════════════

with aba_chat:
    st.title("🤖 Analista PNAD Contínua")
    st.caption(
        "Análise do mercado de trabalho brasileiro em linguagem natural · "
        "gpt-4o-mini + FastMCP · Dados: IBGE 2012–presente"
    )
    st.write("---")

    if not os.getenv("OPENAI_API_KEY"):
        st.error("⚠️ Variável **OPENAI_API_KEY** não encontrada. Adicione-a no arquivo `.env`.")
        st.stop()

    if "messages" not in st.session_state:
        st.session_state.messages = []

    # Sugestões por categoria (só aparecem sem histórico)
    if not st.session_state.messages:
        for categoria, perguntas in SUGESTOES.items():
            st.markdown(f"**{categoria}**")
            cols = st.columns(len(perguntas))
            for i, pergunta in enumerate(perguntas):
                if cols[i].button(pergunta, key=f"sug_{categoria}_{i}", use_container_width=True):
                    st.session_state["sugestao"] = pergunta
                    st.rerun()
        st.write("---")

    prompt = (
        st.chat_input("Faça sua pergunta sobre mercado de trabalho, desocupação, gênero, regiões...")
        or st.session_state.pop("sugestao", None)
    )

    for msg in st.session_state.messages:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])

    if prompt:
        with st.chat_message("user"):
            st.markdown(prompt)

        with st.chat_message("assistant"):
            with st.spinner("Consultando e analisando dados..."):
                try:
                    resposta = chat(st.session_state.messages, prompt)
                    st.markdown(resposta)
                    st.session_state.messages.append({"role": "user",      "content": prompt})
                    st.session_state.messages.append({"role": "assistant", "content": resposta})
                except Exception as e:
                    st.error(f"Erro: {e}")
                    st.exception(e)

    if st.session_state.messages:
        st.write("---")
        if st.button("🗑️ Limpar conversa", use_container_width=False):
            st.session_state.messages = []
            st.rerun()

# ══════════════════════════════════════════════════════════════════
# ABA 3 — Educação × Empregabilidade
# ══════════════════════════════════════════════════════════════════

with aba_edu:
    st.title("🎓 Educação × Empregabilidade — Pernambuco")
    st.caption(
        "Fonte educação: INEP — IDEB 2021 (municipal) · "
        "Fonte empregabilidade: PNAD Contínua — nível estadual (PE)"
    )
    st.warning(
        "⚠️ **Limitação metodológica:** a PNAD Contínua não é representativa ao "
        "nível municipal. Os indicadores de empregabilidade (desocupação, informalidade, "
        "participação) refletem o **estado de Pernambuco como um todo**, não cada município. "
        "Por isso, correlações diretas IDEB ↔ emprego devem ser interpretadas com cautela.",
        icon="📌",
    )

    # ── Pipeline de educação ──────────────────────────────────────
    with st.expander("🚀 Carregar dados educacionais (INEP)", expanded=False):
        st.info("Baixa o IDEB 2021 e indicadores do Censo Escolar do portal do INEP.")
        if st.button("Executar pipeline de educação", type="primary"):
            with st.status("Carregando dados do INEP...", expanded=True) as status_edu:
                try:
                    ext    = INEPExtractor()
                    trans  = EducacaoTransformer()
                    loader = EducacaoLoader()

                    def _ext_ideb(seg):
                        df = ext.extract_ideb(seg)
                        if df.empty:
                            st.error(f"   ❌ {seg}: 0 registros — veja log do terminal")
                            st.stop()
                        anos = sorted(df["ano"].unique().tolist())
                        st.write(f"   ✅ {len(df)} registros — anos: {anos}")
                        return df

                    st.write("📥 Baixando IDEB Anos Iniciais (EF1)...")
                    df_ini = _ext_ideb("anos_iniciais")

                    st.write("📥 Baixando IDEB Anos Finais (EF2)...")
                    df_fin = _ext_ideb("anos_finais")

                    st.write("📥 Baixando IDEB Ensino Médio...")
                    try:
                        df_em = ext.extract_ideb("ensino_medio")
                        st.write(f"   ✅ {len(df_em)} registros — anos: {sorted(df_em['ano'].unique().tolist())}")
                    except Exception as exc_em:
                        df_em = None
                        st.write(f"   ⚠️ Ensino Médio indisponível ({exc_em}) — seguindo sem EM")

                    st.write("📥 Tentando indicadores Censo Escolar...")
                    df_rend = ext.extract_rendimento()
                    df_dist = ext.extract_distorcao()
                    if df_rend is not None:
                        st.write(f"   ✅ Rendimento: {len(df_rend)} registros")
                    else:
                        st.write("   ⚠️ Rendimento indisponível — campos ficarão NULL")

                    st.write("⚙️ Transformando...")
                    docs = trans.transform(df_ini, df_fin, df_em, df_rend, df_dist)
                    st.write(f"   ✅ {len(docs)} documentos gerados")

                    st.write("💾 Gravando Gold + Mart...")
                    n = loader.load_documents(docs)
                    st.write(f"   ✅ {n} linhas em fato_educacao")

                    status_edu.update(label="✅ Pipeline concluído!", state="complete")
                    st.cache_data.clear()
                except Exception as exc:
                    status_edu.update(label="❌ Falha", state="error")
                    st.error(f"Erro: {exc}")
                    st.exception(exc)

    st.write("---")

    # ── Carrega dados ─────────────────────────────────────────────
    df_mart       = _load_mart()
    df_pnad_anual = _load_pnad_pe_anual()
    df_ideb_hist  = _load_ideb_historico()

    if df_mart.empty and df_pnad_anual.empty:
        st.info(
            "Nenhum dado encontrado. Execute o pipeline de educação acima e certifique-se "
            "de que o pipeline PNAD também foi executado."
        )
        st.stop()

    st.write("---")

    # ══ PERGUNTA CENTRAL ══════════════════════════════════════════
    st.subheader("❓ A Pergunta Central")
    st.markdown("""
    > **Municípios com melhores indicadores educacionais apresentam maior empregabilidade em Pernambuco?**

    Para responder com rigor, é preciso entender o que os dados permitem:

    | Dado | Fonte | Granularidade |
    |------|-------|---------------|
    | IDEB | INEP | **Municipal** (bienal) |
    | Taxa de desocupação | PNAD Contínua | **Estadual** (trimestral) |
    | Taxa de informalidade | PNAD Contínua | **Estadual** (trimestral) |

    A análise foi dividida em dois níveis:
    - **Macro (estadual):** Pernambuco melhorou na educação e no emprego na mesma velocidade?
    - **Micro (municipal):** como os municípios de PE se diferenciam no IDEB?
    """)

    # ══ MODELO DE ANÁLISE ════════════════════════════════════════
    st.markdown("#### 📐 Como esta análise foi construída")
    col_p1, col_ar1, col_p2, col_ar2, col_p3 = st.columns([10, 1, 10, 1, 10])

    with col_p1:
        st.info(
            "**Passo 1 — Educação em cada município**\n\n"
            "Usamos o IDEB, o índice oficial do MEC, para avaliar o ensino público nos "
            "184 municípios de Pernambuco. Ele mede ao mesmo tempo se os alunos estão "
            "aprendendo e se estão avançando sem reprovar ou abandonar a escola. "
            "A série vai de 2005 a 2023, cobrindo Anos Iniciais, Anos Finais e Ensino Médio."
        )

    with col_ar1:
        st.markdown("<p style='text-align:center; font-size:1.6rem; margin-top:28px;'>▶</p>",
                    unsafe_allow_html=True)

    with col_p2:
        st.success(
            "**Passo 2 — Mercado de trabalho em PE**\n\n"
            "As taxas de desemprego e informalidade vêm da PNAD Contínua do IBGE, "
            "a principal pesquisa de emprego do país. Esses dados são coletados "
            "trimestralmente e representam Pernambuco como estado — "
            "não cada município separadamente."
        )

    with col_ar2:
        st.markdown("<p style='text-align:center; font-size:1.6rem; margin-top:28px;'>▶</p>",
                    unsafe_allow_html=True)

    with col_p3:
        st.info(
            "**Passo 3 — Análise em dois níveis**\n\n"
            "Primeiro olhamos o estado inteiro ao longo do tempo: quando o IDEB médio de PE "
            "subiu, o desemprego caiu junto? Depois, olhamos para dentro do estado: quais "
            "municípios têm melhor e pior desempenho educacional, e o que isso revela sobre "
            "a desigualdade regional de Pernambuco."
        )

    st.warning(
        "**Transparência sobre o que os dados permitem dizer:** "
        "como a PNAD não tem informações por município, esta análise não consegue afirmar que "
        "\"o município X tem IDEB alto, portanto tem menos desemprego\". "
        "O que ela mostra é a tendência geral de Pernambuco e a distribuição interna entre os "
        "municípios — dois ângulos complementares para entender a relação entre educação e trabalho no estado."
    )

    st.write("---")

    # ══ SEÇÃO 1: A JORNADA DE PE ══════════════════════════════════
    st.subheader("📈 A Jornada de Pernambuco (2012–2024): educação avançou, emprego nem tanto")

    if not df_pnad_anual.empty:
        df_pe_pnad = df_pnad_anual[df_pnad_anual["uf"] == "Pernambuco"].dropna(subset=["desocupacao"]).copy()

        fig_jornada = go.Figure()
        fig_jornada.add_trace(go.Scatter(
            x=df_pe_pnad["ano"], y=df_pe_pnad["desocupacao"],
            name="Desocupacao PE (%)", line=dict(color="#E74C3C", width=2),
            mode="lines+markers", marker=dict(size=5),
        ))
        fig_jornada.add_trace(go.Scatter(
            x=df_pe_pnad["ano"], y=df_pe_pnad["informalidade"],
            name="Informalidade PE (%)", line=dict(color="#E67E22", width=2, dash="dash"),
            mode="lines+markers", marker=dict(size=5),
        ))

        if not df_ideb_hist.empty:
            _segs = [
                ("anos_iniciais",  "IDEB EF1 - Anos Iniciais", "#27AE60", "diamond", 9, "solid"),
                ("anos_finais",    "IDEB EF2 - Anos Finais",   "#2ECC71", "circle",  7, "dot"),
                ("ensino_medio",   "IDEB Ensino Medio",         "#1ABC9C", "square",  8, "dashdot"),
            ]
            for seg, label, cor, sym, sz, dash in _segs:
                df_s = df_ideb_hist[df_ideb_hist["segmento"] == seg].copy()
                if not df_s.empty:
                    fig_jornada.add_trace(go.Scatter(
                        x=df_s["ano"], y=df_s["ideb_medio"],
                        name=label, line=dict(color=cor, width=2 if dash != "solid" else 3, dash=dash),
                        mode="lines+markers", marker=dict(size=sz, symbol=sym),
                        yaxis="y2",
                    ))

        # Médias nacionais IDEB como referência
        for seg, label_nac, cor_nac, dash_nac in [
            ("anos_iniciais", "Media BR - EF1", "#95D5B2", "longdashdot"),
            ("anos_finais",   "Media BR - EF2", "#74C69D", "longdashdot"),
        ]:
            nac = _IDEB_NACIONAL[seg]
            fig_jornada.add_trace(go.Scatter(
                x=list(nac.keys()), y=list(nac.values()),
                name=label_nac, line=dict(color=cor_nac, width=1, dash=dash_nac),
                mode="lines", yaxis="y2", opacity=0.6,
            ))

        for x0, x1, cor, label in [
            (2015, 2017, "rgba(231,76,60,0.08)", "Crise economica"),
            (2020, 2021, "rgba(127,127,127,0.12)", "Pandemia"),
        ]:
            fig_jornada.add_vrect(x0=x0, x1=x1, fillcolor=cor, layer="below", line_width=0,
                                  annotation_text=label, annotation_position="top left",
                                  annotation_font_size=11)

        fig_jornada.update_layout(
            title="Educacao vs Empregabilidade em PE — velocidades diferentes",
            xaxis_title="Ano",
            yaxis=dict(title="Taxa (%) — PNAD Continua", rangemode="tozero"),
            yaxis2=dict(title="IDEB (escala propria)", overlaying="y", side="right",
                        showgrid=False, rangemode="tozero"),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
            hovermode="x unified",
            height=520,
        )
        st.plotly_chart(fig_jornada, use_container_width=True)
        st.caption(
            "Eixo esquerdo (vermelho/laranja): desocupacao e informalidade PE — medias anuais dos 4 trimestres (PNAD Continua). "
            "Eixo direito (verde): IDEB medio dos municipios de PE, rede publica (INEP, bienal). "
            "Faixas: periodos historicos de crise."
        )

        if len(df_pe_pnad) >= 2:
            col_m1, col_m2, col_m3 = st.columns(3)
            d_ini = df_pe_pnad["desocupacao"].iloc[0]
            d_fim = df_pe_pnad["desocupacao"].iloc[-1]
            delta_d = round(d_fim - d_ini, 1)
            col_m1.metric(
                f"Desocupacao PE ({int(df_pe_pnad['ano'].iloc[0])}-{int(df_pe_pnad['ano'].iloc[-1])})",
                f"{d_fim:.1f}%", f"{delta_d:+.1f} pp", delta_color="inverse",
            )
            if not df_ideb_hist.empty:
                df_ai = df_ideb_hist[df_ideb_hist["segmento"] == "anos_iniciais"]
                if not df_ai.empty:
                    ideb_ini_v = df_ai["ideb_medio"].iloc[0]
                    ideb_fim_v = df_ai["ideb_medio"].iloc[-1]
                    delta_i = round(ideb_fim_v - ideb_ini_v, 2)
                    col_m2.metric(
                        f"IDEB Iniciais PE ({int(df_ai['ano'].iloc[0])}-{int(df_ai['ano'].iloc[-1])})",
                        f"{ideb_fim_v:.2f}", f"{delta_i:+.2f}",
                    )
            col_m3.metric("Anos IDEB disponiveis", len(df_ideb_hist["ano"].unique()) if not df_ideb_hist.empty else 0)
    else:
        st.info("Execute o pipeline PNAD para ver a evolucao temporal de PE.")

    st.write("---")

    # ══ SEÇÃO 2: PE VS BRASIL ═════════════════════════════════════
    st.subheader("🇧🇷 Pernambuco vs Brasil: o gap persiste mesmo com melhora educacional")

    if not df_pnad_anual.empty:
        df_pe_c = df_pnad_anual[df_pnad_anual["uf"] == "Pernambuco"][["ano","desocupacao"]].dropna().rename(columns={"desocupacao":"Pernambuco"})
        df_br_c = df_pnad_anual[df_pnad_anual["uf"] == "Brasil"][["ano","desocupacao"]].dropna().rename(columns={"desocupacao":"Brasil"})
        df_comp = pd.merge(df_pe_c, df_br_c, on="ano")
        df_comp["Gap PE-BR (pp)"] = (df_comp["Pernambuco"] - df_comp["Brasil"]).round(1)

        if not df_comp.empty:
            col_c1, col_c2 = st.columns([3, 1])
            with col_c1:
                fig_comp = go.Figure()
                fig_comp.add_trace(go.Scatter(
                    x=df_comp["ano"], y=df_comp["Pernambuco"],
                    name="Pernambuco", line=dict(color="#E74C3C", width=3),
                    mode="lines+markers",
                ))
                fig_comp.add_trace(go.Scatter(
                    x=df_comp["ano"], y=df_comp["Brasil"],
                    name="Brasil", line=dict(color="#3498DB", width=2, dash="dash"),
                    mode="lines+markers",
                ))
                fig_comp.add_trace(go.Bar(
                    x=df_comp["ano"], y=df_comp["Gap PE-BR (pp)"],
                    name="Gap PE-BR (pp)", marker_color="rgba(231,76,60,0.2)",
                    yaxis="y2",
                ))
                fig_comp.update_layout(
                    title="Desocupacao: PE vs Brasil",
                    xaxis_title="Ano",
                    yaxis=dict(title="Desocupacao (%)", rangemode="tozero"),
                    yaxis2=dict(title="Gap (pp)", overlaying="y", side="right", showgrid=False),
                    hovermode="x unified",
                    legend=dict(orientation="h", yanchor="bottom", y=1.02),
                    height=380,
                )
                st.plotly_chart(fig_comp, use_container_width=True)
            with col_c2:
                gap_medio = df_comp["Gap PE-BR (pp)"].mean()
                gap_ult = df_comp["Gap PE-BR (pp)"].iloc[-1]
                tendencia = "caindo" if df_comp["Gap PE-BR (pp)"].iloc[-1] < df_comp["Gap PE-BR (pp)"].iloc[0] else "estavel ou subindo"
                st.metric("Gap medio historico", f"{gap_medio:.1f} pp")
                st.metric("Gap mais recente", f"{gap_ult:.1f} pp")
                st.caption(
                    f"O gap esta **{tendencia}**. "
                    "PE melhorou em educacao, mas o mercado de trabalho ainda reflete "
                    "desvantagens estruturais da regiao."
                )
    else:
        st.info("Execute o pipeline PNAD para ver a comparacao PE vs Brasil.")

    st.write("---")

    # ══ SEÇÃO 3: CORRELAÇÃO TEMPORAL ══════════════════════════════
    st.subheader("🔗 Correlacao temporal: IDEB vs Desocupacao PE (nivel estadual)")
    st.caption(
        "Cada ponto = um ano com IDEB bienal disponivel. "
        "Esta e a unica correlacao valida com os dados publicos disponiveis — nivel estadual."
    )

    if not df_pnad_anual.empty and not df_ideb_hist.empty:
        df_pe_d = df_pnad_anual[df_pnad_anual["uf"] == "Pernambuco"][["ano","desocupacao"]].dropna()
        df_ai2  = df_ideb_hist[df_ideb_hist["segmento"] == "anos_iniciais"][["ano","ideb_medio"]].dropna()
        df_ct   = pd.merge(df_ai2, df_pe_d, on="ano").dropna()

        if len(df_ct) >= 3:
            r_ct, p_ct, slope_ct, intercept_ct = None, None, None, None
            try:
                from scipy.stats import pearsonr, linregress
                r_ct, p_ct = pearsonr(df_ct["ideb_medio"], df_ct["desocupacao"])
                slope_ct, intercept_ct, *_ = linregress(df_ct["ideb_medio"], df_ct["desocupacao"])
            except ImportError:
                pass

            fig_ct = go.Figure()
            fig_ct.add_trace(go.Scatter(
                x=df_ct["ideb_medio"],
                y=df_ct["desocupacao"],
                mode="markers+text",
                text=df_ct["ano"].astype(str),
                textposition="top center",
                marker=dict(
                    size=14,
                    color=df_ct["ano"],
                    colorscale="RdYlGn_r",
                    showscale=True,
                    colorbar=dict(title="Ano"),
                ),
                name="Ano",
                hovertemplate="Ano: %{text}<br>IDEB: %{x:.2f}<br>Desocupacao: %{y:.1f}%<extra></extra>",
            ))
            if slope_ct is not None:
                x_rng = [df_ct["ideb_medio"].min() - 0.1, df_ct["ideb_medio"].max() + 0.1]
                y_rng = [slope_ct * x + intercept_ct for x in x_rng]
                fig_ct.add_trace(go.Scatter(
                    x=x_rng, y=y_rng,
                    mode="lines",
                    name=f"Tendencia (r={r_ct:.2f})" if r_ct is not None else "Tendencia",
                    line=dict(color="gray", dash="dot"),
                ))
            fig_ct.update_layout(
                title="IDEB medio PE x Desocupacao PE — um ponto por bienio IDEB",
                xaxis_title="IDEB medio Anos Iniciais (PE, rede publica)",
                yaxis_title="Desocupacao media anual (%)",
                height=430,
            )
            st.plotly_chart(fig_ct, use_container_width=True)

            col_ci1, col_ci2 = st.columns(2)
            if r_ct is not None:
                col_ci1.metric("Correlacao de Pearson (r)", f"{r_ct:.3f}")
                col_ci2.metric("p-valor", f"{p_ct:.3f}")
                interp_ct = _correlacao_texto(r_ct)
                if r_ct < -0.5:
                    st.success(
                        f"Correlacao **{interp_ct}** — anos com IDEB maior tendem a ter desocupacao menor em PE. "
                        f"Atencao: apenas {len(df_ct)} pontos ({', '.join(df_ct['ano'].astype(str).tolist())}). "
                        "Nao e possivel afirmar causalidade — ciclo economico tambem influencia."
                    )
                elif r_ct < 0:
                    st.info(
                        f"Tendencia negativa fraca ({interp_ct}) — IDEB sobe enquanto desocupacao tende a cair. "
                        f"Relacao estatisticamente inconclusiva com n={len(df_ct)} pontos."
                    )
                else:
                    st.warning(
                        f"Correlacao {interp_ct}. "
                        "Isso NAO significa que educacao piora o emprego — indica que outros fatores "
                        "(crise 2015-17, pandemia 2020) dominaram o sinal neste recorte temporal."
                    )
            else:
                st.caption(f"{len(df_ct)} pontos disponíveis. Instale scipy para calcular correlação.")
        else:
            st.info(
                f"Apenas {len(df_ct)} ano(s) com IDEB e PNAD simultaneos. "
                "Execute o pipeline de educacao para adicionar mais anos historicos."
            )
    else:
        st.info("Execute ambos os pipelines para ver a correlacao temporal.")

    st.write("---")

    # ══ SEÇÃO 4: DESIGUALDADE MUNICIPAL ═══════════════════════════
    st.subheader("🗺️ Distribuição do IDEB nos municípios de PE")

    if not df_mart.empty:
        anos_edu = sorted(df_mart["ano"].dropna().unique().astype(int), reverse=True)
        ano_sel_mun = st.selectbox("Ano de referência IDEB", anos_edu)
        df_mun = df_mart[df_mart["ano"] == ano_sel_mun].dropna(subset=["ideb_anos_iniciais"]).copy()

        if not df_mun.empty:
            # Dados: o que exatamente está sendo mostrado
            nac_ini = _IDEB_NACIONAL["anos_iniciais"].get(ano_sel_mun)
            nac_fin = _IDEB_NACIONAL["anos_finais"].get(ano_sel_mun)

            st.caption(
                f"**Base:** IDEB {ano_sel_mun} — INEP/MEC · "
                f"Segmento: Anos Iniciais (EF1, 1º–5º ano) e Anos Finais (EF2, 6º–9º ano) · "
                f"Rede: Pública (municipal + estadual) · "
                f"IDEB = P (aprovação) × N (nota SAEB padronizada) · "
                f"Municípios com dado: {len(df_mun)}"
            )

            col_box, col_stats = st.columns([2, 1])
            with col_box:
                df_box_parts = [
                    df_mun[["municipio","ideb_anos_iniciais"]]
                        .rename(columns={"ideb_anos_iniciais":"IDEB"})
                        .assign(Segmento="EF1 - Anos Iniciais (1º-5º ano)"),
                    df_mun[["municipio","ideb_anos_finais"]]
                        .rename(columns={"ideb_anos_finais":"IDEB"})
                        .assign(Segmento="EF2 - Anos Finais (6º-9º ano)")
                        .dropna(subset=["IDEB"]),
                ]
                if "ideb_ensino_medio" in df_mun.columns:
                    df_box_parts.append(
                        df_mun[["municipio","ideb_ensino_medio"]]
                            .rename(columns={"ideb_ensino_medio":"IDEB"})
                            .assign(Segmento="EM - Ensino Medio")
                            .dropna(subset=["IDEB"])
                    )
                df_box = pd.concat(df_box_parts)

                fig_box = px.box(
                    df_box, x="Segmento", y="IDEB",
                    color="Segmento", points="all", hover_name="municipio",
                    color_discrete_map={
                        "EF1 - Anos Iniciais (1º-5º ano)": "#27AE60",
                        "EF2 - Anos Finais (6º-9º ano)":  "#2980B9",
                        "EM - Ensino Medio":              "#8E44AD",
                    },
                    title=f"IDEB {ano_sel_mun} — Distribuicao entre municípios de PE · Rede Pública · Fonte: INEP/MEC",
                )
                # Linha de referência nacional
                if nac_ini is not None:
                    fig_box.add_hline(
                        y=nac_ini, line_dash="dash", line_color="#27AE60",
                        annotation_text=f"Media BR EF1: {nac_ini}",
                        annotation_position="top right", annotation_font_size=11,
                    )
                if nac_fin is not None:
                    fig_box.add_hline(
                        y=nac_fin, line_dash="dot", line_color="#2980B9",
                        annotation_text=f"Media BR EF2: {nac_fin}",
                        annotation_position="bottom right", annotation_font_size=11,
                    )
                fig_box.update_layout(showlegend=False, height=420)
                st.plotly_chart(fig_box, use_container_width=True)
                st.caption(
                    "Cada ponto = um município. Linhas tracejadas = média nacional (Rede Pública). "
                    "Box = mediana, Q1, Q3. Whiskers = 1,5×IQR."
                )

            with col_stats:
                media_m  = df_mun["ideb_anos_iniciais"].mean()
                desvio_m = df_mun["ideb_anos_iniciais"].std()
                gap_m    = df_mun["ideb_anos_iniciais"].max() - df_mun["ideb_anos_iniciais"].min()
                acima_nac = (
                    int((df_mun["ideb_anos_iniciais"] >= nac_ini).sum())
                    if nac_ini else None
                )
                st.metric("Média PE — EF1", f"{media_m:.2f}",
                          f"{media_m - nac_ini:+.2f} vs Brasil" if nac_ini else None)
                st.metric("Desvio padrão", f"{desvio_m:.2f}")
                st.metric("Gap (max − min)", f"{gap_m:.2f} pts")
                if acima_nac is not None:
                    st.metric(
                        "Municípios acima da média BR",
                        f"{acima_nac} / {len(df_mun)}",
                        f"{acima_nac/len(df_mun)*100:.0f}%",
                    )
                st.caption(
                    "**EF1** = Ensino Fundamental Anos Iniciais "
                    "(1º ao 5º ano). Rede Pública."
                )

            # ── Ranking com atribuição completa de fonte ──────────
            st.markdown(
                f"**Ranking por IDEB EF1 (Anos Iniciais) · {ano_sel_mun} · "
                f"Rede Pública · Fonte: INEP/MEC**"
            )
            st.caption(
                "Ordenação: IDEB Anos Iniciais decrescente. "
                "O IDEB combina fluxo escolar (taxa de aprovação) e desempenho "
                "em Língua Portuguesa e Matemática (SAEB). "
                "Municípios sem dado reportado ao INEP são excluídos."
            )

            cols_rank = ["municipio", "ideb_anos_iniciais", "ideb_anos_finais"]
            if "ideb_ensino_medio" in df_mun.columns:
                cols_rank.append("ideb_ensino_medio")

            rename_rank = {
                "municipio":          "Município",
                "ideb_anos_iniciais": f"IDEB EF1 ({ano_sel_mun})",
                "ideb_anos_finais":   f"IDEB EF2 ({ano_sel_mun})",
                "ideb_ensino_medio":  f"IDEB EM  ({ano_sel_mun})",
            }

            top5 = (df_mun.nlargest(5, "ideb_anos_iniciais")[cols_rank]
                    .rename(columns=rename_rank).reset_index(drop=True))
            bot5 = (df_mun.nsmallest(5, "ideb_anos_iniciais")[cols_rank]
                    .rename(columns=rename_rank).reset_index(drop=True))
            top5.index += 1
            bot5.index += 1

            col_t1, col_t2 = st.columns(2)
            col_t1.markdown(f"**Top 5 — maior IDEB EF1 em PE ({ano_sel_mun})**")
            if nac_ini:
                col_t1.caption(f"Referência: média nacional EF1 = {nac_ini}")
            col_t1.dataframe(top5, use_container_width=True)

            col_t2.markdown(f"**Bottom 5 — menor IDEB EF1 em PE ({ano_sel_mun})**")
            col_t2.caption("Municípios que mais precisam de atenção de política pública.")
            col_t2.dataframe(bot5, use_container_width=True)

            st.caption(
                "**Nota metodológica:** IDEB EF1 = IDEB dos anos iniciais do Ensino Fundamental "
                f"(1º ao 5º ano), rede pública (escolas municipais e estaduais), ano {ano_sel_mun}. "
                "IDEB EF2 = Anos Finais (6º ao 9º ano). IDEB EM = Ensino Médio. "
                "Fonte primária: arquivo Excel INEP "
                f"`divulgacao_anos_iniciais_municipios_{ano_sel_mun}.xlsx`, "
                "baixado diretamente de download.inep.gov.br."
            )
        else:
            st.info(f"Sem dados para {ano_sel_mun}. Execute o pipeline de educacao.")
    else:
        st.info("Execute o pipeline de educacao para ver a analise municipal.")

    st.write("---")

    # ══ SEÇÃO 5: A RESPOSTA ═══════════════════════════════════════
    st.subheader("📋 A Resposta: o que os dados indicam")

    col_resp1, col_resp2 = st.columns(2)

    with col_resp1:
        st.markdown("#### O que podemos afirmar com os dados")
        pontos = []

        if not df_ideb_hist.empty:
            df_ai3 = df_ideb_hist[df_ideb_hist["segmento"] == "anos_iniciais"]
            if not df_ai3.empty:
                delta_ideb3 = df_ai3["ideb_medio"].iloc[-1] - df_ai3["ideb_medio"].iloc[0]
                anos_ideb3  = f"{int(df_ai3['ano'].iloc[0])}-{int(df_ai3['ano'].iloc[-1])}"
                pontos.append(f"✅ IDEB medio PE cresceu **{delta_ideb3:+.2f}** pts ({anos_ideb3}) — tendencia consistente de melhora")

        if not df_pnad_anual.empty:
            df_pe3 = df_pnad_anual[df_pnad_anual["uf"] == "Pernambuco"].dropna(subset=["desocupacao"])
            if not df_pe3.empty:
                delta_d3 = df_pe3["desocupacao"].iloc[-1] - df_pe3["desocupacao"].iloc[0]
                pontos.append(
                    f"{'✅' if delta_d3 < 0 else '⚠️'} Desocupacao PE variou **{delta_d3:+.1f} pp** "
                    f"— a melhora no emprego foi mais lenta que na educacao"
                )
            df_comp3 = pd.merge(
                df_pnad_anual[df_pnad_anual["uf"] == "Pernambuco"][["ano","desocupacao"]].dropna().rename(columns={"desocupacao":"pe"}),
                df_pnad_anual[df_pnad_anual["uf"] == "Brasil"][["ano","desocupacao"]].dropna().rename(columns={"desocupacao":"br"}),
                on="ano"
            )
            if not df_comp3.empty:
                gap3 = (df_comp3["pe"] - df_comp3["br"]).mean()
                pontos.append(f"⚠️ PE permanece **{gap3:.1f} pp** acima da media nacional de desocupacao")

        if not df_mart.empty:
            gap_mun = df_mart["ideb_anos_iniciais"].max() - df_mart["ideb_anos_iniciais"].min()
            pontos.append(f"ℹ️ Gap IDEB entre municipios de PE: **{gap_mun:.2f}** pts — desigualdade interna relevante")

        for p in pontos:
            st.markdown(p)

    with col_resp2:
        st.markdown("#### O que os dados NAO permitem afirmar")
        st.markdown("""
        ❌ Correlacao direta IDEB municipal x desemprego municipal
        _(PNAD nao e representativa ao nivel municipal)_

        ❌ Causalidade — correlacao temporal tem poucos pontos

        ❌ Desconsiderar o ciclo economico — crise 2015-17 e pandemia
        2020 impactaram o emprego independente da educacao

        ---
        **Para responder com rigor municipal:**
        - Censo Demografico 2022 (IBGE — em divulgacao)
        - RAIS / CAGED desagregados por municipio
        - Dados de renda do trabalho (PNAD Continua nao e municipal)
        """)

    st.info(
        "**Conclusao:** PE melhorou significativamente em educacao, mas a taxa de desocupacao "
        "segue alta e acima da media nacional. Isso e consistente com a literatura: "
        "educacao melhora a **empregabilidade individual**, mas a **geracao de empregos** "
        "depende do crescimento economico regional e de politicas de formalizacao.",
        icon="🎯",
    )

    st.write("---")
    with st.expander("📋 Nota metodologica completa"):
        st.markdown("""
        **Fontes:**
        - **IDEB**: INEP — bienal (2005–2021+). Granularidade: **municipal**, rede publica.
        - **Desocupacao / Informalidade / Participacao**: IBGE — PNAD Continua. Granularidade: **estadual**.

        **Limitacao central:**
        A correlacao IDEB municipal x desocupacao municipal nao e calculavel com dados publicos
        disponiveis nesta escala temporal. A PNAD Continua produz estimativas confiaveis apenas
        para estados e regioes metropolitanas.

        **O que foi feito:**
        Analise temporal ao nivel estadual (IDEB medio PE x desocupacao PE);
        analise de desigualdade interna (distribuicao do IDEB entre os 184 municipios de PE);
        comparacao PE vs Brasil.

        **Para responder a pergunta com rigor municipal:**
        Censo Demografico 2022, RAIS por municipio ou CAGED por municipio.
        """)
