"""
pipeline_educacao.py
--------------------
Orquestra o ETL de dados educacionais via Prefect.

Fluxo:
    [extract_ideb]  →  [extract_censo]  →  [transform]  →  [load_gold]

Execução direta:
    python pipeline_educacao.py

As tabelas dim_municipio, fato_educacao e mart_educacao_empregabilidade
são adicionadas ao pnad_gold.db existente sem alterar as tabelas PNAD.
"""

import logging

from prefect import flow, task

from src.extract.inep_extractor import INEPExtractor
from src.load.educacao_loader import EducacaoLoader
from src.transform.educacao_transformer import EducacaoTransformer

logging.basicConfig(level=logging.INFO, format="%(levelname)s — %(name)s — %(message)s")
logger = logging.getLogger(__name__)


@task(name="extract_ideb", retries=2, retry_delay_seconds=10)
def task_extract_ideb():
    """Baixa IDEB (anos iniciais, anos finais e ensino médio) do portal INEP."""
    ext = INEPExtractor()
    df_ini = ext.extract_ideb("anos_iniciais")
    df_fin = ext.extract_ideb("anos_finais")
    df_em  = ext.extract_ideb("ensino_medio")
    logger.info(
        "IDEB extraído: %d (AI) + %d (AF) + %d (EM) registros",
        len(df_ini), len(df_fin), len(df_em),
    )
    return df_ini, df_fin, df_em


@task(name="extract_censo", retries=1)
def task_extract_censo():
    """
    Tenta baixar indicadores do Censo Escolar (rendimento e distorção).
    Retorna None para cada indicador que não estiver disponível.
    Isso NÃO interrompe o pipeline — os campos ficam NULL no mart.
    """
    ext = INEPExtractor()
    df_rend = ext.extract_rendimento()
    df_dist = ext.extract_distorcao()
    return df_rend, df_dist


@task(name="transform")
def task_transform(df_ini, df_fin, df_em, df_rend, df_dist):
    """Normaliza os DataFrames brutos em documentos Gold."""
    transformer = EducacaoTransformer()
    docs = transformer.transform(df_ini, df_fin, df_em, df_rend, df_dist)
    logger.info("Transformação: %d documentos gerados", len(docs))
    return docs


@task(name="load_gold")
def task_load_gold(documents):
    """Carrega fato_educacao, dim_municipio e reconstrói o mart."""
    loader = EducacaoLoader()
    n = loader.load_documents(documents)
    logger.info("Gold: %d linhas em fato_educacao", n)
    return n


@flow(name="pipeline-educacao-pernambuco", log_prints=True)
def pipeline_educacao():
    """Flow Prefect do pipeline de educação."""
    logger.info("=== Pipeline Educação — Pernambuco ===")

    df_ini, df_fin, df_em = task_extract_ideb()
    df_rend, df_dist      = task_extract_censo()
    documents             = task_transform(df_ini, df_fin, df_em, df_rend, df_dist)
    n                  = task_load_gold(documents)

    logger.info("Pipeline concluído. Linhas Gold: %d", n)
    return n


if __name__ == "__main__":
    pipeline_educacao()
