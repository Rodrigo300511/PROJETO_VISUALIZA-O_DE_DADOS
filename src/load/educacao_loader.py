"""
educacao_loader.py
------------------
Carrega dados educacionais na camada Gold (SQLite) e constrói o mart analítico.

Tabelas criadas (adicionadas ao pnad_gold.db existente):
  dim_municipio               — municípios de PE com código IBGE
  fato_educacao               — IDEB + indicadores Censo Escolar por município/ano
  mart_educacao_empregabilidade — mart analítico juntando educação (municipal)
                                  e empregabilidade (estadual — PNAD PE)

NOTA METODOLÓGICA:
  A PNAD Contínua não é representativa ao nível municipal. Os campos de
  empregabilidade no mart refletem o estado de Pernambuco como um todo.
  Esta limitação está registrada no campo `nota_metodologica` de cada linha.
"""

import logging
import os
import sqlite3
from datetime import datetime, timezone

from dotenv import load_dotenv

from .base_loader import BaseLoader

load_dotenv()
logger = logging.getLogger(__name__)

_NOTA_METODOLOGICA = (
    "ATENÇÃO: campos desocupacao_uf, informalidade_uf e participacao_uf "
    "referem-se ao estado de Pernambuco (PNAD Contínua, nível estadual). "
    "A PNAD não é representativa ao nível municipal."
)


class EducacaoLoader(BaseLoader):
    """
    Loader para dados educacionais na camada Gold.
    Reutiliza o pnad_gold.db existente — apenas adiciona novas tabelas.
    """

    def __init__(self):
        self.db_path = os.getenv("SQLITE_DB_PATH", "pnad_gold.db")
        self._initialize_schema()
        logger.info("EducacaoLoader inicializado. Banco: %s", self.db_path)

    # -----------------------------------------------------------------------
    # Interface pública
    # -----------------------------------------------------------------------

    def load_documents(self, documents: list[dict]) -> int:
        """
        Persiste os documentos de educação e atualiza o mart.

        Args:
            documents: Lista retornada pelo EducacaoTransformer.transform()

        Returns:
            Número de fatos gravados.
        """
        if not documents:
            return 0

        dim_municipios = list({
            d["municipio_codigo"]: (
                d["municipio_codigo"],
                d["municipio"],
                d.get("uf", "PE"),
            )
            for d in documents
        }.values())

        fato_rows = [self._doc_to_row(d) for d in documents]

        with sqlite3.connect(self.db_path) as con:
            con.executemany(
                "INSERT OR REPLACE INTO dim_municipio (municipio_codigo, municipio, uf) VALUES (?,?,?)",
                dim_municipios,
            )
            con.executemany(
                """
                INSERT OR REPLACE INTO fato_educacao
                    (chave_unica, municipio_codigo, municipio, uf, rede, segmento, ano,
                     ideb, meta_ideb, taxa_aprovacao, taxa_reprovacao, taxa_abandono,
                     distorcao_idade_serie, fonte_ideb, fonte_censo, data_carga)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                fato_rows,
            )
            con.commit()

        logger.info("fato_educacao: %d linhas gravadas, %d municípios", len(fato_rows), len(dim_municipios))
        self._rebuild_mart()
        return len(fato_rows)

    def health_check(self) -> bool:
        try:
            with sqlite3.connect(self.db_path) as con:
                con.execute("SELECT 1 FROM fato_educacao LIMIT 1")
            return True
        except Exception:
            return False

    # -----------------------------------------------------------------------
    # Schema
    # -----------------------------------------------------------------------

    def _initialize_schema(self):
        with sqlite3.connect(self.db_path) as con:
            # Adiciona colunas de ensino_médio se a tabela já existia sem elas
            for col, tipo in [("ideb_ensino_medio", "REAL"), ("meta_ideb_em", "REAL")]:
                try:
                    con.execute(
                        f"ALTER TABLE mart_educacao_empregabilidade ADD COLUMN {col} {tipo}"
                    )
                except Exception:
                    pass  # coluna já existe
            con.executescript("""
                CREATE TABLE IF NOT EXISTS dim_municipio (
                    municipio_codigo TEXT PRIMARY KEY,
                    municipio        TEXT NOT NULL,
                    uf               TEXT NOT NULL DEFAULT 'PE'
                );

                CREATE TABLE IF NOT EXISTS fato_educacao (
                    chave_unica           TEXT PRIMARY KEY,
                    municipio_codigo      TEXT NOT NULL,
                    municipio             TEXT NOT NULL,
                    uf                    TEXT NOT NULL,
                    rede                  TEXT NOT NULL,
                    segmento              TEXT NOT NULL,
                    ano                   INTEGER NOT NULL,
                    ideb                  REAL,
                    meta_ideb             REAL,
                    taxa_aprovacao        REAL,
                    taxa_reprovacao       REAL,
                    taxa_abandono         REAL,
                    distorcao_idade_serie REAL,
                    fonte_ideb            TEXT,
                    fonte_censo           TEXT,
                    data_carga            TEXT,
                    FOREIGN KEY (municipio_codigo) REFERENCES dim_municipio(municipio_codigo)
                );

                CREATE INDEX IF NOT EXISTS idx_edu_municipio ON fato_educacao(municipio_codigo);
                CREATE INDEX IF NOT EXISTS idx_edu_ano       ON fato_educacao(ano);
                CREATE INDEX IF NOT EXISTS idx_edu_segmento  ON fato_educacao(segmento, rede);

                CREATE TABLE IF NOT EXISTS mart_educacao_empregabilidade (
                    municipio_codigo         TEXT NOT NULL,
                    municipio                TEXT NOT NULL,
                    uf                       TEXT NOT NULL DEFAULT 'PE',
                    ano                      INTEGER NOT NULL,
                    -- Educação (nível municipal — INEP)
                    ideb_anos_iniciais       REAL,
                    meta_ideb_iniciais       REAL,
                    ideb_anos_finais         REAL,
                    meta_ideb_finais         REAL,
                    ideb_ensino_medio        REAL,
                    meta_ideb_em             REAL,
                    taxa_aprovacao           REAL,
                    taxa_reprovacao          REAL,
                    taxa_abandono            REAL,
                    distorcao_idade_serie    REAL,
                    -- Empregabilidade (nível estadual PE — PNAD Contínua)
                    desocupacao_uf           REAL,
                    informalidade_uf         REAL,
                    participacao_uf          REAL,
                    periodo_pnad             TEXT,
                    -- Transparência
                    nota_metodologica        TEXT,
                    data_atualizacao         TEXT,
                    PRIMARY KEY (municipio_codigo, ano)
                );

                CREATE INDEX IF NOT EXISTS idx_mart_ano
                    ON mart_educacao_empregabilidade(ano);
            """)

    # -----------------------------------------------------------------------
    # Mart
    # -----------------------------------------------------------------------

    def _rebuild_mart(self):
        """
        Reconstrói o mart juntando fato_educacao com os dados PNAD de Pernambuco.

        A empregabilidade é em nível estadual — registrada na nota_metodologica.
        """
        now = datetime.now(timezone.utc).isoformat()
        nota = _NOTA_METODOLOGICA

        with sqlite3.connect(self.db_path) as con:
            con.execute("DELETE FROM mart_educacao_empregabilidade")
            con.execute(f"""
                INSERT INTO mart_educacao_empregabilidade
                SELECT
                    ai.municipio_codigo,
                    ai.municipio,
                    ai.uf,
                    ai.ano,
                    ai.ideb             AS ideb_anos_iniciais,
                    ai.meta_ideb        AS meta_ideb_iniciais,
                    af.ideb             AS ideb_anos_finais,
                    af.meta_ideb        AS meta_ideb_finais,
                    em.ideb             AS ideb_ensino_medio,
                    em.meta_ideb        AS meta_ideb_em,
                    COALESCE(ai.taxa_aprovacao,  af.taxa_aprovacao,  em.taxa_aprovacao)  AS taxa_aprovacao,
                    COALESCE(ai.taxa_reprovacao, af.taxa_reprovacao, em.taxa_reprovacao) AS taxa_reprovacao,
                    COALESCE(ai.taxa_abandono,   af.taxa_abandono,   em.taxa_abandono)   AS taxa_abandono,
                    COALESCE(ai.distorcao_idade_serie, af.distorcao_idade_serie, em.distorcao_idade_serie) AS distorcao_idade_serie,
                    -- PNAD PE — valor médio dos 4 trimestres do ano (nível estadual)
                    (
                        SELECT AVG(f.valor) FROM fato_pnad f
                        WHERE f.variavel_codigo = '4099'
                          AND f.uf = 'Pernambuco'
                          AND f.sexo = 'Total'
                          AND (f.periodo LIKE ai.ano || 'T%'
                            OR f.periodo LIKE ai.ano || 'T0%')
                    ) AS desocupacao_uf,
                    (
                        SELECT AVG(f.valor) FROM fato_pnad f
                        WHERE f.variavel_codigo = '12466'
                          AND f.uf = 'Pernambuco'
                          AND f.sexo = 'Total'
                          AND (f.periodo LIKE ai.ano || 'T%'
                            OR f.periodo LIKE ai.ano || 'T0%')
                    ) AS informalidade_uf,
                    (
                        SELECT AVG(f.valor) FROM fato_pnad f
                        WHERE f.variavel_codigo = '4096'
                          AND f.uf = 'Pernambuco'
                          AND f.sexo = 'Total'
                          AND (f.periodo LIKE ai.ano || 'T%'
                            OR f.periodo LIKE ai.ano || 'T0%')
                    ) AS participacao_uf,
                    'PNAD_PE_media_anual' AS periodo_pnad,
                    '{nota}' AS nota_metodologica,
                    '{now}'  AS data_atualizacao
                FROM fato_educacao ai
                LEFT JOIN fato_educacao af
                    ON  af.municipio_codigo = ai.municipio_codigo
                    AND af.ano              = ai.ano
                    AND af.segmento         = 'anos_finais'
                    AND af.rede             = ai.rede
                LEFT JOIN fato_educacao em
                    ON  em.municipio_codigo = ai.municipio_codigo
                    AND em.ano              = ai.ano
                    AND em.segmento         = 'ensino_medio'
                    AND em.rede             = ai.rede
                WHERE ai.segmento = 'anos_iniciais'
                  AND ai.rede = 'Pública'
            """)
            con.commit()

            cur = con.execute("SELECT COUNT(*) FROM mart_educacao_empregabilidade")
            n = cur.fetchone()[0]
            logger.info("mart_educacao_empregabilidade: %d linhas reconstruídas", n)

    # -----------------------------------------------------------------------
    # Helper
    # -----------------------------------------------------------------------

    @staticmethod
    def _doc_to_row(doc: dict) -> tuple:
        now = datetime.now(timezone.utc).isoformat()
        return (
            doc["chave_unica"],
            doc["municipio_codigo"],
            doc["municipio"],
            doc.get("uf", "PE"),
            doc.get("rede", "Total"),
            doc["segmento"],
            doc["ano"],
            doc.get("ideb"),
            doc.get("meta_ideb"),
            doc.get("taxa_aprovacao"),
            doc.get("taxa_reprovacao"),
            doc.get("taxa_abandono"),
            doc.get("distorcao_idade_serie"),
            doc.get("fonte_ideb"),
            doc.get("fonte_censo"),
            now,
        )
