"""
educacao_transformer.py
-----------------------
Transforma os DataFrames brutos do INEP em documentos Silver/Gold
compatíveis com a arquitetura medalhão do projeto.

Cada documento representa:
    município × rede × segmento × ano → indicadores educacionais

chave_unica = MD5(municipio_codigo_rede_segmento_ano)
"""

import hashlib
import logging
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)


class EducacaoTransformer:
    """
    Combina dados de IDEB e Censo Escolar em documentos padronizados
    para carga na camada Gold (SQLite).
    """

    def transform(
        self,
        df_ideb_iniciais: pd.DataFrame,
        df_ideb_finais: pd.DataFrame,
        df_ideb_em: Optional[pd.DataFrame] = None,
        df_rendimento: Optional[pd.DataFrame] = None,
        df_distorcao: Optional[pd.DataFrame] = None,
    ) -> list[dict]:
        """
        Consolida os DataFrames do INEP em uma lista de documentos Gold.

        Args:
            df_ideb_iniciais: IDEB anos iniciais (EF1) por município
            df_ideb_finais:   IDEB anos finais (EF2) por município
            df_ideb_em:       IDEB ensino médio por município (opcional)
            df_rendimento:    Taxas de rendimento do Censo Escolar (opcional)
            df_distorcao:     Distorção idade-série do Censo Escolar (opcional)

        Returns:
            Lista de dicts prontos para carga no SQLiteEducacaoLoader.
        """
        partes = [df_ideb_iniciais, df_ideb_finais]
        if df_ideb_em is not None and not df_ideb_em.empty:
            partes.append(df_ideb_em)
        df_ideb = pd.concat(partes, ignore_index=True)

        # Índice de rendimento por município (se disponível)
        rend_idx = self._build_rendimento_index(df_rendimento) if df_rendimento is not None else {}
        dist_idx = self._build_distorcao_index(df_distorcao)   if df_distorcao  is not None else {}

        documents = []
        for _, row in df_ideb.iterrows():
            mun_cod  = str(row["municipio_codigo"]).strip()
            mun_nome = str(row["municipio"]).strip()
            rede     = str(row.get("rede", "Total")).strip()
            segmento = str(row["segmento"]).strip()
            ano      = int(row["ano"])

            chave = self._chave_unica(mun_cod, rede, segmento, ano)

            rend = rend_idx.get((mun_cod, rede, ano), {})
            dist = dist_idx.get((mun_cod, rede, ano), None)

            doc = {
                "chave_unica":           chave,
                "municipio_codigo":      mun_cod,
                "municipio":             mun_nome,
                "uf":                    str(row.get("uf", "PE")),
                "rede":                  rede,
                "segmento":              segmento,
                "ano":                   ano,
                "ideb":                  row.get("ideb"),
                "meta_ideb":             row.get("meta_ideb"),
                "taxa_aprovacao":        rend.get("taxa_aprovacao"),
                "taxa_reprovacao":       rend.get("taxa_reprovacao"),
                "taxa_abandono":         rend.get("taxa_abandono"),
                "distorcao_idade_serie": dist,
                "fonte_ideb":            "INEP_IDEB_2021",
                "fonte_censo":           "INEP_CensoEscolar" if (rend or dist) else None,
            }
            documents.append(doc)

        # Dimensões únicas
        municipios = {
            d["municipio_codigo"]: {
                "municipio_codigo": d["municipio_codigo"],
                "municipio":        d["municipio"],
                "uf":               d["uf"],
            }
            for d in documents
        }.values()

        logger.info(
            "Transformação concluída: %d documentos educação, %d municípios únicos",
            len(documents), len(list(municipios)),
        )
        return documents

    # -----------------------------------------------------------------------
    # Índices de enriquecimento
    # -----------------------------------------------------------------------

    def _build_rendimento_index(self, df: pd.DataFrame) -> dict:
        """
        Constrói índice (municipio_codigo, rede, ano) → {aprovacao, reprovacao, abandono}.
        Os nomes exatos das colunas variam entre edições do INEP — usamos heurística.
        """
        idx = {}
        rede_col = self._find_col(df, ["REDE", "NO_DEPENDENCIA", "DEPENDENCIA"])
        ano_col  = self._find_col(df, ["NU_ANO_CENSO", "ANO"])
        mun_col  = self._find_col(df, ["CO_MUNICIPIO", "COD_MUNICIPIO"])

        aprov_col = self._find_col(df, ["APROVACAO", "APROV", "TX_APROV"])
        reprov_col = self._find_col(df, ["REPROVACAO", "REPROV", "TX_REPROV"])
        aband_col  = self._find_col(df, ["ABANDONO", "EVASAO", "TX_ABANDON"])

        for _, row in df.iterrows():
            mun = str(row.get(mun_col, "")).strip().split(".")[0] if mun_col else ""
            rede = str(row.get(rede_col, "Total")).strip() if rede_col else "Total"
            ano  = int(row[ano_col]) if ano_col and pd.notna(row.get(ano_col)) else 0
            key  = (mun, rede, ano)
            idx[key] = {
                "taxa_aprovacao":  self._safe_float(row, aprov_col),
                "taxa_reprovacao": self._safe_float(row, reprov_col),
                "taxa_abandono":   self._safe_float(row, aband_col),
            }
        return idx

    def _build_distorcao_index(self, df: pd.DataFrame) -> dict:
        """Constrói índice (municipio_codigo, rede, ano) → distorcao_float."""
        idx = {}
        rede_col = self._find_col(df, ["REDE", "NO_DEPENDENCIA"])
        ano_col  = self._find_col(df, ["NU_ANO_CENSO", "ANO"])
        mun_col  = self._find_col(df, ["CO_MUNICIPIO", "COD_MUNICIPIO"])
        dist_col = self._find_col(df, ["DISTORCAO", "TX_DISTORCAO", "PERC_DIST"])

        for _, row in df.iterrows():
            mun  = str(row.get(mun_col, "")).strip().split(".")[0] if mun_col else ""
            rede = str(row.get(rede_col, "Total")).strip() if rede_col else "Total"
            ano  = int(row[ano_col]) if ano_col and pd.notna(row.get(ano_col)) else 0
            idx[(mun, rede, ano)] = self._safe_float(row, dist_col)

        return idx

    # -----------------------------------------------------------------------
    # Helpers
    # -----------------------------------------------------------------------

    @staticmethod
    def _chave_unica(mun_cod: str, rede: str, segmento: str, ano: int) -> str:
        raw = f"{mun_cod}_{rede}_{segmento}_{ano}"
        return hashlib.md5(raw.encode()).hexdigest()

    @staticmethod
    def _find_col(df: pd.DataFrame, candidates: list[str]) -> Optional[str]:
        """Retorna o primeiro nome de coluna que bate com algum candidato (case-insensitive)."""
        cols_upper = {str(c).upper(): c for c in df.columns}
        for cand in candidates:
            if cand.upper() in cols_upper:
                return cols_upper[cand.upper()]
        for cand in candidates:
            for key, val in cols_upper.items():
                if cand.upper() in key:
                    return val
        return None

    @staticmethod
    def _safe_float(row: pd.Series, col: Optional[str]) -> Optional[float]:
        if col is None or col not in row.index:
            return None
        v = row[col]
        if pd.isna(v):
            return None
        try:
            return float(str(v).replace(",", "."))
        except (ValueError, TypeError):
            return None
