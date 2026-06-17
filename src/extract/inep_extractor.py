"""
inep_extractor.py
-----------------
Extrai dados educacionais do INEP para municípios de Pernambuco.

Fontes:
  - IDEB (Índice de Desenvolvimento da Educação Básica): bienal, nível municipal
  - Indicadores Educacionais do Censo Escolar: taxa de rendimento e distorção

Limitação transparente:
  A PNAD Contínua NÃO é representativa no nível municipal.
  Dados de empregabilidade no mart são fornecidos em nível estadual (UF=PE).
"""

import io
import logging
import re
import time
import urllib3
import zipfile
from typing import Optional

import pandas as pd
import requests

# O portal do INEP usa certificado ICP-Brasil, não incluso no bundle padrão do Python.
# Desabilitamos a verificação SSL apenas para este extractor (download.inep.gov.br).
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# URLs públicas do INEP (download.inep.gov.br)
# ---------------------------------------------------------------------------

# IDEB — municípios
# Cada arquivo contém toda a série histórica bienal (2005–ano de referência).
# Ordem: tenta o mais recente primeiro, cai para versão anterior.
_IDEB_URLS = {
    "anos_iniciais": [
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2023/divulgacao_anos_iniciais_municipios_2023.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2021/divulgacao_anos_iniciais_municipios_2021.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2019/divulgacao_anos_iniciais_municipios_2019.xlsx",
    ],
    "anos_finais": [
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2023/divulgacao_anos_finais_municipios_2023.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2021/divulgacao_anos_finais_municipios_2021.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2019/divulgacao_anos_finais_municipios_2019.xlsx",
    ],
    # Ensino Médio: cobre anos 2005–2023 (bienal).
    # Disponível apenas para municípios que possuem escola de EM.
    "ensino_medio": [
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2023/divulgacao_ensino_medio_municipios_2023.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2021/divulgacao_ensino_medio_municipios_2021.xlsx",
        "https://download.inep.gov.br/educacao_basica/portal_ideb"
        "/planilhas_para_download/2019/divulgacao_ensino_medio_municipios_2019.xlsx",
    ],
}

# Indicadores de rendimento escolar (aprovação / reprovação / abandono)
# INEP reorganizou URLs — tentamos em sequência
_RENDIMENTO_URLS = [
    "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2022/taxas_de_rendimento_escolar_2022.zip",
    "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2022/taxa_rendimento_2022.zip",
    "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2021/taxas_de_rendimento_escolar_2021.zip",
]

# Distorção idade-série
_DISTORCAO_URLS = [
    "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2022/distorcao_2022.zip",
    "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2021/distorcao_2021.zip",
]

_TIMEOUT = 90  # segundos


class INEPExtractor:
    """
    Extrai dados do INEP para municípios de Pernambuco (UF='PE').

    Todos os downloads são feitos via HTTP GET sem autenticação —
    apenas dados públicos disponíveis no portal do INEP.
    """

    UF_CODE = "PE"

    def __init__(self):
        self._session = requests.Session()
        self._session.verify = False  # ICP-Brasil cert não incluso no bundle padrão
        self._session.headers.update({
            "User-Agent": "PNADEtlPipeline/1.0 (educacao; dados abertos)"
        })

    # -----------------------------------------------------------------------
    # Métodos públicos
    # -----------------------------------------------------------------------

    def extract_ideb(self, segmento: str = "anos_iniciais") -> pd.DataFrame:
        """
        Baixa e parseia o IDEB para municípios de PE.
        Tenta 2023 (série completa 2005–2023) e cai para 2021 se necessário.

        Args:
            segmento: 'anos_iniciais' ou 'anos_finais'

        Returns:
            DataFrame com colunas:
                municipio_codigo, municipio, uf, rede, segmento, ano, ideb, meta_ideb
        """
        urls = _IDEB_URLS[segmento]
        last_exc = None
        for url in urls:
            try:
                logger.info("IDEB %s — tentando %s", segmento, url)
                resp = self._get(url)
                df_raw = pd.read_excel(io.BytesIO(resp.content), engine="openpyxl", header=None)
                result = self._parse_ideb(df_raw, segmento)
                logger.info("IDEB %s — OK com %s (%d registros)", segmento, url, len(result))
                return result
            except Exception as exc:
                logger.warning("IDEB %s — falhou em %s: %s", segmento, url, exc)
                last_exc = exc
        raise RuntimeError(f"Todas as URLs de IDEB {segmento} falharam") from last_exc

    def extract_rendimento(self) -> Optional[pd.DataFrame]:
        """
        Tenta obter taxas de rendimento (aprovação, reprovação, abandono) do Censo Escolar.
        Retorna None se nenhuma URL funcionar — campo ficará NULL no mart.
        """
        for url in _RENDIMENTO_URLS:
            try:
                logger.info("Rendimento — tentando %s", url)
                resp = self._get(url)
                return self._parse_zip_indicador(resp.content, "rendimento")
            except Exception as exc:
                logger.warning("URL falhou (%s): %s", url, exc)
        logger.warning("Taxas de rendimento indisponíveis — campo ficará NULL no mart.")
        return None

    def extract_distorcao(self) -> Optional[pd.DataFrame]:
        """
        Tenta obter a taxa de distorção idade-série do Censo Escolar.
        Retorna None se nenhuma URL funcionar.
        """
        for url in _DISTORCAO_URLS:
            try:
                logger.info("Distorção — tentando %s", url)
                resp = self._get(url)
                return self._parse_zip_indicador(resp.content, "distorcao")
            except Exception as exc:
                logger.warning("URL falhou (%s): %s", url, exc)
        logger.warning("Distorção idade-série indisponível — campo ficará NULL no mart.")
        return None

    # -----------------------------------------------------------------------
    # Parsers internos
    # -----------------------------------------------------------------------

    def _parse_ideb(self, df: pd.DataFrame, segmento: str) -> pd.DataFrame:
        """
        Localiza a linha de cabeçalho no Excel do INEP e transforma
        as colunas de ano (VL_OBSERVADO_XXXX) em linhas.
        """
        header_idx = self._find_header(df, ["CO_MUNICIPIO", "SG_UF"])
        df.columns = [str(c).strip() for c in df.iloc[header_idx]]
        df = df.iloc[header_idx + 1:].reset_index(drop=True)

        # A coluna pode não existir se o header não foi encontrado — verifica
        municipio_col = self._col(df, ["CO_MUNICIPIO", "COD_MUNICIPIO", "CODIGO", "CO_MUN"])
        if municipio_col is None:
            logger.error(
                "IDEB %s — coluna CO_MUNICIPIO não encontrada. Colunas: %s",
                segmento, list(df.columns[:15]),
            )
            return pd.DataFrame()

        df = df.dropna(subset=[municipio_col])

        # Filtra PE
        uf_col = self._col(df, ["SG_UF", "UF", "CO_UF", "NO_UF"])
        if uf_col is None:
            logger.error("IDEB %s — coluna UF não encontrada. Colunas: %s", segmento, list(df.columns[:15]))
            return pd.DataFrame()
        df = df[df[uf_col].astype(str).str.strip().str.upper() == self.UF_CODE].copy()

        nome_col = self._col(df, ["NO_MUNICIPIO", "MUNICIPIO", "NOME_MUNICIPIO", "NO_MUN"])
        rede_col = self._col(df, ["NO_DEPENDENCIA", "REDE", "DEPENDENCIA", "NO_REDE"])

        # Colunas de IDEB observado e meta/projetado (por ano)
        # INEP usa "VL_OBSERVADO_2021" — o separador é underscore, não espaço
        ideb_cols = [c for c in df.columns if re.search(r"(OBSERVADO|IDEB)[_\s]*\d{4}", str(c).upper())]
        meta_cols = [c for c in df.columns if re.search(r"(META|PROJETADO)[_\s]*\d{4}", str(c).upper())]

        logger.info(
            "IDEB %s — header_idx=%d, municipios PE=%d, ideb_cols=%d (%s...)",
            segmento, header_idx, len(df), len(ideb_cols),
            [str(c)[:20] for c in ideb_cols[:3]],
        )

        if not ideb_cols:
            logger.error(
                "IDEB %s — nenhuma coluna de observação encontrada. Primeiras colunas: %s",
                segmento, list(df.columns[:20]),
            )
            return pd.DataFrame()

        rows = []
        for _, row in df.iterrows():
            mun_cod = str(row[municipio_col]).strip().split(".")[0]  # remove .0
            mun_nome = str(row[nome_col]).strip()
            rede     = str(row[rede_col]).strip() if rede_col else "Total"

            for col in ideb_cols:
                ano = self._ano_da_coluna(col)
                if not ano:
                    continue
                val_raw = row[col]
                if pd.isna(val_raw) or str(val_raw).strip() in {"", "-", "ND", "nd", "*"}:
                    continue
                try:
                    ideb_val = float(str(val_raw).replace(",", "."))
                except ValueError:
                    continue

                meta_col = next((m for m in meta_cols if str(ano) in str(m)), None)
                meta_val = None
                if meta_col is not None and not pd.isna(row.get(meta_col)):
                    try:
                        meta_val = float(str(row[meta_col]).replace(",", "."))
                    except ValueError:
                        pass

                rows.append({
                    "municipio_codigo": mun_cod,
                    "municipio":        mun_nome,
                    "uf":               self.UF_CODE,
                    "rede":             rede,
                    "segmento":         segmento,
                    "ano":              ano,
                    "ideb":             ideb_val,
                    "meta_ideb":        meta_val,
                })

        result = pd.DataFrame(rows)
        logger.info("IDEB %s — %d registros PE extraídos", segmento, len(result))
        return result

    def _parse_zip_indicador(self, content: bytes, tipo: str) -> pd.DataFrame:
        """Abre ZIP do INEP, extrai o Excel de municípios e parseia."""
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            candidatos = [
                n for n in zf.namelist()
                if n.lower().endswith(".xlsx") and "municipio" in n.lower()
            ]
            if not candidatos:
                candidatos = [n for n in zf.namelist() if n.lower().endswith(".xlsx")]
            if not candidatos:
                raise ValueError(f"Nenhum .xlsx encontrado no ZIP de {tipo}")

            logger.info("%s — lendo %s do ZIP", tipo, candidatos[0])
            with zf.open(candidatos[0]) as fh:
                df_raw = pd.read_excel(fh, engine="openpyxl", header=None)

        return self._parse_indicador_flat(df_raw, tipo)

    def _parse_indicador_flat(self, df: pd.DataFrame, tipo: str) -> pd.DataFrame:
        """Parseia arquivo de indicadores educacionais (rendimento ou distorção)."""
        header_idx = self._find_header(df, ["CO_MUNICIPIO", "SG_UF"])
        df.columns = [str(c).strip() for c in df.iloc[header_idx]]
        df = df.iloc[header_idx + 1:].reset_index(drop=True)
        df = df.dropna(subset=["CO_MUNICIPIO"])

        uf_col = self._col(df, ["SG_UF", "UF"])
        df = df[df[uf_col].astype(str).str.strip().str.upper() == self.UF_CODE].copy()

        municipio_col = self._col(df, ["CO_MUNICIPIO", "COD_MUNICIPIO"])
        nome_col      = self._col(df, ["NO_MUNICIPIO", "MUNICIPIO"])

        rows = []
        for _, row in df.iterrows():
            rec = {
                "municipio_codigo": str(row[municipio_col]).strip().split(".")[0],
                "municipio":        str(row.get(nome_col, "")).strip(),
                "uf":               self.UF_CODE,
                "tipo_indicador":   tipo,
            }
            # Captura todas as colunas numéricas como atributos extras
            for col in df.columns:
                if col in (municipio_col, nome_col, uf_col):
                    continue
                v = row[col]
                if pd.notna(v):
                    try:
                        rec[str(col)] = float(str(v).replace(",", "."))
                    except (ValueError, TypeError):
                        rec[str(col)] = str(v).strip()
            rows.append(rec)

        result = pd.DataFrame(rows)
        logger.info("%s — %d registros PE extraídos", tipo, len(result))
        return result

    # -----------------------------------------------------------------------
    # Helpers
    # -----------------------------------------------------------------------

    def _find_header(self, df: pd.DataFrame, required: list[str]) -> int:
        """Localiza a linha que contém as colunas esperadas."""
        for i, row in df.iterrows():
            vals = [str(v).upper().strip() for v in row.values if pd.notna(v)]
            if all(any(r.upper() in v for v in vals) for r in required):
                return i
        logger.warning("Header não encontrado — usando linha 0")
        return 0

    @staticmethod
    def _col(df: pd.DataFrame, candidates: list[str]) -> Optional[str]:
        """Retorna o primeiro nome de coluna que bate com algum candidato."""
        cols_upper = {str(c).upper().strip(): c for c in df.columns}
        for cand in candidates:
            if cand.upper() in cols_upper:
                return cols_upper[cand.upper()]
        # Busca parcial
        for cand in candidates:
            for key, val in cols_upper.items():
                if cand.upper() in key:
                    return val
        return None

    @staticmethod
    def _ano_da_coluna(col_name: str) -> Optional[int]:
        """Extrai o ano de strings como 'VL_OBSERVADO_2021' ou 'IDEB 2021'."""
        m = re.search(r"(20\d{2})", str(col_name))
        return int(m.group(1)) if m else None

    def _get(self, url: str) -> requests.Response:
        """HTTP GET com 3 tentativas e backoff exponencial."""
        for attempt in range(3):
            try:
                resp = self._session.get(url, timeout=_TIMEOUT)
                resp.raise_for_status()
                return resp
            except Exception as exc:
                if attempt == 2:
                    raise
                wait = 2 ** attempt
                logger.warning("Tentativa %d falhou para %s: %s. Aguardando %ds...", attempt + 1, url, exc, wait)
                time.sleep(wait)
        raise RuntimeError(f"Falha ao baixar {url}")
