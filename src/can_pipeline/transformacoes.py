"""
Funções de transformação extraídas de Park & Kim (2019), arXiv:1911.09870.

São funções Python puras, sem dependência do Airflow: o DAG
(dags/pipeline_can.py) e o script local (can_pipeline.local) usam as mesmas.
"""
import numpy as np
import pandas as pd


def validar(df: pd.DataFrame) -> None:
    """Garante que todas as colunas são numéricas."""
    nao_numericas = df.select_dtypes(exclude="number").columns.tolist()
    if nao_numericas:
        raise ValueError(f"Colunas não numéricas: {nao_numericas}")


def remover_correlacionados(df: pd.DataFrame, limiar: float = 0.95):
    """Para cada par com |correlação| > limiar, remove o segundo atributo."""
    corr = df.corr().abs()
    triangulo = corr.where(np.triu(np.ones(corr.shape, dtype=bool), k=1))
    remover = [c for c in triangulo.columns if (triangulo[c] > limiar).any()]
    return df.drop(columns=remover), remover


def remover_nao_influentes(df: pd.DataFrame):
    """Remove atributos totalmente vazios ou constantes (um único valor distinto).

    A constância é verificada pelo número de valores distintos, e não por
    desvio padrão == 0: por erro de arredondamento de ponto flutuante, uma
    coluna com -10.2 em todas as linhas tem desvio padrão ~1e-15, e não 0.

    Adaptação: a regra do artigo "valores que não variam entre motoristas"
    exige vários motoristas; com um único arquivo ela não se aplica.
    """
    vazias = df.columns[df.isna().all()].tolist()
    constantes = [c for c in df.columns if c not in vazias and df[c].nunique() == 1]
    return df.drop(columns=vazias + constantes), {"vazias": vazias, "constantes": constantes}


def normalizar_min_max(df: pd.DataFrame) -> pd.DataFrame:
    """X_norm = (X - min) / (max - min), por atributo."""
    return (df - df.min()) / (df.max() - df.min())


def planejar_blocos(n_linhas: int, tamanho: int, passo: int, n_blocos: int):
    """Divide os inícios das janelas em blocos de trabalho para o paralelismo.

    Retorna uma lista de (primeiro_inicio, ultimo_inicio).
    """
    if n_linhas < tamanho:
        raise ValueError(f"O arquivo tem {n_linhas} linhas, menos que a janela de {tamanho}")
    inicios = np.arange(0, n_linhas - tamanho + 1, passo)
    partes = [p for p in np.array_split(inicios, n_blocos) if len(p)]
    return [(int(p[0]), int(p[-1])) for p in partes]


def gerar_janelas(df: pd.DataFrame, primeiro: int, ultimo: int,
                  tamanho: int, passo: int) -> pd.DataFrame:
    """Cada janela vira uma linha: atributo_t00, ..., atributo_t32 (formato largo)."""
    inicios = range(primeiro, ultimo + 1, passo)
    valores = df.to_numpy()
    colunas = [f"{c}_t{i:02d}" for i in range(tamanho) for c in df.columns]
    linhas = [valores[s:s + tamanho].reshape(-1) for s in inicios]
    janelas = pd.DataFrame(linhas, columns=colunas)
    janelas.insert(0, "inicio_s", list(inicios))
    return janelas


def consolidar_janelas(blocos: list[pd.DataFrame]) -> pd.DataFrame:
    """Junta os blocos na ordem e numera as janelas."""
    df = pd.concat(blocos, ignore_index=True)
    df.insert(0, "janela_id", range(len(df)))
    return df
