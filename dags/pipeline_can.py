"""
Pipeline de pré-processamento do dataset "This Car is Mine!" (CAN-bus).

Requisitos extraídos de: Park & Kim (2019), "This Car is Mine!: Automobile
Theft Countermeasure Leveraging Driver Identification with Generative
Adversarial Networks", arXiv:1911.09870.

Etapas (na ordem do artigo):
  1. extrair              -> lê e valida o CSV escolhido
  2. filtro_correlacao    -> remove um atributo de cada par com |correlação| > 0,95
  3. filtro_nao_influentes-> remove atributos vazios ou constantes
  4. normalizar           -> min-max por atributo, intervalo [0, 1]
  5. janelamento          -> janelas deslizantes de 33 s, em blocos paralelos
  6. consolidar           -> junta os blocos e grava o CSV final
  7. relatorio_tempos     -> grava o tempo de processamento de cada etapa
"""
import time
from pathlib import Path

import numpy as np
import pandas as pd
from airflow.sdk import Param, dag, task

BASE = Path("/opt/airflow/data")
RAW = BASE / "raw"
TMP = BASE / "tmp"
PROCESSED = BASE / "processed"


# ---------------------------------------------------------------------------
# Funções de transformação (Python puro, sem Airflow: dá para testar sozinhas)
# ---------------------------------------------------------------------------

def remover_correlacionados(df: pd.DataFrame, limiar: float = 0.95):
    """Para cada par com |correlação| > limiar, remove o segundo atributo."""
    corr = df.corr().abs()
    triangulo = corr.where(np.triu(np.ones(corr.shape, dtype=bool), k=1))
    remover = [c for c in triangulo.columns if (triangulo[c] > limiar).any()]
    return df.drop(columns=remover), remover


def remover_nao_influentes(df: pd.DataFrame):
    """Remove atributos totalmente vazios ou constantes (desvio padrão = 0).

    Adaptação: a regra do artigo "valores que não variam entre motoristas"
    exige vários motoristas; com um único arquivo ela não se aplica.
    """
    vazias = df.columns[df.isna().all()].tolist()
    constantes = [c for c in df.columns if c not in vazias and df[c].std() == 0]
    return df.drop(columns=vazias + constantes), {"vazias": vazias, "constantes": constantes}


def normalizar_min_max(df: pd.DataFrame) -> pd.DataFrame:
    """X_norm = (X - min) / (max - min), por atributo."""
    return (df - df.min()) / (df.max() - df.min())


def gerar_janelas(df: pd.DataFrame, inicios, tamanho: int) -> pd.DataFrame:
    """Cada janela vira uma linha: atributo_t00, ..., atributo_t32 (formato largo)."""
    valores = df.to_numpy()
    colunas = [f"{c}_t{i:02d}" for i in range(tamanho) for c in df.columns]
    linhas = [valores[s:s + tamanho].reshape(-1) for s in inicios]
    janelas = pd.DataFrame(linhas, columns=colunas)
    janelas.insert(0, "inicio_s", list(inicios))
    return janelas


def pasta_temporaria(nome_arquivo: str) -> Path:
    pasta = TMP / Path(nome_arquivo).stem
    pasta.mkdir(parents=True, exist_ok=True)
    return pasta


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

@dag(
    dag_id="pipeline_can",
    schedule=None,
    catchup=False,
    tags=["can-bus", "pre-processamento"],
    params={
        "arquivo": Param("All_6.csv", type="string",
                         description="Nome do CSV dentro da pasta data/raw"),
        "limiar_correlacao": Param(0.95, type="number", minimum=0, maximum=1,
                                   description="Limiar de |correlação| (artigo: 0,95)"),
        "tamanho_janela": Param(33, type="integer", minimum=2,
                                description="Tamanho da janela em segundos (artigo: 33)"),
        "passo": Param(1, type="integer", minimum=1,
                       description="Passo entre janelas (não informado no artigo)"),
        "n_blocos": Param(4, type="integer", minimum=1, maximum=16,
                          description="Blocos processados em paralelo no janelamento"),
    },
)
def pipeline_can():

    @task
    def extrair(**context):
        t0 = time.perf_counter()
        nome = context["params"]["arquivo"]
        caminho = RAW / nome
        df = pd.read_csv(caminho)

        nao_numericas = df.select_dtypes(exclude="number").columns.tolist()
        if nao_numericas:
            raise ValueError(f"Colunas não numéricas: {nao_numericas}")

        print(f"Arquivo: {nome} | linhas: {len(df)} | colunas: {df.shape[1]} | "
              f"valores faltantes: {int(df.isna().sum().sum())}")
        return {"etapa": "extrair", "caminho": str(caminho),
                "segundos": time.perf_counter() - t0}

    @task
    def filtro_correlacao(entrada: dict, **context):
        t0 = time.perf_counter()
        params = context["params"]
        df = pd.read_csv(entrada["caminho"])
        df, removidas = remover_correlacionados(df, params["limiar_correlacao"])

        saida = pasta_temporaria(params["arquivo"]) / "02_sem_correlacionados.csv"
        df.to_csv(saida, index=False)
        print(f"Removidas por correlação ({len(removidas)}): {removidas}")
        print(f"Restam {df.shape[1]} colunas")
        return {"etapa": "filtro_correlacao", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def filtro_nao_influentes(entrada: dict, **context):
        t0 = time.perf_counter()
        df = pd.read_csv(entrada["caminho"])
        df, removidas = remover_nao_influentes(df)

        saida = pasta_temporaria(context["params"]["arquivo"]) / "03_filtrado.csv"
        df.to_csv(saida, index=False)
        print(f"Removidas por estarem vazias: {removidas['vazias']}")
        print(f"Removidas por serem constantes: {removidas['constantes']}")
        print(f"Restam {df.shape[1]} colunas: {df.columns.tolist()}")
        return {"etapa": "filtro_nao_influentes", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def normalizar(entrada: dict, **context):
        t0 = time.perf_counter()
        df = normalizar_min_max(pd.read_csv(entrada["caminho"]))

        saida = pasta_temporaria(context["params"]["arquivo"]) / "04_normalizado.csv"
        df.to_csv(saida, index=False)
        print(f"Normalizado: min = {df.min().min():.2f}, max = {df.max().max():.2f}")
        return {"etapa": "normalizar", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def planejar_blocos(entrada: dict, **context):
        """Divide os inícios das janelas em blocos para o processamento paralelo."""
        params = context["params"]
        n_linhas = len(pd.read_csv(entrada["caminho"]))
        tamanho, passo = params["tamanho_janela"], params["passo"]
        if n_linhas < tamanho:
            raise ValueError(f"O arquivo tem {n_linhas} linhas, menos que a janela de {tamanho}")

        inicios = np.arange(0, n_linhas - tamanho + 1, passo)
        partes = [p for p in np.array_split(inicios, params["n_blocos"]) if len(p)]
        print(f"{len(inicios)} janelas divididas em {len(partes)} blocos")
        return [{"caminho": entrada["caminho"], "bloco": i,
                 "primeiro": int(p[0]), "ultimo": int(p[-1])}
                for i, p in enumerate(partes)]

    @task
    def janelamento(bloco: dict, **context):
        t0 = time.perf_counter()
        params = context["params"]
        df = pd.read_csv(bloco["caminho"])
        inicios = range(bloco["primeiro"], bloco["ultimo"] + 1, params["passo"])
        janelas = gerar_janelas(df, inicios, params["tamanho_janela"])

        saida = pasta_temporaria(params["arquivo"]) / f"05_janelas_bloco_{bloco['bloco']:02d}.csv"
        janelas.to_csv(saida, index=False)
        print(f"Bloco {bloco['bloco']}: {len(janelas)} janelas")
        return {"etapa": f"janelamento_bloco_{bloco['bloco']:02d}", "bloco": bloco["bloco"],
                "caminho": str(saida), "segundos": time.perf_counter() - t0}

    @task
    def consolidar(blocos, **context):
        t0 = time.perf_counter()
        blocos = sorted(blocos, key=lambda b: b["bloco"])
        df = pd.concat([pd.read_csv(b["caminho"]) for b in blocos], ignore_index=True)
        df.insert(0, "janela_id", range(len(df)))

        PROCESSED.mkdir(parents=True, exist_ok=True)
        saida = PROCESSED / f"{Path(context['params']['arquivo']).stem}_processado.csv"
        df.to_csv(saida, index=False)
        print(f"CSV final: {saida} | {len(df)} janelas x {df.shape[1]} colunas")
        return {"etapa": "consolidar", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def relatorio_tempos(extr, corr, nao_inf, norm, blocos, consol, **context):
        blocos = list(blocos)
        etapas = [extr, corr, nao_inf, norm, *blocos, consol]
        tabela = pd.DataFrame([{"etapa": e["etapa"], "segundos": round(e["segundos"], 3)}
                               for e in etapas])

        soma_blocos = sum(b["segundos"] for b in blocos)
        maior_bloco = max(b["segundos"] for b in blocos)
        resumo = pd.DataFrame([
            {"etapa": "TOTAL (soma de todas as etapas)", "segundos": round(tabela["segundos"].sum(), 3)},
            {"etapa": "janelamento se fosse sequencial (soma dos blocos)", "segundos": round(soma_blocos, 3)},
            {"etapa": "janelamento em paralelo (bloco mais lento)", "segundos": round(maior_bloco, 3)},
        ])
        tabela = pd.concat([tabela, resumo], ignore_index=True)

        saida = PROCESSED / f"{Path(context['params']['arquivo']).stem}_tempos.csv"
        tabela.to_csv(saida, index=False)
        print(tabela.to_string(index=False))
        print(f"Relatório salvo em {saida}")

    # Ordem das etapas
    bruto = extrair()
    sem_corr = filtro_correlacao(bruto)
    filtrado = filtro_nao_influentes(sem_corr)
    norm = normalizar(filtrado)
    blocos = planejar_blocos(norm)
    janelas = janelamento.expand(bloco=blocos)
    final = consolidar(janelas)
    relatorio_tempos(bruto, sem_corr, filtrado, norm, janelas, final)


pipeline_can()
