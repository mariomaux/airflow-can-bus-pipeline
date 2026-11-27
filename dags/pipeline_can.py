"""
Pipeline de pré-processamento do dataset "This Car is Mine!" (CAN-bus).

Requisitos extraídos de: Park & Kim (2019), "This Car is Mine!: Automobile
Theft Countermeasure Leveraging Driver Identification with Generative
Adversarial Networks", arXiv:1911.09870.

As transformações ficam no módulo can_pipeline.transformacoes (pasta src/),
o mesmo usado pela execução local com uv. Este DAG só orquestra: define a
ordem das etapas, paraleliza o janelamento e mede o tempo de cada etapa.

Etapas:
  1. extrair               -> lê e valida o CSV escolhido
  2. filtro_correlacao     -> remove um atributo de cada par com |correlação| > 0,95
  3. filtro_nao_influentes -> remove atributos vazios ou constantes
  4. normalizar            -> min-max por atributo, intervalo [0, 1]
  5. planejar_blocos       -> divide as janelas em blocos
  6. janelamento           -> janelas de 33 s, um bloco por tarefa, em paralelo
  7. consolidar            -> junta os blocos e grava o CSV final
  8. relatorio_tempos      -> grava o tempo de processamento de cada etapa
"""
import time
from pathlib import Path

import pandas as pd
from airflow.sdk import Param, dag, task

from can_pipeline import transformacoes as t

BASE = Path("/opt/airflow/data")
RAW = BASE / "raw"
TMP = BASE / "tmp"
PROCESSED = BASE / "processed"


def pasta_temporaria(nome_arquivo: str) -> Path:
    pasta = TMP / Path(nome_arquivo).stem
    pasta.mkdir(parents=True, exist_ok=True)
    return pasta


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
        t.validar(df)
        print(f"Arquivo: {nome} | linhas: {len(df)} | colunas: {df.shape[1]} | "
              f"valores faltantes: {int(df.isna().sum().sum())}")
        return {"etapa": "extrair", "caminho": str(caminho),
                "segundos": time.perf_counter() - t0}

    @task
    def filtro_correlacao(entrada: dict, **context):
        t0 = time.perf_counter()
        params = context["params"]
        df, removidas = t.remover_correlacionados(pd.read_csv(entrada["caminho"]),
                                                  params["limiar_correlacao"])
        saida = pasta_temporaria(params["arquivo"]) / "02_sem_correlacionados.csv"
        df.to_csv(saida, index=False)
        print(f"Removidas por correlação ({len(removidas)}): {removidas}")
        print(f"Restam {df.shape[1]} colunas")
        return {"etapa": "filtro_correlacao", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def filtro_nao_influentes(entrada: dict, **context):
        t0 = time.perf_counter()
        df, removidas = t.remover_nao_influentes(pd.read_csv(entrada["caminho"]))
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
        df = t.normalizar_min_max(pd.read_csv(entrada["caminho"]))
        saida = pasta_temporaria(context["params"]["arquivo"]) / "04_normalizado.csv"
        df.to_csv(saida, index=False)
        print(f"Normalizado: min = {df.min().min():.2f}, max = {df.max().max():.2f}")
        return {"etapa": "normalizar", "caminho": str(saida),
                "segundos": time.perf_counter() - t0}

    @task
    def planejar_blocos(entrada: dict, **context):
        params = context["params"]
        n_linhas = len(pd.read_csv(entrada["caminho"]))
        blocos = t.planejar_blocos(n_linhas, params["tamanho_janela"],
                                   params["passo"], params["n_blocos"])
        print(f"Janelas divididas em {len(blocos)} blocos: {blocos}")
        return [{"caminho": entrada["caminho"], "bloco": i, "primeiro": p, "ultimo": u}
                for i, (p, u) in enumerate(blocos)]

    @task
    def janelamento(bloco: dict, **context):
        t0 = time.perf_counter()
        params = context["params"]
        janelas = t.gerar_janelas(pd.read_csv(bloco["caminho"]), bloco["primeiro"],
                                  bloco["ultimo"], params["tamanho_janela"], params["passo"])
        saida = pasta_temporaria(params["arquivo"]) / f"05_janelas_bloco_{bloco['bloco']:02d}.csv"
        janelas.to_csv(saida, index=False)
        print(f"Bloco {bloco['bloco']}: {len(janelas)} janelas")
        return {"etapa": f"janelamento_bloco_{bloco['bloco']:02d}", "bloco": bloco["bloco"],
                "caminho": str(saida), "segundos": time.perf_counter() - t0}

    @task
    def consolidar(blocos, **context):
        t0 = time.perf_counter()
        blocos = sorted(blocos, key=lambda b: b["bloco"])
        df = t.consolidar_janelas([pd.read_csv(b["caminho"]) for b in blocos])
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

    bruto = extrair()
    sem_corr = filtro_correlacao(bruto)
    filtrado = filtro_nao_influentes(sem_corr)
    norm = normalizar(filtrado)
    blocos = planejar_blocos(norm)
    janelas = janelamento.expand(bloco=blocos)
    final = consolidar(janelas)
    relatorio_tempos(bruto, sem_corr, filtrado, norm, janelas, final)


pipeline_can()
