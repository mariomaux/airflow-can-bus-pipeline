"""
Execução local do pipeline, sem Airflow.

Uso:
    uv run pipeline-can --arquivo All_6.csv

O janelamento roda em paralelo com processos (ProcessPoolExecutor), e o tempo
de cada etapa é impresso e salvo em data/processed/<arquivo>_tempos_local.csv.
"""
import argparse
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

from can_pipeline import transformacoes as t


def _janelar(args):
    df, primeiro, ultimo, tamanho, passo = args
    inicio = time.perf_counter()
    janelas = t.gerar_janelas(df, primeiro, ultimo, tamanho, passo)
    return janelas, time.perf_counter() - inicio


def executar(arquivo: str, pasta_dados: Path, limiar: float = 0.95, tamanho: int = 33,
             passo: int = 1, n_blocos: int = 4) -> pd.DataFrame:
    tempos = []

    def medir(etapa, funcao, *args):
        inicio = time.perf_counter()
        resultado = funcao(*args)
        tempos.append({"etapa": etapa, "segundos": time.perf_counter() - inicio})
        return resultado

    df = medir("extrair", pd.read_csv, pasta_dados / "raw" / arquivo)
    t.validar(df)
    print(f"Arquivo: {arquivo} | linhas: {len(df)} | colunas: {df.shape[1]}")

    df, removidas = medir("filtro_correlacao", t.remover_correlacionados, df, limiar)
    print(f"Removidas por correlação ({len(removidas)}): {removidas}")

    df, removidas = medir("filtro_nao_influentes", t.remover_nao_influentes, df)
    print(f"Removidas por estarem vazias: {removidas['vazias']}")
    print(f"Removidas por serem constantes: {removidas['constantes']}")
    print(f"Restam {df.shape[1]} atributos")

    df = medir("normalizar", t.normalizar_min_max, df)

    blocos = t.planejar_blocos(len(df), tamanho, passo, n_blocos)
    inicio = time.perf_counter()
    with ProcessPoolExecutor(max_workers=len(blocos)) as executor:
        resultados = list(executor.map(
            _janelar, [(df, p, u, tamanho, passo) for p, u in blocos]))
    tempo_paralelo = time.perf_counter() - inicio
    for i, (_, segundos) in enumerate(resultados):
        tempos.append({"etapa": f"janelamento_bloco_{i:02d}", "segundos": segundos})

    final = medir("consolidar", t.consolidar_janelas, [j for j, _ in resultados])

    saida = pasta_dados / "processed"
    saida.mkdir(parents=True, exist_ok=True)
    nome = Path(arquivo).stem
    medir("salvar_csv", lambda: final.to_csv(saida / f"{nome}_processado_local.csv", index=False))
    print(f"CSV final: {len(final)} janelas x {final.shape[1]} colunas")

    tabela = pd.DataFrame(tempos)
    soma_blocos = sum(s for _, s in resultados)
    tabela = pd.concat([tabela, pd.DataFrame([
        {"etapa": "janelamento se fosse sequencial (soma dos blocos)", "segundos": soma_blocos},
        {"etapa": "janelamento em paralelo (tempo real, com processos)", "segundos": tempo_paralelo},
    ])], ignore_index=True)
    tabela["segundos"] = tabela["segundos"].round(3)
    tabela.to_csv(saida / f"{nome}_tempos_local.csv", index=False)
    print(tabela.to_string(index=False))
    return final


def main():
    parser = argparse.ArgumentParser(description="Pré-processamento CAN-bus (sem Airflow)")
    parser.add_argument("--arquivo", default="All_6.csv", help="CSV dentro de data/raw")
    parser.add_argument("--dados", default="data", help="pasta com raw/ e processed/")
    parser.add_argument("--limiar", type=float, default=0.95)
    parser.add_argument("--tamanho-janela", type=int, default=33)
    parser.add_argument("--passo", type=int, default=1)
    parser.add_argument("--n-blocos", type=int, default=4)
    a = parser.parse_args()
    executar(a.arquivo, Path(a.dados), a.limiar, a.tamanho_janela, a.passo, a.n_blocos)


if __name__ == "__main__":
    main()
