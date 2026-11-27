import numpy as np
import pandas as pd
import pytest

from can_pipeline import transformacoes as t


def test_remove_correlacionados():
    df = pd.DataFrame({"a": [1, 2, 3, 4], "b": [2, 4, 6, 8.1], "c": [4, 1, 3, 2]})
    resultado, removidas = t.remover_correlacionados(df, 0.95)
    assert removidas == ["b"]
    assert list(resultado.columns) == ["a", "c"]


def test_remove_vazias_e_constantes():
    df = pd.DataFrame({"a": [1, 2, 3], "vazia": [np.nan] * 3, "zero": [0, 0, 0], "cinco": [5, 5, 5]})
    resultado, removidas = t.remover_nao_influentes(df)
    assert removidas == {"vazias": ["vazia"], "constantes": ["zero", "cinco"]}
    assert list(resultado.columns) == ["a"]


def test_constante_decimal_e_removida():
    # -10.2 repetido tem desvio padrão ~1e-15 (erro de ponto flutuante), não 0
    df = pd.DataFrame({"a": range(2296), "acel": [-10.2] * 2296})
    assert df["acel"].std() != 0
    resultado, removidas = t.remover_nao_influentes(df)
    assert removidas["constantes"] == ["acel"]


def test_saida_final_sem_nan():
    df = pd.DataFrame({"a": range(50), "b": [3.3] * 50, "c": [x % 7 for x in range(50)]})
    df, _ = t.remover_nao_influentes(df)
    norm = t.normalizar_min_max(df)
    assert not norm.isna().any().any()


def test_normalizacao_entre_zero_e_um():
    df = pd.DataFrame({"a": [10, 20, 30], "b": [-1, 0, 1]})
    norm = t.normalizar_min_max(df)
    assert norm.min().min() == 0 and norm.max().max() == 1
    assert norm["a"].tolist() == [0, 0.5, 1]


def test_blocos_cobrem_todas_as_janelas():
    blocos = t.planejar_blocos(n_linhas=100, tamanho=33, passo=1, n_blocos=4)
    inicios = [i for p, u in blocos for i in range(p, u + 1)]
    assert inicios == list(range(0, 68))


def test_janela_tem_valores_corretos():
    df = pd.DataFrame({"x": range(40), "y": range(100, 140)})
    janelas = t.gerar_janelas(df, primeiro=0, ultimo=7, tamanho=33, passo=1)
    assert len(janelas) == 8
    assert janelas.shape[1] == 1 + 2 * 33
    assert janelas.loc[2, "x_t00"] == 2 and janelas.loc[2, "y_t32"] == 134


def test_arquivo_menor_que_janela():
    with pytest.raises(ValueError):
        t.planejar_blocos(n_linhas=10, tamanho=33, passo=1, n_blocos=4)
