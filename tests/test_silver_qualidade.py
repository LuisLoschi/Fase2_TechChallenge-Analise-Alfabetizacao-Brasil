"""Testes do gate de qualidade da camada Silver e do comportamento de fail-fast."""

import pytest

# Esquema explícito: o Spark não infere tipo de coluna inteiramente nula.
ESQUEMA = ("ano int, id_municipio string, serie string, rede string, "
           "taxa_alfabetizacao double, media_portugues double")
LINHAS_LIMPAS = [
    (2024, "3550308", "2", "3", 70.1, 780.0),
    (2024, "2927408", "2", "3", 55.4, 740.0),
]


def _config(silver):
    return {
        "dedup_keys": ["ano", "id_municipio", "serie", "rede"],
        "quality": {
            "min_rows": 2,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {
                "ano": 0.0, "id_municipio": 0.0, "rede": 0.0, "taxa_alfabetizacao": 0.0,
            },
            "nulos_aviso_pct": {"media_portugues": 60.0},
            "dominios": {"rede": silver.REDE_CODIGOS, "serie": ["2"]},
            "faixas": {
                "ano": silver.FAIXA_ANO,
                "taxa_alfabetizacao": silver.FAIXA_PERCENTUAL,
                "media_portugues": silver.FAIXA_SAEB,
            },
            "referencia": ["municipio"],
        },
    }


def _df(spark, linhas):
    return spark.createDataFrame(linhas, ESQUEMA)


def test_gate_aprova_dado_limpo(spark, silver, dims):
    verificacoes = silver.run_quality_gate(
        _df(spark, LINHAS_LIMPAS), "municipio_teste", _config(silver), dims
    )
    assert verificacoes
    assert all(v.aprovado for v in verificacoes)


def test_gate_falha_com_coluna_critica_totalmente_nula(spark, silver, dims):
    linhas = [(2024, "3550308", "2", "3", None, 780.0),
              (2024, "2927408", "2", "3", None, 740.0)]
    with pytest.raises(RuntimeError) as erro:
        silver.run_quality_gate(_df(spark, linhas), "municipio_teste", _config(silver), dims)
    assert "completude:taxa_alfabetizacao" in str(erro.value)


def test_gate_falha_com_municipio_orfao_da_dimensao(spark, silver, dims):
    linhas = LINHAS_LIMPAS + [(2024, "9999999", "2", "3", 61.0, 750.0)]
    with pytest.raises(RuntimeError) as erro:
        silver.run_quality_gate(_df(spark, linhas), "municipio_teste", _config(silver), dims)
    assert "integridade:municipio" in str(erro.value)


def test_gate_falha_com_rede_fora_do_dominio(spark, silver, dims):
    linhas = LINHAS_LIMPAS + [(2024, "3550308", "2", "9", 61.0, 750.0)]
    with pytest.raises(RuntimeError) as erro:
        silver.run_quality_gate(_df(spark, linhas), "municipio_teste", _config(silver), dims)
    assert "dominio:rede" in str(erro.value)


def test_gate_falha_com_taxa_fora_da_faixa(spark, silver, dims):
    linhas = LINHAS_LIMPAS + [(2024, "3550308", "2", "3", 150.0, 750.0)]
    with pytest.raises(RuntimeError) as erro:
        silver.run_quality_gate(_df(spark, linhas), "municipio_teste", _config(silver), dims)
    assert "faixa:taxa_alfabetizacao" in str(erro.value)


def test_gate_falha_com_volume_abaixo_do_minimo(spark, silver, dims):
    with pytest.raises(RuntimeError) as erro:
        silver.run_quality_gate(
            _df(spark, LINHAS_LIMPAS[:1]), "municipio_teste", _config(silver), dims
        )
    assert "volume_minimo" in str(erro.value)


def test_checagem_de_aviso_reprova_sem_interromper_o_job(spark, silver, dims):
    linhas = [(2024, "3550308", "2", "3", 70.1, None),
              (2024, "2927408", "2", "3", 55.4, None)]
    verificacoes = silver.run_quality_gate(
        _df(spark, linhas), "municipio_teste", _config(silver), dims
    )
    aviso = next(v for v in verificacoes if v.nome == "completude:media_portugues")
    assert aviso.severidade == silver.SEVERIDADE_AVISO
    assert not aviso.aprovado


def test_checar_duplicidade_mede_a_taxa_antes_da_deduplicacao(spark, silver):
    linhas = LINHAS_LIMPAS + [LINHAS_LIMPAS[0]]
    verificacao = silver.checar_duplicidade(_df(spark, linhas), "municipio_teste", _config(silver))
    assert verificacao.observado == pytest.approx(100 / 3, abs=1e-3)
    assert not verificacao.aprovado


def test_checar_duplicidade_aprova_chave_unica(spark, silver):
    verificacao = silver.checar_duplicidade(
        _df(spark, LINHAS_LIMPAS), "municipio_teste", _config(silver)
    )
    assert verificacao.observado == 0.0
    assert verificacao.aprovado


def test_integridade_de_uf_detecta_sigla_inexistente(spark, silver, dims):
    df = spark.createDataFrame([(2024, "SP"), (2024, "XX")], ["ano", "sigla_uf"])
    quality = {"referencia": ["uf"]}
    resultado = silver.checar_integridade_referencial(df, "uf_teste", quality, dims)[0]
    assert resultado.observado == 1.0
    assert not resultado.aprovado
