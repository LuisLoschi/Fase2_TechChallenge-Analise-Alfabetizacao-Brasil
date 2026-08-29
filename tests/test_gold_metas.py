"""Testes do cruzamento entre taxa e meta na Gold.

A meta municipal é pactuada para a rede Municipal e as de UF e Brasil para a
rede Pública: o cruzamento precisa respeitar a rede da linha.
"""

import pytest

COLUNAS_MUNICIPIO = [
    "ano", "id_municipio", "nome_municipio", "sigla_uf", "nome_uf", "nome_regiao",
    "serie", "serie_nome", "rede", "rede_nome", "taxa_alfabetizacao", "media_portugues",
]


def _linha_municipio(rede, rede_nome, taxa):
    return (2024, "3550308", "São Paulo", "SP", "São Paulo", "Sudeste",
            "2", "2º ano do Ensino Fundamental", rede, rede_nome, taxa, 780.0)


@pytest.fixture()
def tabelas(spark):
    """Silver mínima com o mesmo município nas redes 0, 2, 3 e 5."""
    municipio = spark.createDataFrame([
        _linha_municipio("0", "Total (Federal, Estadual, Municipal e Privada)", 65.0),
        _linha_municipio("2", "Estadual", 58.0),
        _linha_municipio("3", "Municipal", 62.0),
        _linha_municipio("5", "Pública (Estadual e Municipal)", 61.0),
    ], COLUNAS_MUNICIPIO)

    uf = spark.createDataFrame([
        (2024, "SP", "2", "0", 66.0, 781.0),
        (2024, "SP", "2", "2", 59.0, 770.0),
        (2024, "SP", "2", "3", 63.5, 779.0),
        (2024, "SP", "2", "5", 63.0, 778.0),
    ], ["ano", "sigla_uf", "serie", "rede", "taxa_alfabetizacao", "media_portugues"])

    meta_municipio = spark.createDataFrame([
        (2024, "3550308", "Municipal", 60.0, 95.0),
    ], ["ano", "id_municipio", "rede", "meta_alfabetizacao_2024", "percentual_participacao"])

    meta_uf = spark.createDataFrame([
        (2024, "SP", "Pública", 64.0, 90.0),
    ], ["ano", "sigla_uf", "rede", "meta_alfabetizacao_2024", "percentual_participacao"])

    meta_brasil = spark.createDataFrame([
        (2024, "Pública", 59.0, 60.0, 88.0),
    ], ["ano", "rede", "taxa_alfabetizacao", "meta_alfabetizacao_2024", "percentual_participacao"])

    return {
        "avaliacao_alfabetizacao_municipio": municipio,
        "avaliacao_alfabetizacao_uf": uf,
        "avaliacao_alfabetizacao_meta_alfabetizacao_municipio": meta_municipio,
        "avaliacao_alfabetizacao_meta_alfabetizacao_uf": meta_uf,
        "avaliacao_alfabetizacao_meta_alfabetizacao_brasil": meta_brasil,
    }


@pytest.fixture()
def por_rede(gold, tabelas):
    return {linha["rede"]: linha.asDict()
            for linha in gold.unify_gold_table(tabelas).collect()}


def test_os_joins_de_meta_nao_alteram_a_contagem_de_linhas(gold, tabelas):
    base = tabelas["avaliacao_alfabetizacao_municipio"].count()
    assert gold.unify_gold_table(tabelas).count() == base


def test_meta_municipal_pousa_somente_na_rede_municipal(por_rede):
    assert por_rede["3"]["meta_alfabetizacao_municipio"] == pytest.approx(60.0)
    assert por_rede["3"]["percentual_participacao_municipio"] == pytest.approx(95.0)
    for rede in ("0", "2", "5"):
        assert por_rede[rede]["meta_alfabetizacao_municipio"] is None
        assert por_rede[rede]["percentual_participacao_municipio"] is None


def test_metas_de_uf_e_brasil_pousam_somente_na_rede_publica(por_rede):
    assert por_rede["5"]["meta_alfabetizacao_uf"] == pytest.approx(64.0)
    assert por_rede["5"]["meta_alfabetizacao_brasil"] == pytest.approx(60.0)
    assert por_rede["5"]["taxa_alfabetizacao_brasil_oficial"] == pytest.approx(59.0)
    for rede in ("0", "2", "3"):
        assert por_rede[rede]["meta_alfabetizacao_uf"] is None
        assert por_rede[rede]["meta_alfabetizacao_brasil"] is None


def test_flags_de_meta_ficam_sem_meta_nas_demais_redes(por_rede):
    assert por_rede["3"]["meta_atingida_municipio"] == "Atingida"
    assert all(por_rede[r]["meta_atingida_municipio"] == "Sem meta" for r in ("0", "2", "5"))

    assert por_rede["5"]["meta_atingida_uf"] == "Abaixo"
    assert all(por_rede[r]["meta_atingida_uf"] == "Sem meta" for r in ("0", "2", "3"))

    assert por_rede["5"]["meta_atingida_brasil"] == "Abaixo"
    assert all(por_rede[r]["meta_atingida_brasil"] == "Sem meta" for r in ("0", "2", "3"))


def test_indicadores_de_uf_e_brasil_seguem_a_rede_da_linha(por_rede):
    assert por_rede["3"]["taxa_alfabetizacao_uf"] == pytest.approx(63.5)
    assert por_rede["5"]["taxa_alfabetizacao_uf"] == pytest.approx(63.0)


def test_normalizar_rede_converte_texto_para_codigo(spark, gold):
    df = spark.createDataFrame(
        [("Municipal",), ("PÚBLICA",), ("  pública ",), ("Total",), ("Estadual",),
         ("Federal",), ("Privada",), ("5",), ("Consórcio",)],
        ["rede"],
    )
    codigos = [linha["rede"] for linha in gold.normalizar_rede(df, "teste").collect()]
    assert codigos == ["3", "5", "5", "0", "2", "1", "4", "5", None]


def test_meta_com_rede_desconhecida_nao_cruza_com_a_avaliacao(spark, gold, tabelas):
    tabelas = dict(tabelas)
    tabelas["avaliacao_alfabetizacao_meta_alfabetizacao_municipio"] = spark.createDataFrame(
        [(2024, "3550308", "Consórcio Intermunicipal", 60.0, 95.0)],
        ["ano", "id_municipio", "rede", "meta_alfabetizacao_2024", "percentual_participacao"],
    )
    resultado = gold.unify_gold_table(tabelas)
    assert resultado.count() == 4
    assert resultado.where("meta_alfabetizacao_municipio IS NOT NULL").count() == 0


def test_join_validado_recusa_lado_direito_com_chave_duplicada(spark, gold):
    base = spark.createDataFrame([(2024, "3550308")], ["ano", "id_municipio"])
    direita = spark.createDataFrame(
        [(2024, "3550308", 60.0), (2024, "3550308", 70.0)],
        ["ano", "id_municipio", "meta"],
    )
    with pytest.raises(RuntimeError, match="multiplicaria"):
        gold.join_validado(base, direita, ["ano", "id_municipio"], "meta_teste")
