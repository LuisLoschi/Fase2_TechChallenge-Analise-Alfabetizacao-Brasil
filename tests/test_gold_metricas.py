"""Testes das regras de cálculo da camada Gold: agregação de aluno, meta do ano e flags."""

import pytest

# Esquema explícito: o Spark não infere tipo de coluna inteiramente nula.
ESQUEMA_ALUNO = ("ano int, id_municipio string, serie string, rede string, "
                 "presenca int, alfabetizado int, proficiencia double, peso_aluno double")

# Um município e um ano, com um aluno ausente na rede 3.
ALUNOS = [
    (2024, "3550308", "2", "2", 1, 1, 800.0, 2.0),
    (2024, "3550308", "2", "2", 1, 0, 700.0, 1.0),
    (2024, "3550308", "2", "3", 1, 1, 760.0, 1.0),
    (2024, "3550308", "2", "3", 0, 0, None, None),
    (2024, "3550308", "2", "4", 1, 1, 900.0, 4.0),
]


@pytest.fixture()
def metricas(spark, gold):
    df = gold.aggregate_student_metrics(spark.createDataFrame(ALUNOS, ESQUEMA_ALUNO))
    return {linha["rede"]: linha.asDict() for linha in df.collect()}


def test_rede_publica_e_a_soma_de_estadual_e_municipal(metricas):
    publica, estadual, municipal = metricas["5"], metricas["2"], metricas["3"]
    assert publica["alunos_total"] == estadual["alunos_total"] + municipal["alunos_total"]
    assert publica["alunos_presentes"] == estadual["alunos_presentes"] + municipal["alunos_presentes"]
    assert publica["alunos_alfabetizados"] == (
        estadual["alunos_alfabetizados"] + municipal["alunos_alfabetizados"]
    )
    # A rede Privada (4) fica de fora da rede Pública.
    assert publica["alunos_total"] == 4


def test_rede_total_agrega_todas_as_redes(metricas):
    total = metricas["0"]
    assert total["alunos_total"] == 5
    assert total["alunos_presentes"] == 4
    assert total["alunos_alfabetizados"] == 3


def test_proporcao_presenca_e_taxa_observada(metricas):
    municipal = metricas["3"]
    assert municipal["proporcao_presenca"] == pytest.approx(50.0)
    # Denominador da taxa observada: só os presentes.
    assert municipal["taxa_alfabetizacao_observada"] == pytest.approx(100.0)
    assert metricas["2"]["taxa_alfabetizacao_observada"] == pytest.approx(50.0)
    assert metricas["0"]["taxa_alfabetizacao_observada"] == pytest.approx(75.0)


def test_proficiencia_media_ponderada_ignora_o_peso_do_ausente(metricas):
    # (800*2 + 700*1 + 760*1) / (2 + 1 + 1) — o ausente não entra no denominador.
    assert metricas["5"]["proficiencia_media_ponderada"] == pytest.approx(765.0)
    assert metricas["3"]["proficiencia_media_ponderada"] == pytest.approx(760.0)
    assert metricas["2"]["proficiencia_media_ponderada"] == pytest.approx(766.67)


def test_taxa_ponderada_usa_o_peso_amostral(metricas):
    # (2*1 + 1*0 + 1*1) / 4
    assert metricas["5"]["taxa_alfabetizacao_observada_ponderada"] == pytest.approx(75.0)
    assert metricas["2"]["taxa_alfabetizacao_observada_ponderada"] == pytest.approx(66.67)
    assert metricas["0"]["taxa_alfabetizacao_observada_ponderada"] == pytest.approx(87.5)


def test_taxa_observada_e_nula_quando_nao_ha_presentes(spark, gold):
    ausentes = [(2024, "2927408", "2", "3", 0, 0, None, None)]
    linha = gold.aggregate_student_metrics(
        spark.createDataFrame(ausentes, ESQUEMA_ALUNO)
    ).where("rede = '3'").collect()[0]
    assert linha["alunos_presentes"] == 0
    assert linha["proporcao_presenca"] == pytest.approx(0.0)
    assert linha["taxa_alfabetizacao_observada"] is None
    assert linha["taxa_alfabetizacao_observada_ponderada"] is None
    assert linha["proficiencia_media_ponderada"] is None


def test_meta_do_ano_escolhe_a_coluna_do_ano_da_linha(spark, gold):
    df = spark.createDataFrame(
        [(2023, 59.9, 63.8), (2024, 59.9, 63.8), (2025, 59.9, 63.8)],
        ["ano", "meta_alfabetizacao_2024", "meta_alfabetizacao_2025"],
    )
    metas = {
        linha["ano"]: linha["meta"]
        for linha in df.select("ano", gold.meta_do_ano(df).alias("meta")).collect()
    }
    assert metas[2024] == pytest.approx(59.9)
    assert metas[2025] == pytest.approx(63.8)
    assert metas[2023] is None  # não existe coluna meta_alfabetizacao_2023


def test_add_goal_flag_cobre_os_quatro_estados(spark, gold):
    df = spark.createDataFrame(
        [(70.0, 60.0), (55.0, 60.0), (60.0, 60.0), (80.0, None), (None, 60.0), (None, None)],
        ["taxa", "meta"],
    )
    flags = [linha["flag"] for linha in
             gold.add_goal_flag(df, "flag", "taxa", "meta").collect()]
    assert flags == ["Atingida", "Abaixo", "Atingida", "Sem meta", "Sem dado", "Sem meta"]


def test_add_goal_flag_nao_cria_coluna_sem_as_dependencias(spark, gold):
    df = spark.createDataFrame([(70.0,)], ["taxa"])
    assert "flag" not in gold.add_goal_flag(df, "flag", "taxa", "meta").columns
