"""Testes do gate de qualidade da camada Gold."""

import pytest

COLUNAS_GOLD = [
    "ano", "id_municipio", "rede",
    "taxa_alfabetizacao_municipio", "media_portugues_municipio",
    "taxa_alfabetizacao_observada", "taxa_alfabetizacao_observada_ponderada",
    "proporcao_presenca", "proficiencia_media_ponderada",
    "meta_alfabetizacao_municipio", "meta_alfabetizacao_uf", "meta_alfabetizacao_brasil",
]

# Esquema explícito: o Spark não infere tipo de coluna inteiramente nula.
ESQUEMA_GOLD = ", ".join(
    f"{coluna} {'int' if coluna == 'ano' else 'string' if coluna in ('id_municipio', 'rede') else 'double'}"
    for coluna in COLUNAS_GOLD
)

LINHAS_GOLD = [
    (2024, "3550308", "3", 62.0, 780.0, 61.5, 62.0, 95.0, 780.0, 60.0, None, None),
    (2024, "3550308", "5", 61.0, 778.0, 60.4, 61.0, 94.0, 778.0, None, 64.0, 60.0),
    (2024, "3550308", "2", 58.0, 770.0, 57.7, 58.0, 93.0, 770.0, None, None, None),
    (2024, "3550308", "0", 65.0, 781.0, 64.6, 65.0, 96.0, 781.0, None, None, None),
]

ESQUEMA_ALUNO = ("ano int, id_municipio string, serie string, rede string, "
                 "presenca int, alfabetizado int, proficiencia double, peso_aluno double")

ALUNOS_COERENTES = [
    (2024, "3550308", "2", "3", 1, 1, 800.0, 2.0),
    (2024, "3550308", "2", "3", 1, 0, 700.0, 1.0),
    (2024, "3550308", "2", "3", 1, 1, 743.0, 1.0),
    (2024, "3550308", "2", "2", 0, 0, None, None),
]


@pytest.fixture(autouse=True)
def volume_minimo_de_teste(gold, monkeypatch):
    """A Gold real tem milhares de linhas; aqui o piso de volume é reduzido."""
    monkeypatch.setattr(gold, "GOLD_MIN_ROWS", 1)


def _tabelas(spark, linhas_gold=LINHAS_GOLD, alunos=ALUNOS_COERENTES):
    tabelas = {
        "avaliacao_alfabetizacao_municipio": spark.createDataFrame(
            [(l[0], l[1], l[2]) for l in linhas_gold], ["ano", "id_municipio", "rede"]
        )
    }
    if alunos is not None:
        tabelas["avaliacao_alfabetizacao_aluno"] = spark.createDataFrame(alunos, ESQUEMA_ALUNO)
    return tabelas


def test_gate_aprova_gold_consistente(spark, gold):
    gold_df = spark.createDataFrame(LINHAS_GOLD, ESQUEMA_GOLD)
    verificacoes = gold.validate_gold(gold_df, _tabelas(spark))
    assert all(v.aprovado for v in verificacoes)


def test_gate_falha_quando_a_taxa_recalculada_diverge_da_publicada(spark, gold):
    divergentes = [l[:6] + (l[6] + 20.0,) + l[7:] for l in LINHAS_GOLD]
    gold_df = spark.createDataFrame(divergentes, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, divergentes))
    assert "consistencia_taxa" in str(erro.value)


def test_gate_falha_quando_a_proficiencia_recalculada_diverge(spark, gold):
    divergentes = [l[:8] + (l[8] + 50.0,) + l[9:] for l in LINHAS_GOLD]
    gold_df = spark.createDataFrame(divergentes, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, divergentes))
    assert "consistencia_proficiencia" in str(erro.value)


def test_gate_falha_com_rede_fora_do_dominio(spark, gold):
    linhas = LINHAS_GOLD[:3] + [LINHAS_GOLD[3][:2] + ("9",) + LINHAS_GOLD[3][3:]]
    gold_df = spark.createDataFrame(linhas, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, linhas))
    assert "dominio:rede" in str(erro.value)


def test_gate_falha_quando_a_gold_ganha_linhas_em_relacao_a_avaliacao(spark, gold):
    gold_df = spark.createDataFrame(LINHAS_GOLD, ESQUEMA_GOLD)
    tabelas = _tabelas(spark, LINHAS_GOLD[:3])
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, tabelas)
    assert "cobertura_avaliacao_municipio" in str(erro.value)


def test_gate_falha_com_meta_municipal_em_rede_indevida(spark, gold):
    # Meta municipal preenchida numa linha de rede Estadual.
    linhas = [LINHAS_GOLD[0], LINHAS_GOLD[1],
              LINHAS_GOLD[2][:9] + (60.0,) + LINHAS_GOLD[2][10:],
              LINHAS_GOLD[3]]
    gold_df = spark.createDataFrame(linhas, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, linhas))
    assert "rede_da_meta:meta_alfabetizacao_municipio" in str(erro.value)


def test_gate_falha_quando_alfabetizado_contraria_o_corte_saeb(spark, gold):
    alunos = ALUNOS_COERENTES[:2] + [(2024, "3550308", "2", "3", 1, 0, 800.0, 1.0)]
    gold_df = spark.createDataFrame(LINHAS_GOLD, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, alunos=alunos))
    assert "microdado:alfabetizado_versus_corte_saeb" in str(erro.value)


def test_gate_falha_quando_aluno_ausente_tem_proficiencia(spark, gold):
    alunos = ALUNOS_COERENTES[:3] + [(2024, "3550308", "2", "2", 0, 0, 700.0, 1.5)]
    gold_df = spark.createDataFrame(LINHAS_GOLD, ESQUEMA_GOLD)
    with pytest.raises(RuntimeError) as erro:
        gold.validate_gold(gold_df, _tabelas(spark, alunos=alunos))
    assert "microdado:ausente_com_proficiencia" in str(erro.value)


def test_cobertura_baixa_de_microdado_apenas_avisa(spark, gold):
    # Metade das linhas sem métrica de aluno.
    linhas = [l[:6] + (None,) + l[7:] for l in LINHAS_GOLD[:2]] + LINHAS_GOLD[2:]
    gold_df = spark.createDataFrame(linhas, ESQUEMA_GOLD)
    verificacoes = gold.validate_gold(gold_df, _tabelas(spark, linhas))
    cobertura = next(v for v in verificacoes if v.nome == "cobertura_microdado")
    assert cobertura.severidade == gold.SEVERIDADE_AVISO
    assert not cobertura.aprovado


def test_consistencia_e_ignorada_sem_metricas_de_aluno(spark, gold):
    indice = COLUNAS_GOLD.index("taxa_alfabetizacao_observada_ponderada")
    campos = ESQUEMA_GOLD.split(", ")
    esquema = ", ".join(campos[:indice] + campos[indice + 1:])
    linhas = [l[:indice] + l[indice + 1:] for l in LINHAS_GOLD]
    gold_df = spark.createDataFrame(linhas, esquema)
    verificacoes = gold.validate_gold(gold_df, _tabelas(spark, alunos=None))
    assert not any(v.nome.startswith("consistencia_") for v in verificacoes)
    assert all(v.aprovado for v in verificacoes)
