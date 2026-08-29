"""Testes das transformações puras da camada Silver."""

from pyspark.sql.types import DoubleType, IntegerType, StringType


def test_standardize_column_names_normaliza_acento_caixa_e_espaco(spark, silver):
    df = spark.createDataFrame(
        [("2024", "70.1", "3550308", "2024-01-01")],
        ["Ano", "Média Português", "ID  Município", "_INGESTION_DATE"],
    )
    assert silver.standardize_column_names(df).columns == [
        "ano", "media_portugues", "id_municipio", "_ingestion_date",
    ]


def test_empty_strings_to_null_preserva_colunas_tecnicas(spark, silver):
    df = spark.createDataFrame([("  ", " SP ", "")], ["rede", "sigla_uf", "_lote"])
    linha = silver.empty_strings_to_null(df).collect()[0]
    assert linha["rede"] is None
    assert linha["sigla_uf"] == "SP"
    assert linha["_lote"] == ""


def test_cast_columns_aplica_contrato_e_mantem_id_como_texto(spark, silver):
    df = spark.createDataFrame(
        [("2024", "0350030", "70.1", "60.0", "12.5")],
        ["ano", "id_municipio", "taxa_alfabetizacao",
         "meta_alfabetizacao_2024", "proporcao_aluno_nivel_0"],
    )
    config = {
        "integer_cols": ["ano"],
        "double_cols": ["taxa_alfabetizacao"],
        "string_cols": ["id_municipio"],
    }
    tipado = silver.cast_columns(df, config)
    tipos = dict(tipado.dtypes)
    assert isinstance(tipado.schema["ano"].dataType, IntegerType)
    assert isinstance(tipado.schema["taxa_alfabetizacao"].dataType, DoubleType)
    assert isinstance(tipado.schema["id_municipio"].dataType, StringType)
    assert tipos["meta_alfabetizacao_2024"] == "double"
    assert tipos["proporcao_aluno_nivel_0"] == "double"
    # O zero à esquerda do código IBGE não pode ser perdido pela tipagem.
    assert tipado.collect()[0]["id_municipio"] == "0350030"


def test_add_domain_labels_decodifica_codigo_e_preserva_texto(spark, silver):
    df = spark.createDataFrame(
        [("3", "2"), ("Pública", "2")],
        ["rede", "serie"],
    )
    linhas = silver.add_domain_labels(df).collect()
    assert linhas[0]["rede_nome"] == "Municipal"
    assert linhas[0]["serie_nome"] == "2º ano do Ensino Fundamental"
    # Metas chegam com `rede` textual: o coalesce preserva o valor original.
    assert linhas[1]["rede_nome"] == "Pública"


def test_deduplicate_remove_apenas_repeticoes_da_chave(spark, silver):
    df = spark.createDataFrame(
        [(2024, "3550308", "2", "3", 70.1),
         (2024, "3550308", "2", "3", 70.1),
         (2024, "3550308", "2", "5", 68.0)],
        ["ano", "id_municipio", "serie", "rede", "taxa_alfabetizacao"],
    )
    resultado = silver.deduplicate(df, ["ano", "id_municipio", "serie", "rede"], "teste")
    assert resultado.count() == 2


def test_deduplicate_sem_chave_valida_mantem_o_dataframe(spark, silver):
    df = spark.createDataFrame([(1,), (1,)], ["valor"])
    assert silver.deduplicate(df, ["inexistente"], "teste").count() == 2
