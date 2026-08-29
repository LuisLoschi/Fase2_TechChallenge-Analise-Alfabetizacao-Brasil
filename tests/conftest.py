"""Fixtures compartilhadas: sessão Spark local e carga dos scripts Glue.

Os scripts de ETL têm hífen no nome e não são importáveis por `import`; são
carregados por caminho, o que só funciona porque o bootstrap do Glue está
restrito ao bloco `__main__` de cada script.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]


def _carregar_modulo(nome: str, caminho: Path):
    spec = importlib.util.spec_from_file_location(nome, caminho)
    modulo = importlib.util.module_from_spec(spec)
    sys.modules[nome] = modulo
    spec.loader.exec_module(modulo)
    return modulo


@pytest.fixture(scope="session")
def spark():
    """Sessão Spark local com paralelismo mínimo, para a suíte rodar rápido."""
    from pyspark.sql import SparkSession

    sessao = (
        SparkSession.builder
        .master("local[1]")
        .appName("testes-alfabetizacao")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    yield sessao
    sessao.stop()


@pytest.fixture(scope="session")
def silver():
    return _carregar_modulo("etl_silver", RAIZ / "src" / "silver" / "etl-silver.py")


@pytest.fixture(scope="session")
def gold():
    return _carregar_modulo("etl_gold", RAIZ / "src" / "gold" / "etl-gold.py")


@pytest.fixture()
def dims(spark):
    """Dimensões mínimas usadas pelas checagens de integridade referencial."""
    uf = spark.createDataFrame(
        [("SP", "São Paulo", "Sudeste"), ("BA", "Bahia", "Nordeste")],
        ["sigla_uf", "nome_uf", "nome_regiao"],
    )
    municipio = spark.createDataFrame(
        [
            ("3550308", "São Paulo", "SP", "São Paulo", "Sudeste"),
            ("2927408", "Salvador", "BA", "Bahia", "Nordeste"),
        ],
        ["id_municipio", "nome_municipio", "sigla_uf", "nome_uf", "nome_regiao"],
    )
    return {"uf": uf, "municipio": municipio}
