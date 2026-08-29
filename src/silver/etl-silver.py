"""ETL da camada Silver — Avaliação de Alfabetização (INEP).

Consome as entidades da Bronze, aplica padronização, tipagem, decodificação de
domínios, deduplicação e enriquecimento dimensional, e grava em Parquet
particionado por `ano` em s3://<BUCKET_NAME>/silver/<entidade>/. A Silver não
calcula indicadores nem agregações de negócio — isso pertence à Gold.

Antes de gravar cada entidade, um gate de qualidade avalia completude, volume,
unicidade, domínio, faixa e integridade referencial; checagem de severidade ERROR
interrompe o job.
"""

import sys
import logging
import unicodedata
from typing import NamedTuple
from itertools import chain
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import IntegerType, DoubleType, StringType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger(__name__)

# Preenchidos por bootstrap_glue(); a importação do módulo não toca o Glue.
spark = None
job = None
BUCKET = None
BRONZE_PATH = None
SILVER_PATH = None
SUPPORT_PATH = None


def bootstrap_glue() -> None:
    """Resolve os argumentos do job, inicializa o contexto Glue/Spark e os caminhos do S3."""
    global spark, job, BUCKET, BRONZE_PATH, SILVER_PATH, SUPPORT_PATH

    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, [
        'JOB_NAME',
        'BUCKET_NAME'
    ])

    BUCKET = args['BUCKET_NAME']
    BRONZE_PATH = f"s3://{BUCKET}/bronze/%s"
    SILVER_PATH = f"s3://{BUCKET}/silver/%s"
    # Bases de apoio (diretórios de UF e município), no mesmo prefixo dos arquivos de origem
    SUPPORT_PATH = f"s3://{BUCKET}/arquivos/%s"

    spark_context = SparkContext()
    glue_context = GlueContext(spark_context)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args['JOB_NAME'], args)

    # Sobrescreve apenas as partições presentes em cada execução, preservando as demais.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sparkContext.setLogLevel("WARN")


# Domínios do INEP. Nas tabelas de meta, `rede` chega como texto e é preservada
# aqui; a conversão texto -> código acontece na Gold, onde metas e avaliação se
# cruzam.
REDE_MAP = {
    "0": "Total (Federal, Estadual, Municipal e Privada)",
    "1": "Federal",
    "2": "Estadual",
    "3": "Municipal",
    "4": "Privada",
    "5": "Pública (Estadual e Municipal)",
    "6": "Pública (Federal, Estadual e Municipal)",
}

SERIE_MAP = {
    "2": "2º ano do Ensino Fundamental",
}

REDE_CODIGOS = list(REDE_MAP.keys())
REDE_TEXTOS = ["Total", "Federal", "Estadual", "Municipal", "Privada", "Pública"]

# Observado nas fontes: 578 a 905 pontos. A folga é proposital — a faixa captura
# erro de escala/unidade, não outlier legítimo.
FAIXA_SAEB = (400.0, 1200.0)
# Ano de referência da linha, nunca o ano da meta; captura erro de parse.
FAIXA_ANO = (2019, 2035)
FAIXA_PERCENTUAL = (0.0, 100.0)


# ---------------------------------------------------------------------------
# Contrato de transformação por entidade: tipos, chave de deduplicação (grão),
# dimensão de enriquecimento e limiares de qualidade. Colunas
# `proporcao_aluno_nivel_*` e `meta_alfabetizacao_*` viram double em qualquer
# entidade.
#
# Bloco `quality` (limiares calibrados contra os CSVs de origem):
#   min_rows / max_dup_pct / nulos_erro_pct / dominios / faixas -> ERROR
#   nulos_aviso_pct / nulos_aviso_prefixo -> WARN
#   *_prefixo aplica a regra a todas as colunas com o prefixo
#   referencia: dimensões contra as quais checar integridade referencial
# ---------------------------------------------------------------------------
ENTITIES = {
    "avaliacao_alfabetizacao_uf": {
        "integer_cols": ["ano"],
        "double_cols": ["taxa_alfabetizacao", "media_portugues"],
        "string_cols": ["sigla_uf", "serie", "rede"],
        "dedup_keys": ["ano", "sigla_uf", "serie", "rede"],
        "enrich": "uf",
        "critical_cols": ["ano", "sigla_uf", "taxa_alfabetizacao", "media_portugues"],
        "coalesce": 1,
        "quality": {
            "min_rows": 50,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {
                "ano": 0.0, "sigla_uf": 0.0, "serie": 0.0, "rede": 0.0,
                "taxa_alfabetizacao": 0.0, "media_portugues": 0.0,
            },
            "nulos_aviso_prefixo": {"proporcao_aluno_nivel_": 60.0},
            "dominios": {"rede": REDE_CODIGOS, "serie": list(SERIE_MAP.keys())},
            "faixas": {
                "ano": FAIXA_ANO,
                "taxa_alfabetizacao": FAIXA_PERCENTUAL,
                "media_portugues": FAIXA_SAEB,
            },
            "faixas_prefixo": {"proporcao_aluno_nivel_": FAIXA_PERCENTUAL},
            "referencia": ["uf"],
        },
    },
    "avaliacao_alfabetizacao_municipio": {
        "integer_cols": ["ano"],
        "double_cols": ["taxa_alfabetizacao", "media_portugues"],
        "string_cols": ["id_municipio", "serie", "rede"],
        "dedup_keys": ["ano", "id_municipio", "serie", "rede"],
        "enrich": "municipio",
        "critical_cols": ["ano", "id_municipio", "taxa_alfabetizacao", "media_portugues"],
        "coalesce": 1,
        "quality": {
            "min_rows": 5000,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {
                "ano": 0.0, "id_municipio": 0.0, "serie": 0.0, "rede": 0.0,
                "taxa_alfabetizacao": 0.0, "media_portugues": 0.0,
            },
            "nulos_aviso_prefixo": {"proporcao_aluno_nivel_": 60.0},
            "dominios": {"rede": REDE_CODIGOS, "serie": list(SERIE_MAP.keys())},
            "faixas": {
                "ano": FAIXA_ANO,
                "taxa_alfabetizacao": FAIXA_PERCENTUAL,
                "media_portugues": FAIXA_SAEB,
            },
            "faixas_prefixo": {"proporcao_aluno_nivel_": FAIXA_PERCENTUAL},
            "referencia": ["municipio"],
        },
    },
    "avaliacao_alfabetizacao_meta_alfabetizacao_brasil": {
        "integer_cols": ["ano"],
        "double_cols": ["taxa_alfabetizacao", "percentual_participacao"],
        "string_cols": ["rede"],
        "dedup_keys": ["ano", "rede"],
        "enrich": None,
        "critical_cols": ["ano", "taxa_alfabetizacao"],
        "coalesce": 1,
        "quality": {
            "min_rows": 1,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {"ano": 0.0, "rede": 0.0, "taxa_alfabetizacao": 0.0},
            "nulos_aviso_pct": {"percentual_participacao": 15.0},
            "nulos_aviso_prefixo": {"meta_alfabetizacao_": 20.0},
            "dominios": {"rede": REDE_TEXTOS},
            "faixas": {
                "ano": FAIXA_ANO,
                "taxa_alfabetizacao": FAIXA_PERCENTUAL,
                "percentual_participacao": FAIXA_PERCENTUAL,
            },
            "faixas_prefixo": {"meta_alfabetizacao_": FAIXA_PERCENTUAL},
            "referencia": [],
        },
    },
    "avaliacao_alfabetizacao_meta_alfabetizacao_uf": {
        "integer_cols": ["ano"],
        "double_cols": ["taxa_alfabetizacao", "percentual_participacao"],
        "string_cols": ["sigla_uf", "rede"],
        "dedup_keys": ["ano", "sigla_uf", "rede"],
        "enrich": "uf",
        "critical_cols": ["ano", "sigla_uf", "taxa_alfabetizacao"],
        "coalesce": 1,
        "quality": {
            "min_rows": 20,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {"ano": 0.0, "sigla_uf": 0.0, "rede": 0.0},
            # UF sem taxa publicada no ano (RR em 2024): 7,4% da tabela.
            "nulos_aviso_pct": {"taxa_alfabetizacao": 15.0, "percentual_participacao": 15.0},
            "nulos_aviso_prefixo": {"meta_alfabetizacao_": 20.0},
            "dominios": {"rede": REDE_TEXTOS},
            "faixas": {
                "ano": FAIXA_ANO,
                "taxa_alfabetizacao": FAIXA_PERCENTUAL,
                "percentual_participacao": FAIXA_PERCENTUAL,
            },
            "faixas_prefixo": {"meta_alfabetizacao_": FAIXA_PERCENTUAL},
            "referencia": ["uf"],
        },
    },
    "avaliacao_alfabetizacao_meta_alfabetizacao_municipio": {
        "integer_cols": ["ano", "nivel_alfabetizacao"],
        "double_cols": ["taxa_alfabetizacao", "percentual_participacao"],
        "string_cols": ["id_municipio", "rede"],
        "dedup_keys": ["ano", "id_municipio", "rede"],
        "enrich": "municipio",
        "critical_cols": ["ano", "id_municipio", "taxa_alfabetizacao"],
        "coalesce": 1,
        "quality": {
            "min_rows": 1000,
            "max_dup_pct": 0.0,
            "nulos_erro_pct": {"ano": 0.0, "id_municipio": 0.0, "rede": 0.0},
            "nulos_aviso_pct": {
                "taxa_alfabetizacao": 5.0,
                "percentual_participacao": 5.0,
                "nivel_alfabetizacao": 5.0,
            },
            "nulos_aviso_prefixo": {"meta_alfabetizacao_": 5.0},
            "dominios": {"rede": REDE_TEXTOS},
            "faixas": {
                "ano": FAIXA_ANO,
                "taxa_alfabetizacao": FAIXA_PERCENTUAL,
                "percentual_participacao": FAIXA_PERCENTUAL,
            },
            "faixas_prefixo": {"meta_alfabetizacao_": FAIXA_PERCENTUAL},
            "referencia": ["municipio"],
        },
    },
    "avaliacao_alfabetizacao_aluno": {
        # `proficiencia` e `peso_aluno` são nulos para alunos ausentes
        # (`presenca` = 0) e para uma fração residual de presentes sem caderno.
        "integer_cols": ["ano", "alfabetizado", "presenca"],
        "double_cols": ["preenchimento_caderno", "proficiencia", "peso_aluno"],
        "string_cols": ["id_municipio", "id_escola", "id_aluno", "caderno", "serie", "rede"],
        "dedup_keys": ["ano", "id_aluno", "id_escola"],
        "enrich": "municipio",
        "critical_cols": ["ano", "id_aluno", "alfabetizado"],
        "coalesce": None,  # Tabela de alto volume: mantém o paralelismo de escrita do Spark.
        "quality": {
            # Volume completo ≈ 3,87 milhões: o piso protege contra ingestão vazia
            # sem reprovar cargas parciais de demonstração.
            "min_rows": 100000,
            # Kinesis é at-least-once e a reentrega é absorvida pela deduplicação;
            # acima deste limiar há reprocessamento indevido do stream.
            "max_dup_pct": 20.0,
            "nulos_erro_pct": {
                "ano": 0.0, "id_aluno": 0.0, "id_escola": 0.0, "id_municipio": 0.0,
                "serie": 0.0, "rede": 0.0, "presenca": 0.0, "alfabetizado": 0.0,
            },
            # Ausentes não têm proficiência nem peso: ~13% da tabela.
            "nulos_aviso_pct": {"proficiencia": 20.0, "peso_aluno": 20.0},
            "dominios": {
                "rede": REDE_CODIGOS,
                "serie": list(SERIE_MAP.keys()),
                "presenca": ["0", "1"],
                "alfabetizado": ["0", "1"],
            },
            "faixas": {
                "ano": FAIXA_ANO,
                "proficiencia": FAIXA_SAEB,
                "peso_aluno": (0.0, 10000.0),
            },
            "referencia": ["municipio"],
        },
    },
}


# ---------------------------------------------------------------------------
# Funções de transformação (reutilizáveis entre entidades)
# ---------------------------------------------------------------------------
def bronze_path_exists(entity: str) -> bool:
    """Verifica se a entidade existe na Bronze (entidades não ingeridas são puladas)."""
    path = BRONZE_PATH % entity
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(hadoop_conf).exists(hadoop_path)


def read_bronze(entity: str) -> DataFrame:
    path = BRONZE_PATH % entity
    log.info(f"Lendo Bronze: {path}")
    df = spark.read.parquet(path)
    log.info(f"  -> {df.count()} registros | {len(df.columns)} colunas")
    return df


def _strip_accents(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(c for c in nfkd if not unicodedata.combining(c))


def standardize_column_names(df: DataFrame) -> DataFrame:
    """Padroniza nomes de colunas para snake_case ASCII, preservando o prefixo `_` técnico."""
    renamed = {}
    for col in df.columns:
        is_technical = col.startswith("_")
        clean = _strip_accents(col).strip().lower()
        clean = "".join(ch if ch.isalnum() else "_" for ch in clean)
        while "__" in clean:
            clean = clean.replace("__", "_")
        clean = clean.strip("_")
        if is_technical:
            clean = "_" + clean
        renamed[col] = clean
    for old, new in renamed.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df


def empty_strings_to_null(df: DataFrame) -> DataFrame:
    """Aplica trim nas colunas de texto e converte string vazia em NULL."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType) and not field.name.startswith("_"):
            trimmed = F.trim(F.col(field.name))
            df = df.withColumn(
                field.name,
                F.when(trimmed == "", None).otherwise(trimmed),
            )
    return df


def cast_columns(df: DataFrame, config: dict) -> DataFrame:
    """Aplica o contrato de tipos; ids ficam como texto para preservar zeros à esquerda."""
    cols = set(df.columns)

    for col in config.get("integer_cols", []):
        if col in cols:
            df = df.withColumn(col, F.col(col).cast(IntegerType()))

    for col in config.get("double_cols", []):
        if col in cols:
            df = df.withColumn(col, F.col(col).cast(DoubleType()))

    for col in df.columns:
        if col.startswith("proporcao_aluno_nivel_") or col.startswith("meta_alfabetizacao_"):
            df = df.withColumn(col, F.col(col).cast(DoubleType()))

    for col in config.get("string_cols", []):
        if col in cols:
            df = df.withColumn(col, F.col(col).cast(StringType()))

    return df


def add_domain_labels(df: DataFrame) -> DataFrame:
    """Cria `rede_nome`/`serie_nome`; valores já textuais (metas) são mantidos pelo coalesce."""
    if "rede" in df.columns:
        rede_map = F.create_map([F.lit(v) for v in chain(*REDE_MAP.items())])
        df = df.withColumn("rede_nome", F.coalesce(rede_map[F.col("rede")], F.col("rede")))

    if "serie" in df.columns:
        serie_map = F.create_map([F.lit(v) for v in chain(*SERIE_MAP.items())])
        df = df.withColumn("serie_nome", F.coalesce(serie_map[F.col("serie")], F.col("serie")))

    return df


def deduplicate(df: DataFrame, keys: list, entity: str) -> DataFrame:
    """Remove duplicidades pela chave de negócio, logando o volume descartado."""
    keys = [k for k in keys if k in df.columns]
    if not keys:
        log.warning(f"  [{entity}] Sem chave de deduplicação válida — nenhuma remoção aplicada.")
        return df
    before = df.count()
    df = df.dropDuplicates(keys)
    after = df.count()
    removed = before - after
    if removed > 0:
        log.warning(f"  [{entity}] Deduplicação por {keys}: {removed} registro(s) removido(s) "
                    f"({before} -> {after}).")
    else:
        log.info(f"  [{entity}] Sem duplicidades na chave {keys}.")
    return df


def add_technical_columns(df: DataFrame, entity: str) -> DataFrame:
    """Adiciona colunas de auditoria da Silver (as herdadas da Bronze são preservadas)."""
    now = datetime.now(timezone.utc)
    return df \
        .withColumn("_silver_processing_date", F.lit(now.strftime("%Y-%m-%d"))) \
        .withColumn("_silver_processing_timestamp", F.lit(now.strftime("%Y%m%d_%H%M%S"))) \
        .withColumn("_silver_source_entity", F.lit(entity)) \
        .withColumn("_source_layer", F.lit("bronze")) \
        .withColumn("_pipeline_stage", F.lit("silver"))


# ---------------------------------------------------------------------------
# Framework de qualidade de dados. A quarta família — consistência entre tabelas
# — é verificada na Gold, onde avaliação e microdado convivem no mesmo grão.
# ---------------------------------------------------------------------------
SEVERIDADE_ERRO = "ERROR"
SEVERIDADE_AVISO = "WARN"


class Verificacao(NamedTuple):
    """Resultado de uma checagem de qualidade."""
    nome: str
    entidade: str
    severidade: str
    observado: float
    limite: float
    aprovado: bool
    unidade: str = ""


def _contagens(df: DataFrame, condicoes: dict) -> dict:
    """Conta as linhas que satisfazem cada condição em uma única varredura."""
    if not condicoes:
        return {}
    row = df.select([
        F.count(F.when(cond, F.lit(1))).alias(nome) for nome, cond in condicoes.items()
    ]).collect()[0]
    return {nome: int(row[nome] or 0) for nome in condicoes}


def _colunas_por_prefixo(df: DataFrame, prefixo: str) -> list:
    return [c for c in df.columns if c.startswith(prefixo)]


def checar_duplicidade(df: DataFrame, entity: str, config: dict) -> Verificacao:
    """Mede a taxa de duplicidade na chave de negócio antes da deduplicação."""
    limite = config.get("quality", {}).get("max_dup_pct", 0.0)
    keys = [k for k in config.get("dedup_keys", []) if k in df.columns]
    total = df.count()
    if not keys or total == 0:
        return Verificacao("unicidade_chave", entity, SEVERIDADE_ERRO, 0.0, limite, True, "%")
    distintos = df.select(*keys).distinct().count()
    pct = 100.0 * (total - distintos) / total
    return Verificacao("unicidade_chave", entity, SEVERIDADE_ERRO, round(pct, 4),
                       limite, pct <= limite, "%")


def checar_completude(df: DataFrame, entity: str, quality: dict, total: int) -> list:
    """Compara o % de nulos de cada coluna monitorada com o limiar de erro ou de aviso."""
    monitoradas = {}
    for col, limite in quality.get("nulos_aviso_pct", {}).items():
        if col in df.columns:
            monitoradas[col] = (limite, SEVERIDADE_AVISO)
    # O limiar de erro prevalece se a mesma coluna aparecer nos dois blocos.
    for col, limite in quality.get("nulos_erro_pct", {}).items():
        if col in df.columns:
            monitoradas[col] = (limite, SEVERIDADE_ERRO)
    for prefixo, limite in quality.get("nulos_aviso_prefixo", {}).items():
        for col in _colunas_por_prefixo(df, prefixo):
            monitoradas.setdefault(col, (limite, SEVERIDADE_AVISO))

    condicoes = {f"nulo__{col}": F.col(col).isNull() for col in monitoradas}
    nulos = _contagens(df, condicoes)

    resultados = []
    for col, (limite, severidade) in sorted(monitoradas.items()):
        pct = 100.0 * nulos[f"nulo__{col}"] / total if total else 0.0
        resultados.append(Verificacao(f"completude:{col}", entity, severidade,
                                      round(pct, 4), limite, pct <= limite, "%"))
    return resultados


def checar_dominios_e_faixas(df: DataFrame, entity: str, quality: dict) -> list:
    """Conta valores fora do domínio e fora da faixa declarados; nulos são ignorados."""
    condicoes = {}

    for col, valores in quality.get("dominios", {}).items():
        if col in df.columns:
            permitidos = [str(v) for v in valores]
            condicoes[f"dominio:{col}"] = (
                F.col(col).isNotNull() & ~F.col(col).cast(StringType()).isin(permitidos)
            )

    faixas = dict(quality.get("faixas", {}))
    for prefixo, faixa in quality.get("faixas_prefixo", {}).items():
        for col in _colunas_por_prefixo(df, prefixo):
            faixas.setdefault(col, faixa)

    for col, (minimo, maximo) in faixas.items():
        if col in df.columns:
            condicoes[f"faixa:{col}"] = (
                F.col(col).isNotNull()
                & ((F.col(col) < F.lit(minimo)) | (F.col(col) > F.lit(maximo)))
            )

    fora = _contagens(df, condicoes)
    return [
        Verificacao(nome, entity, SEVERIDADE_ERRO, float(fora[nome]), 0.0,
                    fora[nome] == 0, " linha(s)")
        for nome in sorted(condicoes)
    ]


def checar_integridade_referencial(df: DataFrame, entity: str, quality: dict, dims: dict) -> list:
    """Conta chaves órfãs: sem correspondência na dimensão de UF ou município."""
    referencias = {
        "municipio": ("id_municipio", "id_municipio"),
        "uf": ("sigla_uf", "sigla_uf"),
    }
    resultados = []
    for nome_dim in quality.get("referencia", []):
        col_fato, col_dim = referencias[nome_dim]
        dim = dims.get(nome_dim)
        if col_fato not in df.columns or dim is None:
            continue
        chaves = df.select(F.col(col_fato).alias("_chave")).where(F.col("_chave").isNotNull()).distinct()
        catalogo = dim.select(F.col(col_dim).alias("_chave_dim")).distinct()
        orfaos = chaves.join(catalogo, on=F.col("_chave") == F.col("_chave_dim"),
                             how="left_anti").count()
        resultados.append(Verificacao(f"integridade:{nome_dim}", entity, SEVERIDADE_ERRO,
                                      float(orfaos), 0.0, orfaos == 0, " chave(s)"))
    return resultados


def log_relatorio(verificacoes: list, titulo: str) -> None:
    """Emite o relatório consolidado das checagens."""
    log.info("=" * 100)
    log.info(f"RELATÓRIO DE QUALIDADE — {titulo}")
    log.info(f"{'RESULTADO':<9} | {'SEV':<5} | {'CHECAGEM':<52} | OBSERVADO / LIMITE")
    log.info("-" * 100)
    for v in verificacoes:
        status = "PASSOU" if v.aprovado else "FALHOU"
        linha = (f"{status:<9} | {v.severidade:<5} | {v.entidade + '.' + v.nome:<52} | "
                 f"{v.observado:g}{v.unidade} / {v.limite:g}{v.unidade}")
        if v.aprovado:
            log.info(linha)
        elif v.severidade == SEVERIDADE_ERRO:
            log.error(linha)
        else:
            log.warning(linha)
    log.info("=" * 100)


def aplicar_gate(verificacoes: list, contexto: str) -> None:
    """Interrompe o job quando existe checagem reprovada de severidade ERROR."""
    reprovadas = [v for v in verificacoes
                  if not v.aprovado and v.severidade == SEVERIDADE_ERRO]
    if reprovadas:
        detalhes = "; ".join(
            f"{v.entidade}.{v.nome} (observado={v.observado:g}{v.unidade}, "
            f"limite={v.limite:g}{v.unidade})"
            for v in reprovadas
        )
        raise RuntimeError(
            f"Gate de qualidade reprovado em {contexto}: {len(reprovadas)} checagem(ns) "
            f"de severidade ERROR -> {detalhes}"
        )


def run_quality_gate(df: DataFrame, entity: str, config: dict, dims: dict,
                     verificacoes_previas: list = None) -> list:
    """Avalia as checagens da entidade, loga o relatório e interrompe em caso de ERROR."""
    quality = config.get("quality", {})
    total = df.count()

    log.info(f"  [DQ:{entity}] registros={total}")
    if "ano" in df.columns:
        anos = sorted(r["ano"] for r in df.select("ano").distinct().collect()
                      if r["ano"] is not None)
        log.info(f"  [DQ:{entity}] anos={anos}")

    min_rows = quality.get("min_rows", 1)
    verificacoes = list(verificacoes_previas or [])
    verificacoes.append(
        Verificacao("volume_minimo", entity, SEVERIDADE_ERRO, float(total),
                    float(min_rows), total >= min_rows, " linha(s)")
    )
    verificacoes += checar_completude(df, entity, quality, total)
    verificacoes += checar_dominios_e_faixas(df, entity, quality)
    verificacoes += checar_integridade_referencial(df, entity, quality, dims)

    log_relatorio(verificacoes, f"Silver / {entity}")
    aplicar_gate(verificacoes, f"Silver / {entity}")
    return verificacoes


def write_silver(df: DataFrame, entity: str, coalesce_n) -> None:
    """Grava em silver/<entidade>/ particionado por `ano`; coalesce_n limita arquivos por partição."""
    path = SILVER_PATH % entity
    partition = ["ano"] if "ano" in df.columns else []
    if coalesce_n:
        df = df.coalesce(coalesce_n)
    log.info(f"Gravando Silver: {path} (partition={partition or 'nenhuma'}, coalesce={coalesce_n})")
    writer = df.write.mode("overwrite")
    if partition:
        writer = writer.partitionBy(*partition)
    writer.parquet(path)
    log.info(f"  -> gravação concluída em {path}")


# ---------------------------------------------------------------------------
# Dimensões de apoio e enriquecimento
# ---------------------------------------------------------------------------
def load_dim_uf() -> DataFrame:
    """Dimensão de UF (uma linha por sigla) a partir do diretório oficial."""
    path = SUPPORT_PATH % "br_bd_diretorios_brasil_uf.csv"
    df = spark.read.option("header", "true").option("delimiter", ",").csv(path)
    return df.select(
        F.trim(F.col("sigla")).alias("sigla_uf"),
        F.trim(F.col("nome")).alias("nome_uf"),
        F.trim(F.col("regiao")).alias("nome_regiao"),
    ).dropDuplicates(["sigla_uf"])


def load_dim_municipio() -> DataFrame:
    """Dimensão de município (uma linha por código IBGE) a partir do diretório oficial."""
    path = SUPPORT_PATH % "br_bd_diretorios_brasil_municipio.csv"
    df = spark.read.option("header", "true").option("delimiter", ",").csv(path)
    return df.select(
        F.trim(F.col("id_municipio")).cast(StringType()).alias("id_municipio"),
        F.trim(F.col("nome")).alias("nome_municipio"),
        F.trim(F.col("sigla_uf")).alias("sigla_uf"),
        F.trim(F.col("nome_uf")).alias("nome_uf"),
        F.trim(F.col("nome_regiao")).alias("nome_regiao"),
    ).dropDuplicates(["id_municipio"])


def enrich(df: DataFrame, kind: str, dims: dict) -> DataFrame:
    """Left join com a dimensão de UF ou município; apenas acrescenta colunas descritivas."""
    if kind == "uf" and "sigla_uf" in df.columns:
        return df.join(F.broadcast(dims["uf"]), on="sigla_uf", how="left")
    if kind == "municipio" and "id_municipio" in df.columns:
        return df.join(F.broadcast(dims["municipio"]), on="id_municipio", how="left")
    return df


# ---------------------------------------------------------------------------
# Orquestração
# ---------------------------------------------------------------------------
def process_entity(entity: str, config: dict, dims: dict) -> list:
    """Executa o fluxo Bronze -> Silver de uma entidade e devolve suas checagens."""
    log.info("=" * 70)
    log.info(f"Processando entidade: {entity}")

    df = read_bronze(entity)
    df = standardize_column_names(df)
    df = empty_strings_to_null(df)
    df = cast_columns(df, config)
    df = add_domain_labels(df)

    verificacao_unicidade = checar_duplicidade(df, entity, config)
    df = deduplicate(df, config["dedup_keys"], entity)

    if config.get("enrich"):
        df = enrich(df, config["enrich"], dims)

    df = add_technical_columns(df, entity)
    # Reutilizado pelo gate de qualidade e pela escrita
    df = df.cache()

    # O gate roda antes da escrita: entidade reprovada não chega à Silver.
    verificacoes = run_quality_gate(df, entity, config, dims, [verificacao_unicidade])
    write_silver(df, entity, config.get("coalesce"))
    df.unpersist()
    return verificacoes


def main() -> None:
    """Carrega as dimensões e processa cada entidade; interrompe na primeira falha."""
    log.info("Iniciando ETL da camada Silver — Alfabetização INEP")

    dims = {
        "uf": load_dim_uf(),
        "municipio": load_dim_municipio(),
    }
    log.info(f"Dimensões carregadas: UF={dims['uf'].count()} | "
             f"Município={dims['municipio'].count()}")

    verificacoes = []
    for entity, config in ENTITIES.items():
        if not bronze_path_exists(entity):
            log.warning(f"Entidade ausente na Bronze — pulando: {entity}")
            continue
        try:
            verificacoes += process_entity(entity, config, dims)
        except Exception as e:
            log.error(f"Falha ao processar {entity}: {e}")
            raise

    log_relatorio(verificacoes, "Silver / consolidado")

    log.info("=" * 70)
    log.info("ETL Silver concluído com sucesso.")
    job.commit()


if __name__ == "__main__":
    bootstrap_glue()
    main()
