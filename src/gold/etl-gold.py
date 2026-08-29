"""ETL da camada Gold — consolida a Silver em uma tabela analítica única.

Grão: ano x município x série x rede. A meta comparada é sempre a do ano da
linha (coluna `meta_alfabetizacao_<ano>`); anos sem meta definida (ex.: 2023)
recebem o status 'Sem meta'.

As tabelas de meta chegam da Silver com `rede` em texto e são harmonizadas aqui
para o código INEP, de modo que a meta só seja comparada com a taxa da mesma
rede de ensino.

Antes da escrita, um gate de qualidade avalia volume, domínio, faixa,
consistência com a taxa recalculada dos microdados e coerência interna do
microdado; checagem de severidade ERROR interrompe o job.
"""

import sys
import logging
from typing import NamedTuple
from itertools import chain
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DoubleType, StringType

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
SILVER_PATH = None
GOLD_PATH = None


def bootstrap_glue() -> None:
    """Resolve os argumentos do job, inicializa o contexto Glue/Spark e os caminhos do S3."""
    global spark, job, BUCKET, SILVER_PATH, GOLD_PATH

    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, [
        'JOB_NAME',
        'BUCKET_NAME'
    ])

    BUCKET = args['BUCKET_NAME']
    SILVER_PATH = f"s3://{BUCKET}/silver/%s"
    GOLD_PATH = f"s3://{BUCKET}/gold/%s"

    spark_context = SparkContext()
    glue_context = GlueContext(spark_context)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args['JOB_NAME'], args)

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sparkContext.setLogLevel("WARN")


GOLD_TABLE = "alfabetizacao_analise_output"
SILVER_ENTITIES = [
    "avaliacao_alfabetizacao_uf",
    "avaliacao_alfabetizacao_municipio",
    "avaliacao_alfabetizacao_meta_alfabetizacao_brasil",
    "avaliacao_alfabetizacao_meta_alfabetizacao_uf",
    "avaliacao_alfabetizacao_meta_alfabetizacao_municipio",
    "avaliacao_alfabetizacao_aluno",
]
REQUIRED_ENTITIES = [
    "avaliacao_alfabetizacao_municipio",
    "avaliacao_alfabetizacao_uf",
]


# ---------------------------------------------------------------------------
# Harmonização do domínio `rede`: as tabelas de avaliação usam o código numérico
# do INEP e as de meta usam o rótulo textual.
# 'Pública' -> '5' porque o único código de rede pública presente nas tabelas de
# avaliação é o 5 ('Pública (Estadual e Municipal)'); o 6 não ocorre no dado.
# ---------------------------------------------------------------------------
REDE_CODIGOS = ["0", "1", "2", "3", "4", "5", "6"]
REDE_TEXTO_PARA_CODIGO = {
    "total": "0",
    "federal": "1",
    "estadual": "2",
    "municipal": "3",
    "privada": "4",
    "publica": "5",
}
REDE_META_MUNICIPIO = "3"
REDE_META_UF_BRASIL = "5"

_ACENTOS_DE = "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇáàâãäéèêëíìîïóòôõöúùûüç"
_ACENTOS_PARA = "AAAAAEEEEIIIIOOOOOUUUUCaaaaaeeeeiiiiooooouuuuc"

# Corte da escala Saeb a partir do qual o aluno é considerado alfabetizado.
SAEB_CORTE_ALFABETIZACAO = 743.0

# ---------------------------------------------------------------------------
# Limiares do gate de qualidade, calibrados contra os CSVs de origem. A taxa
# publicada pelo INEP é ponderada pelo peso amostral, então a reconciliação usa
# `taxa_alfabetizacao_observada_ponderada`: erro absoluto mediano de 0,00 p.p. e
# 0,43% das linhas acima de 1 p.p. no dado atual.
# ---------------------------------------------------------------------------
GOLD_MIN_ROWS = 5000
FAIXA_PERCENTUAL = (0.0, 100.0)
FAIXA_SAEB = (400.0, 1200.0)
CONSISTENCIA_TAXA_TOLERANCIA_PP = 1.0
CONSISTENCIA_TAXA_MAX_PCT_FORA = 2.0
CONSISTENCIA_TAXA_MAX_ERRO_MEDIANO_PP = 0.10
CONSISTENCIA_PROFICIENCIA_TOLERANCIA_PTS = 2.0
CONSISTENCIA_PROFICIENCIA_MAX_PCT_FORA = 2.0
COBERTURA_MICRODADO_MIN_PCT = 90.0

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


def s3_path_exists(path: str) -> bool:
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(hadoop_conf)
    return fs.exists(hadoop_path)


def read_silver(entity: str) -> DataFrame:
    path = SILVER_PATH % entity

    log.info("=" * 70)
    log.info(f"Tabela Silver carregada: {entity}")
    log.info(f"Caminho: {path}")
    log.info("=" * 70)

    df = spark.read.parquet(path)

    log.info(f"Total lido -> {df.count()} registros | {len(df.columns)} colunas")
    log.info("=" * 70)

    return df


def load_silver_tables() -> dict:
    tables = {}
    for entity in SILVER_ENTITIES:
        path = SILVER_PATH % entity
        if s3_path_exists(path):
            tables[entity] = read_silver(entity)
        else:
            log.warning(f"Caminho Silver ausente: {path} — essa tabela será ignorada.")

    log.info("=" * 70)
    log.info(f"Total de tabelas Silver carregadas: {len(tables)} / {len(SILVER_ENTITIES)}")
    log.info("=" * 70)

    return tables


def normalizar_rede(df: DataFrame, rotulo: str) -> DataFrame:
    """Converte `rede` textual para o código INEP; valor fora do de-para vira NULL."""
    if "rede" not in df.columns:
        return df

    origem = F.col("rede").cast(StringType())
    chave = F.lower(F.trim(F.translate(origem, _ACENTOS_DE, _ACENTOS_PARA)))
    mapa = F.create_map([F.lit(v) for v in chain(*REDE_TEXTO_PARA_CODIGO.items())])
    codigo = F.coalesce(F.when(origem.isin(REDE_CODIGOS), origem), mapa[chave])

    desconhecidos = [
        r["rede_origem"] for r in
        df.select(origem.alias("rede_origem"), codigo.alias("rede_codigo"))
          .where(F.col("rede_origem").isNotNull() & F.col("rede_codigo").isNull())
          .select("rede_origem").distinct().limit(20).collect()
    ]
    if desconhecidos:
        log.warning(
            f"[{rotulo}] Valores de 'rede' fora do de-para texto->código foram anulados: "
            f"{desconhecidos}. Essas linhas não cruzarão com as tabelas de avaliação."
        )

    return df.withColumn("rede", codigo)


def aggregate_student_metrics(aluno_df: DataFrame) -> DataFrame:
    """Agrega os indicadores de aluno por (ano, município, série, rede).

    Além dos códigos presentes no dado de aluno (2, 3, 4), deriva as redes
    compostas das tabelas de avaliação: 5 = Pública (2+3) e 0 = Total. As
    versões ponderadas usam o peso amostral, replicando a metodologia do
    indicador publicado pelo INEP.
    """
    metrics = [
        F.count(F.lit(1)).alias("alunos_total"),
        F.sum("presenca").alias("alunos_presentes"),
        F.sum("alfabetizado").alias("alunos_alfabetizados"),
        F.avg("proficiencia").alias("_proficiencia_media"),
        F.sum(F.col("proficiencia") * F.col("peso_aluno")).alias("_proficiencia_x_peso"),
        F.sum(F.when(F.col("proficiencia").isNotNull(), F.col("peso_aluno"))).alias("_peso_presentes"),
        F.sum(
            F.when(F.col("proficiencia").isNotNull(), F.col("peso_aluno") * F.col("alfabetizado"))
        ).alias("_peso_x_alfabetizado"),
    ]

    por_rede = aluno_df.groupBy("ano", "id_municipio", "serie", "rede").agg(*metrics)
    rede_publica = (
        aluno_df.filter(F.col("rede").isin("2", "3"))
        .groupBy("ano", "id_municipio", "serie").agg(*metrics)
        .withColumn("rede", F.lit("5"))
    )
    rede_total = (
        aluno_df.groupBy("ano", "id_municipio", "serie").agg(*metrics)
        .withColumn("rede", F.lit("0"))
    )
    aggregates = por_rede.unionByName(rede_publica).unionByName(rede_total)

    return (
        aggregates
        .withColumn(
            "proporcao_presenca",
            F.round(F.col("alunos_presentes") / F.col("alunos_total") * 100, 2),
        )
        .withColumn(
            "taxa_alfabetizacao_observada",
            F.when(
                F.col("alunos_presentes") > 0,
                F.round(F.col("alunos_alfabetizados") / F.col("alunos_presentes") * 100, 2),
            ),
        )
        .withColumn(
            "taxa_alfabetizacao_observada_ponderada",
            F.when(
                F.col("_peso_presentes") > 0,
                F.round(F.col("_peso_x_alfabetizado") / F.col("_peso_presentes") * 100, 2),
            ),
        )
        .withColumn("proficiencia_media", F.round(F.col("_proficiencia_media"), 2))
        .withColumn(
            "proficiencia_media_ponderada",
            F.when(
                F.col("_peso_presentes") > 0,
                F.round(F.col("_proficiencia_x_peso") / F.col("_peso_presentes"), 2),
            ),
        )
        .drop("_proficiencia_media", "_proficiencia_x_peso", "_peso_presentes",
              "_peso_x_alfabetizado")
    )


def meta_do_ano(df: DataFrame) -> Column:
    """Retorna a meta anual do ano da linha (`meta_alfabetizacao_<ano>`); nulo se não houver."""
    meta_cols = sorted(
        c for c in df.columns
        if c.startswith("meta_alfabetizacao_") and c.rsplit("_", 1)[-1].isdigit()
    )
    expr = F.lit(None).cast(DoubleType())
    for col in meta_cols:
        year = int(col.rsplit("_", 1)[-1])
        expr = F.when(F.col("ano") == year, F.col(col)).otherwise(expr)
    return expr


def add_goal_flag(df: DataFrame, flag_col: str, value_col: str, target_col: str) -> DataFrame:
    """Flag 'Atingida' | 'Abaixo' | 'Sem meta' | 'Sem dado'; não é criada se as colunas não existem."""
    if value_col not in df.columns or target_col not in df.columns:
        return df
    return df.withColumn(
        flag_col,
        F.when(F.col(target_col).isNull(), F.lit("Sem meta"))
         .when(F.col(value_col).isNull(), F.lit("Sem dado"))
         .when(F.col(value_col) >= F.col(target_col), F.lit("Atingida"))
         .otherwise(F.lit("Abaixo")),
    )


def join_validado(base: DataFrame, direita: DataFrame, on: list, rotulo: str) -> DataFrame:
    """Left join que rejeita lado direito com chave duplicada."""
    total = direita.count()
    distintos = direita.select(*on).distinct().count()
    if total != distintos:
        raise RuntimeError(
            f"Join '{rotulo}' abortado: o lado direito tem {total - distintos} linha(s) "
            f"duplicada(s) na chave {on} e multiplicaria as linhas da Gold."
        )
    log.info(f"  join '{rotulo}' por {on}: lado direito com {total} linha(s) única(s).")
    return base.join(direita, on=on, how="left")


def unify_gold_table(tables: dict) -> DataFrame:
    avaliacao_municipio_df = tables["avaliacao_alfabetizacao_municipio"]
    avaliacao_uf_df        = tables["avaliacao_alfabetizacao_uf"]
    aluno_df               = tables.get("avaliacao_alfabetizacao_aluno")
    meta_municipio_df      = tables.get("avaliacao_alfabetizacao_meta_alfabetizacao_municipio")
    meta_uf_df             = tables.get("avaliacao_alfabetizacao_meta_alfabetizacao_uf")
    meta_brasil_df         = tables.get("avaliacao_alfabetizacao_meta_alfabetizacao_brasil")

    base = avaliacao_municipio_df.select(
        "ano",
        "id_municipio",
        "nome_municipio",
        "sigla_uf",
        "nome_uf",
        "nome_regiao",
        "serie",
        "serie_nome",
        "rede",
        "rede_nome",
        "taxa_alfabetizacao",
        "media_portugues",
        ).withColumnRenamed("taxa_alfabetizacao", "taxa_alfabetizacao_municipio"
        ).withColumnRenamed("media_portugues"   , "media_portugues_municipio"
    )

    if aluno_df is not None:
        # A validação da chave consome duas actions; sem o cache, cada uma refaz
        # as três agregações sobre os milhões de linhas do microdado.
        metricas_aluno = aggregate_student_metrics(aluno_df).cache()
        base = join_validado(
            base,
            metricas_aluno,
            ["ano", "id_municipio", "serie", "rede"],
            "metricas_aluno",
        )
    else:
        log.warning("Silver de aluno ausente — métricas de aluno não serão calculadas.")

    uf_avaliacao = avaliacao_uf_df.select(
        "ano",
        "sigla_uf",
        "serie",
        "rede",
        "taxa_alfabetizacao",
        "media_portugues",
        ).withColumnRenamed("taxa_alfabetizacao", "taxa_alfabetizacao_uf"
        ).withColumnRenamed("media_portugues"   , "media_portugues_uf"
    )
    base = join_validado(base, uf_avaliacao, ["ano", "sigla_uf", "serie", "rede"], "avaliacao_uf")

    # Visão Brasil: média simples das UFs (fontes não têm pesos por UF);
    # a taxa nacional oficial vem da tabela de meta do Brasil, mais abaixo.
    brasil_avaliacao = avaliacao_uf_df.groupBy("ano", "serie", "rede").agg(
        F.round(F.avg("taxa_alfabetizacao"), 2).alias("taxa_alfabetizacao_brasil"),
        F.round(F.avg("media_portugues"), 2).alias("media_portugues_brasil"),
    )
    base = join_validado(base, brasil_avaliacao, ["ano", "serie", "rede"], "avaliacao_brasil")

    # A meta municipal do Compromisso é da rede Municipal (3) e as de UF e Brasil
    # são da rede Pública (5); por isso `rede` entra na chave dos joins de meta.
    if meta_municipio_df is not None:
        meta_municipio_df = normalizar_rede(meta_municipio_df, "meta_alfabetizacao_municipio")
        meta_municipio = meta_municipio_df.select(
            "ano",
            "id_municipio",
            "rede",
            meta_do_ano(meta_municipio_df).alias("meta_alfabetizacao_municipio"),
            F.col("percentual_participacao").alias("percentual_participacao_municipio"),
        )
        base = join_validado(base, meta_municipio, ["ano", "id_municipio", "rede"], "meta_municipio")

    if meta_uf_df is not None:
        meta_uf_df = normalizar_rede(meta_uf_df, "meta_alfabetizacao_uf")
        meta_uf = meta_uf_df.select(
            "ano",
            "sigla_uf",
            "rede",
            meta_do_ano(meta_uf_df).alias("meta_alfabetizacao_uf"),
            F.col("percentual_participacao").alias("percentual_participacao_uf"),
        )
        base = join_validado(base, meta_uf, ["ano", "sigla_uf", "rede"], "meta_uf")

    if meta_brasil_df is not None:
        meta_brasil_df = normalizar_rede(meta_brasil_df, "meta_alfabetizacao_brasil")
        meta_brasil = meta_brasil_df.select(
            "ano",
            "rede",
            meta_do_ano(meta_brasil_df).alias("meta_alfabetizacao_brasil"),
            F.col("taxa_alfabetizacao").alias("taxa_alfabetizacao_brasil_oficial"),
            F.col("percentual_participacao").alias("percentual_participacao_brasil"),
        )
        base = join_validado(base, meta_brasil, ["ano", "rede"], "meta_brasil")

    base = add_goal_flag(base, "meta_atingida_municipio", "taxa_alfabetizacao_municipio", "meta_alfabetizacao_municipio")
    base = add_goal_flag(base, "meta_atingida_uf", "taxa_alfabetizacao_uf", "meta_alfabetizacao_uf")
    base = add_goal_flag(base, "meta_atingida_brasil", "taxa_alfabetizacao_brasil_oficial", "meta_alfabetizacao_brasil")

    base = add_goal_flag(base, "meta_atingida_presenca_municipio", "proporcao_presenca", "percentual_participacao_municipio")
    base = add_goal_flag(base, "meta_atingida_presenca_uf", "proporcao_presenca", "percentual_participacao_uf")
    base = add_goal_flag(base, "meta_atingida_presenca_brasil", "proporcao_presenca", "percentual_participacao_brasil")

    selectable_columns = [
        "ano",
        "id_municipio",
        "nome_municipio",
        "sigla_uf",
        "nome_uf",
        "nome_regiao",
        "serie_nome",
        "rede",
        "rede_nome",
        "alunos_total",
        "alunos_presentes",
        "alunos_alfabetizados",
        "proporcao_presenca",
        "taxa_alfabetizacao_observada",
        "taxa_alfabetizacao_observada_ponderada",
        "proficiencia_media",
        "proficiencia_media_ponderada",
        "taxa_alfabetizacao_municipio",
        "media_portugues_municipio",
        "meta_alfabetizacao_municipio",
        "percentual_participacao_municipio",
        "meta_atingida_municipio",
        "meta_atingida_presenca_municipio",
        "taxa_alfabetizacao_uf",
        "media_portugues_uf",
        "meta_alfabetizacao_uf",
        "percentual_participacao_uf",
        "meta_atingida_uf",
        "meta_atingida_presenca_uf",
        "taxa_alfabetizacao_brasil",
        "media_portugues_brasil",
        "taxa_alfabetizacao_brasil_oficial",
        "meta_alfabetizacao_brasil",
        "percentual_participacao_brasil",
        "meta_atingida_brasil",
        "meta_atingida_presenca_brasil",
    ]

    existing = [c for c in selectable_columns if c in base.columns]
    return base.select(*existing)


# ---------------------------------------------------------------------------
# Gate de qualidade da Gold
# ---------------------------------------------------------------------------
def _contagens(df: DataFrame, condicoes: dict) -> dict:
    """Conta as linhas que satisfazem cada condição em uma única varredura."""
    if not condicoes:
        return {}
    row = df.select([
        F.count(F.when(cond, F.lit(1))).alias(nome) for nome, cond in condicoes.items()
    ]).collect()[0]
    return {nome: int(row[nome] or 0) for nome in condicoes}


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


def checar_estrutura_gold(gold_df: DataFrame, tables: dict) -> list:
    """Volume, preservação de linhas, domínio, faixas e rede de cada coluna de meta."""
    total_gold = gold_df.count()
    total_base = tables["avaliacao_alfabetizacao_municipio"].count()

    verificacoes = [
        Verificacao("volume_minimo", "gold", SEVERIDADE_ERRO, float(total_gold),
                    float(GOLD_MIN_ROWS), total_gold >= GOLD_MIN_ROWS, " linha(s)"),
        # Os joins são todos left contra chaves únicas: a Gold não pode ganhar
        # nem perder linhas em relação à avaliação municipal.
        Verificacao("cobertura_avaliacao_municipio", "gold", SEVERIDADE_ERRO,
                    float(total_gold), float(total_base), total_gold == total_base,
                    " linha(s)"),
    ]

    condicoes = {
        "dominio:rede": F.col("rede").isNotNull() & ~F.col("rede").isin(REDE_CODIGOS),
    }
    faixas = {
        "taxa_alfabetizacao_municipio": FAIXA_PERCENTUAL,
        "taxa_alfabetizacao_observada": FAIXA_PERCENTUAL,
        "taxa_alfabetizacao_observada_ponderada": FAIXA_PERCENTUAL,
        "proporcao_presenca": FAIXA_PERCENTUAL,
        "meta_alfabetizacao_municipio": FAIXA_PERCENTUAL,
        "meta_alfabetizacao_uf": FAIXA_PERCENTUAL,
        "meta_alfabetizacao_brasil": FAIXA_PERCENTUAL,
        "media_portugues_municipio": FAIXA_SAEB,
        "proficiencia_media_ponderada": FAIXA_SAEB,
    }
    for col, (minimo, maximo) in faixas.items():
        if col in gold_df.columns:
            condicoes[f"faixa:{col}"] = (
                F.col(col).isNotNull()
                & ((F.col(col) < F.lit(minimo)) | (F.col(col) > F.lit(maximo)))
            )

    # Cada coluna de meta só pode existir na rede a que a meta se refere.
    metas_por_rede = {
        "meta_alfabetizacao_municipio": REDE_META_MUNICIPIO,
        "percentual_participacao_municipio": REDE_META_MUNICIPIO,
        "meta_alfabetizacao_uf": REDE_META_UF_BRASIL,
        "percentual_participacao_uf": REDE_META_UF_BRASIL,
        "meta_alfabetizacao_brasil": REDE_META_UF_BRASIL,
        "percentual_participacao_brasil": REDE_META_UF_BRASIL,
    }
    for col, rede_esperada in metas_por_rede.items():
        if col in gold_df.columns:
            condicoes[f"rede_da_meta:{col}"] = (
                F.col(col).isNotNull() & (F.col("rede") != F.lit(rede_esperada))
            )

    fora = _contagens(gold_df, condicoes)
    verificacoes += [
        Verificacao(nome, "gold", SEVERIDADE_ERRO, float(fora[nome]), 0.0,
                    fora[nome] == 0, " linha(s)")
        for nome in sorted(condicoes)
    ]
    return verificacoes


def checar_consistencia_entre_tabelas(gold_df: DataFrame, total_gold: int) -> list:
    """Reconcilia taxa e proficiência recalculadas dos microdados com as publicadas."""
    if "taxa_alfabetizacao_observada_ponderada" not in gold_df.columns:
        log.warning("Métricas de aluno ausentes na Gold — consistência entre tabelas não avaliada.")
        return []

    erros = gold_df.select(
        F.abs(F.col("taxa_alfabetizacao_observada_ponderada")
              - F.col("taxa_alfabetizacao_municipio")).alias("erro_taxa"),
        F.abs(F.col("proficiencia_media_ponderada")
              - F.col("media_portugues_municipio")).alias("erro_proficiencia"),
    )
    resumo = erros.agg(
        F.count("erro_taxa").alias("n_taxa"),
        F.count(F.when(F.col("erro_taxa") > CONSISTENCIA_TAXA_TOLERANCIA_PP, 1)).alias("fora_taxa"),
        F.expr("percentile_approx(erro_taxa, 0.5, 10000)").alias("mediana_taxa"),
        F.count("erro_proficiencia").alias("n_prof"),
        F.count(F.when(F.col("erro_proficiencia") > CONSISTENCIA_PROFICIENCIA_TOLERANCIA_PTS, 1))
         .alias("fora_prof"),
    ).collect()[0]

    n_taxa = int(resumo["n_taxa"] or 0)
    n_prof = int(resumo["n_prof"] or 0)
    cobertura = 100.0 * n_taxa / total_gold if total_gold else 0.0
    pct_fora_taxa = 100.0 * int(resumo["fora_taxa"] or 0) / n_taxa if n_taxa else 0.0
    pct_fora_prof = 100.0 * int(resumo["fora_prof"] or 0) / n_prof if n_prof else 0.0
    mediana_taxa = float(resumo["mediana_taxa"] or 0.0)

    return [
        Verificacao("cobertura_microdado", "gold", SEVERIDADE_AVISO, round(cobertura, 2),
                    COBERTURA_MICRODADO_MIN_PCT, cobertura >= COBERTURA_MICRODADO_MIN_PCT, "%"),
        Verificacao(
            f"consistencia_taxa:linhas_acima_de_{CONSISTENCIA_TAXA_TOLERANCIA_PP:g}pp",
            "gold", SEVERIDADE_ERRO, round(pct_fora_taxa, 4),
            CONSISTENCIA_TAXA_MAX_PCT_FORA, pct_fora_taxa <= CONSISTENCIA_TAXA_MAX_PCT_FORA, "%",
        ),
        Verificacao(
            "consistencia_taxa:erro_absoluto_mediano", "gold", SEVERIDADE_ERRO,
            round(mediana_taxa, 4), CONSISTENCIA_TAXA_MAX_ERRO_MEDIANO_PP,
            mediana_taxa <= CONSISTENCIA_TAXA_MAX_ERRO_MEDIANO_PP, " p.p.",
        ),
        Verificacao(
            f"consistencia_proficiencia:linhas_acima_de_{CONSISTENCIA_PROFICIENCIA_TOLERANCIA_PTS:g}pts",
            "gold", SEVERIDADE_ERRO, round(pct_fora_prof, 4),
            CONSISTENCIA_PROFICIENCIA_MAX_PCT_FORA,
            pct_fora_prof <= CONSISTENCIA_PROFICIENCIA_MAX_PCT_FORA, "%",
        ),
    ]


def checar_coerencia_microdado(aluno_df: DataFrame) -> list:
    """Regras internas do microdado: corte Saeb de 743 e ausência de dado do faltante."""
    if aluno_df is None:
        return []
    condicoes = {
        "microdado:alfabetizado_versus_corte_saeb": (
            (F.col("presenca") == 1)
            & F.col("proficiencia").isNotNull()
            & (F.col("alfabetizado") != (F.col("proficiencia") >= F.lit(SAEB_CORTE_ALFABETIZACAO)).cast("int"))
        ),
        "microdado:ausente_com_proficiencia": (
            (F.col("presenca") == 0) & F.col("proficiencia").isNotNull()
        ),
        "microdado:ausente_com_peso": (
            (F.col("presenca") == 0) & F.col("peso_aluno").isNotNull()
        ),
        "microdado:ausente_alfabetizado": (
            (F.col("presenca") == 0) & (F.col("alfabetizado") == 1)
        ),
    }
    fora = _contagens(aluno_df, condicoes)
    return [
        Verificacao(nome, "aluno", SEVERIDADE_ERRO, float(fora[nome]), 0.0,
                    fora[nome] == 0, " linha(s)")
        for nome in sorted(condicoes)
    ]


def validate_gold(gold_df: DataFrame, tables: dict) -> list:
    """Roda o gate da Gold, loga o relatório e interrompe em caso de ERROR."""
    verificacoes = checar_estrutura_gold(gold_df, tables)
    total_gold = next(v.observado for v in verificacoes if v.nome == "volume_minimo")
    verificacoes += checar_consistencia_entre_tabelas(gold_df, int(total_gold))
    verificacoes += checar_coerencia_microdado(tables.get("avaliacao_alfabetizacao_aluno"))

    log_relatorio(verificacoes, "Gold / alfabetizacao_analise_output")
    aplicar_gate(verificacoes, "Gold")
    return verificacoes


def write_gold(df: DataFrame, entity: str) -> None:
    path = GOLD_PATH % entity
    partition_cols = ["ano"] if "ano" in df.columns else []

    rows = df.count()
    cols = len(df.columns)

    log.info("=" * 70)
    log.info(f"Gravando Gold: {entity}")
    log.info(f"Destino: {path}")
    log.info(f"shape final Gold=({rows}, {cols})")
    log.info(f"partition={partition_cols or 'nenhuma'}")
    log.info("=" * 70)

    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(path)

    log.info("=" * 70)
    log.info(f"  -> Gold gravado em {path}")
    log.info("=" * 70)


def main() -> None:
    log.info("=" * 70)
    log.info("Iniciando ETL da camada Gold — Métricas de Alfabetização")
    log.info(f"Bucket: {BUCKET}")
    log.info("=" * 70)

    silver_tables = load_silver_tables()

    missing = [e for e in REQUIRED_ENTITIES if e not in silver_tables]
    if missing:
        raise RuntimeError(
            f"Tabelas Silver obrigatórias ausentes: {missing}. "
            "Execute o ETL Silver antes do ETL Gold."
        )

    now = datetime.now(timezone.utc)
    gold_df = unify_gold_table(silver_tables).cache()

    # O gate roda antes da escrita: Gold reprovada não chega ao S3 nem ao crawler.
    validate_gold(gold_df, silver_tables)

    gold_df = gold_df.withColumn("_gold_processing_date", F.lit(now.strftime("%Y-%m-%d")))
    gold_df = gold_df.withColumn("_gold_processing_timestamp", F.lit(now.strftime("%Y%m%d_%H%M%S")))
    gold_df = gold_df.withColumn("_gold_source_bucket", F.lit(BUCKET))
    gold_df = gold_df.withColumn("_pipeline_stage", F.lit("gold"))

    write_gold(gold_df, GOLD_TABLE)

    log.info("=" * 70)
    log.info("ETL Gold concluído com sucesso.")
    log.info("=" * 70)
    job.commit()


if __name__ == "__main__":
    bootstrap_glue()
    main()
