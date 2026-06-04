"""
================================================================================
  TOOL USAGE PLATFORM — Gold Pipeline: Tablón Consolidado
  gold/build_dashboard_table.py

  Construye la tabla gold de alto impacto para el dashboard de uso de
  herramientas corporativas. Este tablón es la fuente única de verdad
  para reportes ejecutivos y análisis operativos.

  Lógica de consolidación:
    1. Base: todos los colaboradores activos del maestro
    2. Cross-join controlado con las 13 herramientas (1 fila por colaborador-herramienta)
    3. Enriquecimiento con uso real de herramientas (Silver canónico)
    4. Enriquecimiento con ausencias (para contextualizar 0 uso)
    5. Cálculo de KPIs y métricas derivadas de negocio
    6. Clasificación de uso (Alto, Medio, Bajo, Sin uso, Ausente)

  Tabla destino: {catalog}.gold.tool_usage_dashboard
  Partición    : period_year_month

  Parámetros del Job:
    --year_month : período YYYY-MM
================================================================================
"""

import sys
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, BooleanType, TimestampType
)

sys.path.insert(0, "/Workspace/Repos/tool_usage_platform")

from config.tools_config import TOOL_SOURCES, STORAGE_CONFIG
from utils.pipeline_utils import (
    get_logger, get_spark_session, pipeline_step,
    overwrite_partition, optimize_and_zorder, vacuum_table
)

logger = get_logger("gold.build_dashboard_table")

PIPELINE_NAME = "gold_build_dashboard"
CATALOG = STORAGE_CONFIG["catalog"]
SILVER_SCHEMA = STORAGE_CONFIG["silver_schema"]
GOLD_SCHEMA = STORAGE_CONFIG["gold_schema"]
TABLE_NAME = "tool_usage_dashboard"
TARGET_PATH = f"{STORAGE_CONFIG['gold_path']}/{TABLE_NAME}"

# Umbrales de clasificación de uso (días activos en el mes)
USAGE_CLASSIFICATION = {
    "ALTO":    (15, 31),   # 15+ días activos
    "MEDIO":   (7,  14),   # 7-14 días activos
    "BAJO":    (1,   6),   # 1-6 días activos
    "SIN_USO": (0,   0),   # 0 días activos (pero presente)
    "AUSENTE": (-1, -1),   # Colaborador ausente ese mes
}

# Meses de trabajo hábiles estimados para el cálculo de utilización
WORKING_DAYS_IN_MONTH = 22


# ─────────────────────────────────────────────
#  CARGA DE CAPAS SILVER
# ─────────────────────────────────────────────

@pipeline_step("load_silver_workers_master")
def load_silver_master(spark: SparkSession, year_month: str) -> DataFrame:
    """Carga el maestro de trabajadores Silver, solo colaboradores activos."""
    df = (
        spark.table(f"{CATALOG}.{SILVER_SCHEMA}.workers_master_clean")
        .filter(F.col("period_year_month") == year_month)
        .filter(F.col("is_active") == True)
    )
    count = df.count()
    logger.info(f"Colaboradores activos cargados: {count:,}")
    if count == 0:
        raise ValueError(f"Sin colaboradores activos en Silver para {year_month}")
    return df


@pipeline_step("load_silver_tool_usage")
def load_silver_tool_usage(spark: SparkSession, year_month: str) -> DataFrame:
    """Carga el uso canónico de herramientas Silver."""
    df = (
        spark.table(f"{CATALOG}.{SILVER_SCHEMA}.tool_usage_canonical")
        .filter(F.col("period_year_month") == year_month)
    )
    count = df.count()
    logger.info(f"Registros de uso de herramientas: {count:,}")
    return df


@pipeline_step("load_silver_absences")
def load_silver_absences(spark: SparkSession, year_month: str) -> DataFrame:
    """
    Carga ausencias Silver y las agrega por colaborador:
    - total días ausentes en el mes
    - tipos de ausencia (para contexto)
    - flag de ausencia completa del mes
    """
    try:
        raw_df = (
            spark.table(f"{CATALOG}.{SILVER_SCHEMA}.workers_absence_clean")
            .filter(F.col("period_year_month") == year_month)
        )
    except Exception:
        logger.warning("Tabla de ausencias no disponible. Continuando sin datos de ausencia.")
        return spark.createDataFrame([], StructType([
            StructField("employee_id", StringType()),
            StructField("total_absent_days", IntegerType()),
            StructField("absence_categories", StringType()),
            StructField("is_full_month_absent", BooleanType()),
            StructField("has_any_absence", BooleanType()),
            StructField("period_year_month", StringType()),
        ]))

    # Agregar por colaborador: múltiples ausencias en el mes → consolidar
    aggregated = (
        raw_df
        .groupBy("employee_id", "period_year_month")
        .agg(
            F.sum("days_absent_in_month").cast(IntegerType()).alias("total_absent_days"),
            F.max("full_month_absent").cast(BooleanType()).alias("is_full_month_absent"),
            # Lista de categorías únicas de ausencia (ej: "VACACIONES, DESCANSO_MEDICO")
            F.concat_ws(", ",
                F.collect_set(F.col("absence_category"))
            ).alias("absence_categories"),
            F.count("*").cast(IntegerType()).alias("absence_record_count"),
        )
        .withColumn("has_any_absence", F.lit(True))
    )

    count = aggregated.count()
    logger.info(f"Colaboradores con ausencias: {count:,}")
    return aggregated


# ─────────────────────────────────────────────
#  CONSTRUCCIÓN DEL TABLÓN GOLD
# ─────────────────────────────────────────────

@pipeline_step("build_tool_catalog")
def build_tool_catalog(spark: SparkSession) -> DataFrame:
    """
    Crea un DataFrame con el catálogo de las 13 herramientas.
    Se usará para hacer cross-join garantizando 1 fila por colaborador-herramienta.
    """
    tool_rows = [
        (cfg.tool_id, cfg.tool_name)
        for cfg in TOOL_SOURCES.values()
    ]
    schema = StructType([
        StructField("tool_id", StringType()),
        StructField("tool_name", StringType()),
    ])
    df = spark.createDataFrame(tool_rows, schema)
    logger.info(f"Catálogo de herramientas: {df.count()} herramientas")
    return df


@pipeline_step("cross_join_employees_tools")
def build_employee_tool_base(
    workers_df: DataFrame,
    tools_df: DataFrame,
    year_month: str,
) -> DataFrame:
    """
    Genera la base cartesiana: 1 fila por (empleado × herramienta).
    Esta es la base completa que garantiza que todos los colaboradores
    aparezcan para todas las herramientas, incluso sin uso.
    
    Tamaño esperado: N_empleados × 13 herramientas
    """
    # Columnas del maestro que necesitamos en Gold
    master_cols = [
        "employee_id", "full_name", "email",
        "company", "business_unit", "cost_center",
        "department", "sub_department",
        "job_title", "job_level",
        "manager_id", "manager_name",
        "country", "city", "location",
        "contract_type", "hire_date",
        "seniority_years", "seniority_band",
        "gender", "generation",
        "period_year_month", "period_year", "period_month",
    ]
    existing_master_cols = [c for c in master_cols if c in workers_df.columns]
    slim_workers = workers_df.select(*existing_master_cols)

    # Cross join para base cartesiana
    base_df = slim_workers.crossJoin(
        tools_df.select("tool_id", "tool_name")
    ).withColumn("_base_period", F.lit(year_month))

    count = base_df.count()
    logger.info(f"Base cartesiana (empleado × herramienta): {count:,} filas")
    return base_df


@pipeline_step("enrich_with_usage")
def enrich_with_usage(base_df: DataFrame, usage_df: DataFrame) -> DataFrame:
    """
    Hace join de la base cartesiana con el uso real de herramientas.
    Registros sin match → uso = 0 (colaborador no usó la herramienta).
    """
    usage_slim = usage_df.select(
        "employee_id", "tool_id",
        "total_active_days", "total_sessions",
        "primary_metric_name", "primary_metric_value",
        "secondary_metric_name", "secondary_metric_value",
        "all_metrics_json",
        "has_any_usage",
        "period_year_month",
    )

    enriched = (
        base_df.alias("base")
        .join(
            usage_slim.alias("usage"),
            on=[
                F.col("base.employee_id") == F.col("usage.employee_id"),
                F.col("base.tool_id") == F.col("usage.tool_id"),
            ],
            how="left",
        )
        # Rellenar nulos de uso con 0
        .withColumn("total_active_days",
            F.coalesce(F.col("usage.total_active_days"), F.lit(0.0)))
        .withColumn("total_sessions",
            F.coalesce(F.col("usage.total_sessions"), F.lit(0.0)))
        .withColumn("primary_metric_name",
            F.col("usage.primary_metric_name"))
        .withColumn("primary_metric_value",
            F.coalesce(F.col("usage.primary_metric_value"), F.lit(0.0)))
        .withColumn("secondary_metric_name",
            F.col("usage.secondary_metric_name"))
        .withColumn("secondary_metric_value",
            F.coalesce(F.col("usage.secondary_metric_value"), F.lit(0.0)))
        .withColumn("all_metrics_json",
            F.coalesce(F.col("usage.all_metrics_json"), F.lit("{}")))
        .withColumn("has_any_usage",
            F.coalesce(F.col("usage.has_any_usage"), F.lit(False)))
        .drop("usage.employee_id", "usage.tool_id", "usage.period_year_month")
    )

    logger.info(f"Post-enriquecimiento de uso: {enriched.count():,} filas")
    return enriched


@pipeline_step("enrich_with_absences")
def enrich_with_absences(enriched_df: DataFrame, absence_df: DataFrame) -> DataFrame:
    """
    Incorpora datos de ausencias por colaborador.
    Si un colaborador estuvo ausente, se contextualiza su uso.
    """
    if absence_df.count() == 0:
        logger.warning("Sin datos de ausencias. Continuando con defaults.")
        return (
            enriched_df
            .withColumn("total_absent_days", F.lit(0).cast(IntegerType()))
            .withColumn("is_full_month_absent", F.lit(False))
            .withColumn("has_any_absence", F.lit(False))
            .withColumn("absence_categories", F.lit(None).cast(StringType()))
            .withColumn("absence_record_count", F.lit(0).cast(IntegerType()))
        )

    absence_slim = absence_df.select(
        F.col("employee_id").alias("abs_employee_id"),
        "total_absent_days",
        "is_full_month_absent",
        "absence_categories",
        "absence_record_count",
        "has_any_absence",
    )

    result = (
        enriched_df.alias("e")
        .join(
            absence_slim.alias("a"),
            on=F.col("e.employee_id") == F.col("a.abs_employee_id"),
            how="left",
        )
        .withColumn("total_absent_days",
            F.coalesce(F.col("a.total_absent_days"), F.lit(0)).cast(IntegerType()))
        .withColumn("is_full_month_absent",
            F.coalesce(F.col("a.is_full_month_absent"), F.lit(False)))
        .withColumn("has_any_absence",
            F.coalesce(F.col("a.has_any_absence"), F.lit(False)))
        .withColumn("absence_categories",
            F.col("a.absence_categories"))
        .withColumn("absence_record_count",
            F.coalesce(F.col("a.absence_record_count"), F.lit(0)).cast(IntegerType()))
        .drop("a.abs_employee_id")
    )

    logger.info(f"Post-enriquecimiento de ausencias: {result.count():,} filas")
    return result


@pipeline_step("calculate_kpis")
def calculate_kpis(df: DataFrame) -> DataFrame:
    """
    Calcula todos los KPIs y métricas derivadas de negocio para el dashboard.

    KPIs calculados:
    ─────────────────────────────────────────────────────────────────
    usage_classification    : ALTO / MEDIO / BAJO / SIN_USO / AUSENTE
    utilization_rate_pct    : % días activos vs días hábiles del mes
    effective_working_days  : días hábiles disponibles (descontando ausencias)
    adjusted_utilization_pct: utilización sobre días efectivos disponibles
    is_licensed_user        : si aparece en el reporte de la herramienta
    usage_score             : score 0-100 normalizado de uso
    usage_consistency_score : (future use) estabilidad del uso en el mes
    ─────────────────────────────────────────────────────────────────
    """
    # Días hábiles efectivos (restando ausencias)
    df = df.withColumn(
        "effective_working_days",
        F.greatest(
            F.lit(WORKING_DAYS_IN_MONTH) - F.col("total_absent_days"),
            F.lit(0)
        ).cast(IntegerType())
    )

    # Tasa de utilización base (sobre días hábiles totales del mes)
    df = df.withColumn(
        "utilization_rate_pct",
        F.when(
            F.col("total_active_days") > 0,
            F.round(
                (F.col("total_active_days") / F.lit(WORKING_DAYS_IN_MONTH)) * 100, 1
            )
        ).otherwise(F.lit(0.0))
    )

    # Tasa de utilización ajustada (sobre días efectivos)
    df = df.withColumn(
        "adjusted_utilization_pct",
        F.when(
            F.col("effective_working_days") > 0,
            F.round(
                (F.col("total_active_days") / F.col("effective_working_days")) * 100, 1
            )
        ).otherwise(F.lit(None).cast(DoubleType()))
    )

    # Clasificación de uso (el colaborador ausente tiene prioridad)
    df = df.withColumn(
        "usage_classification",
        F.when(
            F.col("is_full_month_absent"), F.lit("AUSENTE")
        ).when(
            F.col("total_active_days") >= 15, F.lit("ALTO")
        ).when(
            F.col("total_active_days") >= 7,  F.lit("MEDIO")
        ).when(
            F.col("total_active_days") >= 1,  F.lit("BAJO")
        ).otherwise(
            F.when(F.col("has_any_absence"), F.lit("AUSENTE_PARCIAL"))
             .otherwise(F.lit("SIN_USO"))
        )
    )

    # Indicadores adicionales
    df = df.withColumn(
        "is_licensed_user",
        F.col("has_any_usage").cast(BooleanType())
    )

    # Usage score: escala 0-100 basado en active_days
    df = df.withColumn(
        "usage_score",
        F.least(
            F.round(
                (F.col("total_active_days") / F.lit(WORKING_DAYS_IN_MONTH)) * 100, 0
            ),
            F.lit(100.0)
        )
    )

    # Flag de riesgo: pagando licencia pero sin uso (y sin ausencia válida)
    df = df.withColumn(
        "is_at_risk_no_usage",
        (
            F.col("usage_classification").isin("SIN_USO") &
            ~F.col("has_any_absence")
        ).cast(BooleanType())
    )

    # Días de brecha (cuántos días faltaron para llegar a uso "Alto")
    df = df.withColumn(
        "days_gap_to_high_usage",
        F.greatest(
            F.lit(15) - F.col("total_active_days").cast(IntegerType()),
            F.lit(0)
        )
    )

    return df


@pipeline_step("add_rankings")
def add_rankings(df: DataFrame) -> DataFrame:
    """
    Agrega rankings relativos dentro de cada herramienta y departamento
    para facilitar comparaciones en el dashboard.
    """
    # Ranking global por herramienta (por active_days)
    w_tool = Window.partitionBy("tool_id", "period_year_month") \
        .orderBy(F.col("total_active_days").desc())

    # Ranking dentro del departamento × herramienta
    w_dept_tool = Window.partitionBy("tool_id", "department", "period_year_month") \
        .orderBy(F.col("total_active_days").desc())

    # Percentil de uso en la herramienta
    w_tool_all = Window.partitionBy("tool_id", "period_year_month")

    df = (
        df
        .withColumn("rank_in_tool", F.rank().over(w_tool))
        .withColumn("rank_in_dept_tool", F.rank().over(w_dept_tool))
        .withColumn(
            "tool_active_users_count",
            F.sum(F.col("has_any_usage").cast("int")).over(w_tool_all)
        )
        .withColumn(
            "tool_total_employees",
            F.count("*").over(w_tool_all)
        )
        .withColumn(
            "tool_adoption_rate_pct",
            F.round(
                (F.col("tool_active_users_count") / F.col("tool_total_employees")) * 100, 1
            )
        )
    )

    return df


@pipeline_step("add_comparative_metrics")
def add_comparative_metrics(df: DataFrame) -> DataFrame:
    """
    Agrega métricas comparativas respecto al promedio del departamento
    y la empresa para análisis de benchmarking.
    """
    # Promedio de active_days por herramienta × empresa
    w_company_tool = Window.partitionBy("company", "tool_id", "period_year_month")
    # Promedio de active_days por herramienta × departamento
    w_dept_tool = Window.partitionBy("department", "tool_id", "period_year_month")

    df = (
        df
        .withColumn(
            "avg_active_days_company",
            F.round(F.avg("total_active_days").over(w_company_tool), 1)
        )
        .withColumn(
            "avg_active_days_dept",
            F.round(F.avg("total_active_days").over(w_dept_tool), 1)
        )
        .withColumn(
            "vs_company_avg_days",
            F.round(F.col("total_active_days") - F.col("avg_active_days_company"), 1)
        )
        .withColumn(
            "vs_dept_avg_days",
            F.round(F.col("total_active_days") - F.col("avg_active_days_dept"), 1)
        )
        # Etiqueta de posición relativa
        .withColumn(
            "performance_vs_company",
            F.when(F.col("vs_company_avg_days") > 3, F.lit("SOBRE_PROMEDIO"))
             .when(F.col("vs_company_avg_days") < -3, F.lit("BAJO_PROMEDIO"))
             .otherwise(F.lit("EN_PROMEDIO"))
        )
    )

    return df


@pipeline_step("finalize_gold_schema")
def finalize_gold_schema(df: DataFrame, year_month: str) -> DataFrame:
    """
    Define el esquema final del tablón Gold con todas las columnas
    organizadas por categoría para facilitar el uso en Power BI / Tableau.
    """
    # Columnas finales en orden lógico para el dashboard
    gold_columns = [
        # ── Identificación del colaborador ──
        "employee_id",
        "full_name",
        "email",

        # ── Dimensiones organizacionales ──
        "company",
        "business_unit",
        "cost_center",
        "department",
        "sub_department",
        "job_title",
        "job_level",
        "manager_id",
        "manager_name",
        "country",
        "city",
        "location",

        # ── Perfil del colaborador ──
        "contract_type",
        "hire_date",
        "seniority_years",
        "seniority_band",
        "gender",
        "generation",

        # ── Identificación de la herramienta ──
        "tool_id",
        "tool_name",

        # ── Métricas de uso ──
        "total_active_days",
        "total_sessions",
        "primary_metric_name",
        "primary_metric_value",
        "secondary_metric_name",
        "secondary_metric_value",
        "all_metrics_json",
        "has_any_usage",
        "is_licensed_user",

        # ── KPIs calculados ──
        "usage_classification",
        "utilization_rate_pct",
        "effective_working_days",
        "adjusted_utilization_pct",
        "usage_score",
        "is_at_risk_no_usage",
        "days_gap_to_high_usage",

        # ── Ausencias ──
        "total_absent_days",
        "is_full_month_absent",
        "has_any_absence",
        "absence_categories",
        "absence_record_count",

        # ── Rankings y comparativas ──
        "rank_in_tool",
        "rank_in_dept_tool",
        "tool_active_users_count",
        "tool_total_employees",
        "tool_adoption_rate_pct",
        "avg_active_days_company",
        "avg_active_days_dept",
        "vs_company_avg_days",
        "vs_dept_avg_days",
        "performance_vs_company",

        # ── Período ──
        "period_year_month",
        "period_year",
        "period_month",

        # ── Metadatos ──
        F.current_timestamp().alias("_gold_processed_at"),
        F.lit(PIPELINE_NAME).alias("_gold_pipeline"),
    ]

    # Filtrar columnas que existen en el DataFrame
    existing = {c: c for c in df.columns}
    final_cols = []
    for col in gold_columns:
        if isinstance(col, str):
            if col in existing:
                final_cols.append(col)
            else:
                logger.warning(f"Columna Gold '{col}' no encontrada. Se omite.")
        else:
            final_cols.append(col)  # Expresión directa

    result = df.select(*final_cols)
    logger.info(f"Esquema Gold final: {len(result.columns)} columnas | {result.count():,} filas")
    return result


# ─────────────────────────────────────────────
#  ESCRITURA GOLD
# ─────────────────────────────────────────────

@pipeline_step("write_gold_dashboard_table")
def write_gold_dashboard_table(
    spark: SparkSession, df: DataFrame, year_month: str
) -> None:
    """
    Persiste el tablón Gold como tabla Delta particionada por período.
    Optimiza con ZORDER para las columnas más filtradas en el dashboard.
    """
    logger.info(
        f"Escribiendo {CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME} | "
        f"filas={df.count():,}"
    )

    overwrite_partition(
        df=df,
        target_path=TARGET_PATH,
        partition_cols=["period_year_month"],
        catalog=CATALOG,
        schema=GOLD_SCHEMA,
        table_name=TABLE_NAME,
    )

    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME} IS
        'Gold: Tablón consolidado de uso de herramientas corporativas.
         1 fila por (colaborador × herramienta × mes).
         Incluye KPIs, clasificación de uso, ausencias y rankings.
         Fuente para dashboard ejecutivo de adopción tecnológica.
         Particionado por period_year_month.'
    """)

    # OPTIMIZE + ZORDER en las columnas más usadas como filtro en el dashboard
    optimize_and_zorder(
        spark, CATALOG, GOLD_SCHEMA, TABLE_NAME,
        zorder_cols=["employee_id", "tool_id", "department", "usage_classification"]
    )

    # Vacuum: retener 30 días de historial
    vacuum_table(spark, CATALOG, GOLD_SCHEMA, TABLE_NAME, retention_hours=720)

    logger.info(f"✔ Gold dashboard table actualizada y optimizada")


# ─────────────────────────────────────────────
#  VALIDACIÓN POST-GOLD
# ─────────────────────────────────────────────

@pipeline_step("validate_gold_table")
def validate_gold_table(spark: SparkSession, year_month: str) -> None:
    """
    Validaciones post-escritura para garantizar integridad del tablón Gold.
    """
    gold_df = (
        spark.table(f"{CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}")
        .filter(F.col("period_year_month") == year_month)
    )

    total_rows = gold_df.count()
    total_employees = gold_df.select("employee_id").distinct().count()
    total_tools = gold_df.select("tool_id").distinct().count()
    expected_rows = total_employees * len(TOOL_SOURCES)

    logger.info(f"\n{'─'*50}")
    logger.info(f"  VALIDACIÓN GOLD | {year_month}")
    logger.info(f"  Total filas     : {total_rows:,}")
    logger.info(f"  Empleados       : {total_employees:,}")
    logger.info(f"  Herramientas    : {total_tools} / {len(TOOL_SOURCES)} esperadas")
    logger.info(f"  Filas esperadas : {expected_rows:,}")
    logger.info(f"  Diferencia      : {total_rows - expected_rows:,}")

    # Distribución por clasificación
    dist = (
        gold_df.groupBy("usage_classification")
        .count()
        .orderBy(F.col("count").desc())
        .collect()
    )
    logger.info(f"\n  Distribución de uso:")
    for row in dist:
        pct = (row["count"] / total_rows * 100) if total_rows > 0 else 0
        logger.info(f"    {row['usage_classification']:20s}: {row['count']:>8,} ({pct:.1f}%)")

    # Adopción por herramienta
    adoption = (
        gold_df.groupBy("tool_id", "tool_name")
        .agg(
            F.avg("tool_adoption_rate_pct").alias("adoption_pct"),
            F.sum(F.col("is_at_risk_no_usage").cast("int")).alias("at_risk_users"),
        )
        .orderBy(F.col("adoption_pct").desc())
        .collect()
    )
    logger.info(f"\n  Adopción por herramienta:")
    for row in adoption:
        logger.info(
            f"    [{row['tool_id']}] {row['tool_name']:30s}: "
            f"{row['adoption_pct']:.1f}% | "
            f"sin_uso_riesgo={row['at_risk_users']}"
        )
    logger.info(f"{'─'*50}\n")


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main(spark: SparkSession, year_month: str) -> None:
    logger.info(f"\n{'═'*60}")
    logger.info(f"  GOLD PIPELINE — DASHBOARD TABLE")
    logger.info(f"  Período : {year_month}")
    logger.info(f"  Destino : {CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}")
    logger.info(f"{'═'*60}\n")

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_SCHEMA}")

    # 1. Cargar capas Silver
    master_df  = load_silver_master(spark, year_month)
    usage_df   = load_silver_tool_usage(spark, year_month)
    absence_df = load_silver_absences(spark, year_month)
    tools_df   = build_tool_catalog(spark)

    # 2. Construir base cartesiana
    base_df = build_employee_tool_base(master_df, tools_df, year_month)

    # 3. Enriquecer con uso y ausencias
    enriched_df    = enrich_with_usage(base_df, usage_df)
    with_absence_df = enrich_with_absences(enriched_df, absence_df)

    # 4. Calcular KPIs y métricas
    kpi_df     = calculate_kpis(with_absence_df)
    ranked_df  = add_rankings(kpi_df)
    compared_df = add_comparative_metrics(ranked_df)

    # 5. Esquema final
    gold_df = finalize_gold_schema(compared_df, year_month)

    # 6. Escribir en Gold
    write_gold_dashboard_table(spark, gold_df, year_month)

    # 7. Validar
    validate_gold_table(spark, year_month)

    logger.info(f"✔ Gold Pipeline completado para {year_month}")


if __name__ == "__main__":
    spark = get_spark_session(PIPELINE_NAME)
    try:
        year_month_param = dbutils.widgets.get("year_month")  # noqa: F821
    except Exception:
        year_month_param = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m")

    main(spark, year_month_param)