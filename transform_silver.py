"""
================================================================================
  TOOL USAGE PLATFORM — Silver Pipeline
  silver/transform_to_silver.py

  Transforma y estandariza los datos de Bronze hacia Silver:
  - Consolida las 13 fuentes en un esquema canónico de uso de herramientas
  - Limpia y normaliza el maestro de trabajadores
  - Procesa y enriquece la base de ausencias
  - Aplica reglas de calidad y estandarización de negocio
  - Resuelve y estandariza IDs de empleados entre fuentes

  Parámetros del Job:
    --year_month  : período YYYY-MM
    --layers      : "all" | "tools" | "master" | "absence"

  Tablas destino:
    {catalog}.silver.tool_usage_canonical   — uso de herramientas estandarizado
    {catalog}.silver.workers_master_clean   — maestro limpio
    {catalog}.silver.workers_absence_clean  — ausencias limpias
================================================================================
"""

import sys
import re
from datetime import datetime
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, BooleanType, TimestampType, DateType
)

sys.path.insert(0, "/Workspace/Repos/tool_usage_platform")

from config.tools_config import TOOL_SOURCES, STORAGE_CONFIG, DQ_CONFIG, ToolSourceConfig
from utils.pipeline_utils import (
    get_logger, get_spark_session, pipeline_step,
    add_audit_columns, DataQualityReport,
    overwrite_partition, upsert_delta_table,
    optimize_and_zorder, table_exists
)

logger = get_logger("silver.transform_to_silver")

PIPELINE_NAME = "silver_transform"
CATALOG = STORAGE_CONFIG["catalog"]
BRONZE_SCHEMA = STORAGE_CONFIG["bronze_schema"]
SILVER_SCHEMA = STORAGE_CONFIG["silver_schema"]


# ─────────────────────────────────────────────
#  SILVER: MAESTRO DE TRABAJADORES
# ─────────────────────────────────────────────

@pipeline_step("silver_workers_master")
def transform_workers_master(spark: SparkSession, year_month: str) -> DataFrame:
    """
    Transforma el maestro de trabajadores Bronze → Silver.
    Aplica reglas de negocio, tipado y enriquecimiento.
    """
    bronze_df = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.workers_master") \
        .filter(F.col("period_year_month") == year_month)

    if bronze_df.count() == 0:
        raise ValueError(f"Sin datos en Bronze workers_master para {year_month}")

    silver_df = (
        bronze_df
        # IDs y claves
        .withColumn("employee_id",     F.upper(F.trim(F.col("raw_employee_id"))))
        .withColumn("document_id",     F.upper(F.trim(F.col("raw_document_id"))))
        .withColumn("document_type",   F.upper(F.trim(F.col("raw_document_type"))))

        # Datos personales
        .withColumn("full_name",
            F.initcap(F.trim(F.col("raw_full_name"))))
        .withColumn("email",
            F.lower(F.trim(F.col("raw_email"))))
        .withColumn("gender",
            F.upper(F.trim(F.col("raw_gender"))))
        .withColumn("generation",
            F.upper(F.trim(F.col("raw_generation"))))

        # Estructura organizacional
        .withColumn("company",         F.upper(F.trim(F.col("raw_company"))))
        .withColumn("business_unit",   F.upper(F.trim(F.col("raw_business_unit"))))
        .withColumn("cost_center",     F.upper(F.trim(F.col("raw_cost_center"))))
        .withColumn("department",      F.upper(F.trim(F.col("raw_department"))))
        .withColumn("sub_department",  F.upper(F.trim(F.col("raw_sub_department"))))
        .withColumn("job_title",       F.initcap(F.trim(F.col("raw_job_title"))))
        .withColumn("job_level",       F.upper(F.trim(F.col("raw_job_level"))))
        .withColumn("manager_id",      F.upper(F.trim(F.col("raw_manager_id"))))
        .withColumn("manager_name",    F.initcap(F.trim(F.col("raw_manager_name"))))

        # Geografía
        .withColumn("country",         F.upper(F.trim(F.col("raw_country"))))
        .withColumn("city",            F.initcap(F.trim(F.col("raw_city"))))
        .withColumn("location",        F.upper(F.trim(F.col("raw_location"))))

        # Contractual
        .withColumn("contract_type",   F.upper(F.trim(F.col("raw_contract_type"))))
        .withColumn("hire_date",
            F.coalesce(
                F.to_date(F.col("raw_hire_date"), "yyyy-MM-dd"),
                F.to_date(F.col("raw_hire_date"), "dd/MM/yyyy"),
                F.to_date(F.col("raw_hire_date"), "dd-MM-yyyy"),
            ).cast(DateType()))

        # Antigüedad en años (calculada)
        .withColumn("seniority_years",
            F.round(
                F.datediff(F.current_date(), F.col("hire_date")) / 365.25, 1
            ))
        .withColumn("seniority_band",
            F.when(F.col("seniority_years") < 1,   F.lit("< 1 año"))
             .when(F.col("seniority_years") < 3,   F.lit("1-3 años"))
             .when(F.col("seniority_years") < 5,   F.lit("3-5 años"))
             .when(F.col("seniority_years") < 10,  F.lit("5-10 años"))
             .otherwise(F.lit("> 10 años")))

        # Estado
        .withColumn("is_active",
            F.upper(F.trim(F.col("raw_status"))).isin(
                ["ACTIVO", "ACTIVE", "A", "1", "YES", "SI"]
            ).cast(BooleanType()))

        # Período
        .withColumn("period_year_month", F.col("period_year_month"))
        .withColumn("period_year",       F.col("period_year"))
        .withColumn("period_month",      F.col("period_month"))
    )

    # Selección final de columnas Silver
    silver_cols = [
        "employee_id", "document_id", "document_type",
        "full_name", "email", "gender", "generation",
        "company", "business_unit", "cost_center",
        "department", "sub_department",
        "job_title", "job_level",
        "manager_id", "manager_name",
        "country", "city", "location",
        "contract_type", "hire_date",
        "seniority_years", "seniority_band",
        "is_active",
        "period_year_month", "period_year", "period_month",
        "_ingested_at", "_source_name", "_pipeline_name",
    ]

    # Preservar solo columnas que existen
    existing_cols = [c for c in silver_cols if c in silver_df.columns]
    silver_df = silver_df.select(*existing_cols)

    # Agregar metadatos Silver
    silver_df = (
        silver_df
        .withColumn("_silver_processed_at", F.current_timestamp())
        .withColumn("_silver_pipeline", F.lit(PIPELINE_NAME))
    )

    rows = silver_df.count()
    logger.info(f"Workers master Silver: {rows:,} filas")
    return silver_df


@pipeline_step("write_silver_workers_master")
def write_silver_workers_master(
    spark: SparkSession, df: DataFrame, year_month: str
) -> None:
    table_name = "workers_master_clean"
    target_path = f"{STORAGE_CONFIG['silver_path']}/{table_name}"

    overwrite_partition(
        df=df, target_path=target_path,
        partition_cols=["period_year_month"],
        catalog=CATALOG, schema=SILVER_SCHEMA, table_name=table_name,
    )
    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SILVER_SCHEMA}.{table_name} IS
        'Silver: Maestro de trabajadores limpio y estandarizado.
         IDs normalizados, fechas tipadas, antigüedad calculada.'
    """)
    optimize_and_zorder(spark, CATALOG, SILVER_SCHEMA, table_name,
                        ["employee_id", "department"])
    logger.info(f"✔ Silver workers_master_clean actualizado")


# ─────────────────────────────────────────────
#  SILVER: AUSENCIAS
# ─────────────────────────────────────────────

@pipeline_step("silver_workers_absence")
def transform_workers_absence(spark: SparkSession, year_month: str) -> DataFrame:
    """Transforma ausencias Bronze → Silver con agregaciones por empleado."""
    bronze_df = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.workers_absence") \
        .filter(F.col("period_year_month") == year_month)

    if bronze_df.count() == 0:
        logger.warning(f"Sin ausencias en Bronze para {year_month}. Creando DataFrame vacío.")
        return spark.createDataFrame([], _get_absence_silver_schema())

    silver_df = (
        bronze_df
        .withColumn("employee_id", F.upper(F.trim(F.col("raw_employee_id"))))
        .withColumn("employee_name", F.initcap(F.trim(F.col("raw_employee_name"))))
        .withColumn("absence_type", F.upper(F.trim(F.col("raw_absence_type"))))
        .withColumn("absence_category", F.upper(F.trim(F.col("raw_absence_category"))))
        .withColumn("absence_subtype", F.upper(F.trim(F.col("raw_absence_subtype"))))
        .withColumn("start_date",
            F.coalesce(
                F.to_date(F.col("raw_start_date"), "yyyy-MM-dd"),
                F.to_date(F.col("raw_start_date"), "dd/MM/yyyy"),
            ).cast(DateType()))
        .withColumn("end_date",
            F.coalesce(
                F.to_date(F.col("raw_end_date"), "yyyy-MM-dd"),
                F.to_date(F.col("raw_end_date"), "dd/MM/yyyy"),
            ).cast(DateType()))
        .withColumn("calendar_days",
            F.coalesce(F.col("raw_calendar_days").cast("int"), F.lit(0)))
        .withColumn("working_days",
            F.coalesce(F.col("raw_working_days").cast("int"), F.lit(0)))
        .withColumn("days_absent_in_month",
            F.coalesce(F.col("raw_days_absent_in_month").cast("int"), F.lit(0)))
        .withColumn("full_month_absent", F.col("raw_full_month_absent").cast(BooleanType()))
        .withColumn("cost_center", F.upper(F.trim(F.col("raw_cost_center"))))
        .withColumn("department", F.upper(F.trim(F.col("raw_department"))))
        .withColumn("period_year_month", F.col("period_year_month"))
        .withColumn("period_year", F.col("period_year"))
        .withColumn("period_month", F.col("period_month"))
        .withColumn("_silver_processed_at", F.current_timestamp())
        .withColumn("_silver_pipeline", F.lit(PIPELINE_NAME))
    )

    # Selección final
    final_cols = [
        "employee_id", "employee_name",
        "absence_type", "absence_category", "absence_subtype",
        "start_date", "end_date",
        "calendar_days", "working_days", "days_absent_in_month",
        "full_month_absent",
        "cost_center", "department",
        "period_year_month", "period_year", "period_month",
        "_silver_processed_at", "_silver_pipeline",
    ]
    existing = [c for c in final_cols if c in silver_df.columns]
    return silver_df.select(*existing)


def _get_absence_silver_schema() -> StructType:
    return StructType([
        StructField("employee_id", StringType()),
        StructField("absence_category", StringType()),
        StructField("days_absent_in_month", IntegerType()),
        StructField("full_month_absent", BooleanType()),
        StructField("period_year_month", StringType()),
        StructField("period_year", IntegerType()),
        StructField("period_month", IntegerType()),
    ])


@pipeline_step("write_silver_workers_absence")
def write_silver_workers_absence(
    spark: SparkSession, df: DataFrame, year_month: str
) -> None:
    table_name = "workers_absence_clean"
    target_path = f"{STORAGE_CONFIG['silver_path']}/{table_name}"

    overwrite_partition(
        df=df, target_path=target_path,
        partition_cols=["period_year_month"],
        catalog=CATALOG, schema=SILVER_SCHEMA, table_name=table_name,
    )
    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SILVER_SCHEMA}.{table_name} IS
        'Silver: Ausencias de trabajadores limpias. Fechas tipadas, 
         categorías normalizadas, días en mes calculados.'
    """)
    optimize_and_zorder(spark, CATALOG, SILVER_SCHEMA, table_name,
                        ["employee_id", "absence_category"])
    logger.info(f"✔ Silver workers_absence_clean actualizado")


# ─────────────────────────────────────────────
#  SILVER: HERRAMIENTAS — ESQUEMA CANÓNICO
# ─────────────────────────────────────────────

def _get_tool_metric_cols(tool_cfg: ToolSourceConfig, available_cols: list[str]) -> list[str]:
    """Retorna las columnas de métricas disponibles para una fuente."""
    result = []
    for c in tool_cfg.usage_metric_cols:
        clean = re.sub(r"[^a-zA-Z0-9_]", "_", c).strip("_")
        # Match exacto o case-insensitive
        if clean in available_cols:
            result.append(clean)
        else:
            for ac in available_cols:
                if ac.lower() == clean.lower():
                    result.append(ac)
                    break
    return result


@pipeline_step("silver_tool_usage_canonical")
def transform_tool_usage(spark: SparkSession, year_month: str) -> DataFrame:
    """
    Lee todas las tablas Bronze de herramientas y las consolida
    en un esquema canónico Silver.

    Esquema canónico por registro:
        employee_id, tool_id, tool_name,
        total_active_days, total_sessions/logins, primary_metric_value,
        secondary_metric_value, usage_score (0-100), all metrics as JSON,
        period_year_month
    """
    all_dfs = []

    for tool_id, tool_cfg in TOOL_SOURCES.items():
        table_suffix = f"{tool_cfg.tool_id}_{tool_cfg.tool_name}".lower()
        table_suffix = re.sub(r"[^a-z0-9_]", "_", table_suffix)
        bronze_table = f"{CATALOG}.{BRONZE_SCHEMA}.tool_usage_{table_suffix}"

        if not table_exists(spark, CATALOG, BRONZE_SCHEMA, f"tool_usage_{table_suffix}"):
            logger.warning(f"[{tool_id}] Tabla Bronze no existe: {bronze_table}. Saltando.")
            continue

        bronze_df = (
            spark.table(bronze_table)
            .filter(F.col("period_year_month") == year_month)
        )

        if bronze_df.count() == 0:
            logger.warning(f"[{tool_id}] Sin datos para {year_month}. Saltando.")
            continue

        available_cols = bronze_df.columns
        metric_cols = _get_tool_metric_cols(tool_cfg, available_cols)

        logger.info(f"[{tool_id}] Métricas encontradas: {metric_cols}")

        # Columna de employee_id ya fue normalizada a raw_employee_id en Bronze
        silver_tool_df = bronze_df.withColumn(
            "employee_id", F.upper(F.trim(F.col("raw_employee_id")))
        )

        # Identificar columnas de active_days y logins/sessions
        active_days_col = next(
            (c for c in metric_cols if "active" in c.lower() and "day" in c.lower()), None
        )
        login_col = next(
            (c for c in metric_cols if any(k in c.lower() for k in ["login", "session", "count"])),
            None
        )

        # Castear métricas a Double
        for mc in metric_cols:
            silver_tool_df = silver_tool_df.withColumn(
                mc, F.col(mc).cast(DoubleType())
            )

        # total_active_days
        if active_days_col:
            silver_tool_df = silver_tool_df.withColumn(
                "total_active_days",
                F.least(
                    F.coalesce(F.col(active_days_col), F.lit(0.0)),
                    F.lit(float(DQ_CONFIG["max_active_days_per_month"]))
                )
            )
        else:
            silver_tool_df = silver_tool_df.withColumn("total_active_days", F.lit(None).cast(DoubleType()))

        # total_sessions
        if login_col:
            silver_tool_df = silver_tool_df.withColumn(
                "total_sessions",
                F.coalesce(F.col(login_col), F.lit(0.0))
            )
        else:
            silver_tool_df = silver_tool_df.withColumn("total_sessions", F.lit(None).cast(DoubleType()))

        # primary_metric: primera métrica del config
        if metric_cols:
            primary_col = metric_cols[0]
            silver_tool_df = silver_tool_df.withColumn(
                "primary_metric_name", F.lit(primary_col)
            ).withColumn(
                "primary_metric_value",
                F.coalesce(F.col(primary_col), F.lit(0.0))
            )
            secondary_col = metric_cols[1] if len(metric_cols) > 1 else None
            if secondary_col:
                silver_tool_df = silver_tool_df.withColumn(
                    "secondary_metric_name", F.lit(secondary_col)
                ).withColumn(
                    "secondary_metric_value",
                    F.coalesce(F.col(secondary_col), F.lit(0.0))
                )
            else:
                silver_tool_df = silver_tool_df \
                    .withColumn("secondary_metric_name", F.lit(None).cast(StringType())) \
                    .withColumn("secondary_metric_value", F.lit(None).cast(DoubleType()))
        else:
            silver_tool_df = silver_tool_df \
                .withColumn("primary_metric_name", F.lit(None).cast(StringType())) \
                .withColumn("primary_metric_value", F.lit(None).cast(DoubleType())) \
                .withColumn("secondary_metric_name", F.lit(None).cast(StringType())) \
                .withColumn("secondary_metric_value", F.lit(None).cast(DoubleType()))

        # Serializar todas las métricas como JSON para flexibilidad en Gold
        if metric_cols:
            metrics_map = F.create_map(
                *[item for mc in metric_cols
                  for item in (F.lit(mc), F.coalesce(F.col(mc), F.lit(0.0)).cast("string"))]
            )
            silver_tool_df = silver_tool_df.withColumn("all_metrics_json",
                F.to_json(metrics_map))
        else:
            silver_tool_df = silver_tool_df.withColumn("all_metrics_json", F.lit("{}"))

        # Flag de uso (activo = alguna métrica > 0)
        usage_check = F.lit(0.0)
        for mc in metric_cols:
            usage_check = usage_check + F.coalesce(F.col(mc), F.lit(0.0))

        silver_tool_df = silver_tool_df.withColumn(
            "has_any_usage", (usage_check > 0).cast(BooleanType())
        )

        # Selección canónica
        canonical_cols = [
            "employee_id",
            F.lit(tool_cfg.tool_id).alias("tool_id"),
            F.lit(tool_cfg.tool_name).alias("tool_name"),
            "total_active_days",
            "total_sessions",
            "primary_metric_name",
            "primary_metric_value",
            "secondary_metric_name",
            "secondary_metric_value",
            "all_metrics_json",
            "has_any_usage",
            F.col("period_year_month"),
            F.col("period_year"),
            F.col("period_month"),
            F.current_timestamp().alias("_silver_processed_at"),
            F.lit(PIPELINE_NAME).alias("_silver_pipeline"),
        ]

        canonical_df = silver_tool_df.select(*canonical_cols)
        all_dfs.append(canonical_df)
        logger.info(f"[{tool_id}] {canonical_df.count():,} filas procesadas → Silver canónico")

    if not all_dfs:
        raise ValueError(f"No se procesó ninguna herramienta para {year_month}")

    # Union de todas las fuentes
    result_df = all_dfs[0]
    for df in all_dfs[1:]:
        result_df = result_df.unionByName(df, allowMissingColumns=True)

    total = result_df.count()
    logger.info(f"Total Silver tool_usage_canonical: {total:,} filas")
    return result_df


@pipeline_step("write_silver_tool_usage")
def write_silver_tool_usage(
    spark: SparkSession, df: DataFrame, year_month: str
) -> None:
    table_name = "tool_usage_canonical"
    target_path = f"{STORAGE_CONFIG['silver_path']}/{table_name}"

    overwrite_partition(
        df=df, target_path=target_path,
        partition_cols=["period_year_month"],
        catalog=CATALOG, schema=SILVER_SCHEMA, table_name=table_name,
    )
    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SILVER_SCHEMA}.{table_name} IS
        'Silver: Uso de herramientas en esquema canónico unificado.
         Las 13 fuentes consolidadas con métricas normalizadas por empleado.
         Particionado por period_year_month.'
    """)
    optimize_and_zorder(spark, CATALOG, SILVER_SCHEMA, table_name,
                        ["employee_id", "tool_id"])
    logger.info(f"✔ Silver tool_usage_canonical actualizado")


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main(spark: SparkSession, year_month: str, layers: str) -> None:
    logger.info(f"\n{'═'*60}")
    logger.info(f"  SILVER PIPELINE")
    logger.info(f"  Período : {year_month}  |  Capas : {layers}")
    logger.info(f"{'═'*60}\n")

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}")
    run_all = layers.strip().lower() == "all"

    if run_all or "master" in layers:
        df_master = transform_workers_master(spark, year_month)
        write_silver_workers_master(spark, df_master, year_month)

    if run_all or "absence" in layers:
        df_absence = transform_workers_absence(spark, year_month)
        write_silver_workers_absence(spark, df_absence, year_month)

    if run_all or "tools" in layers:
        df_tools = transform_tool_usage(spark, year_month)
        write_silver_tool_usage(spark, df_tools, year_month)

    logger.info("✔ Silver Pipeline completado.")


if __name__ == "__main__":
    spark = get_spark_session(PIPELINE_NAME)
    try:
        year_month_param = dbutils.widgets.get("year_month")  # noqa: F821
        layers_param = dbutils.widgets.get("layers")          # noqa: F821
    except Exception:
        year_month_param = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m")
        layers_param = sys.argv[2] if len(sys.argv) > 2 else "all"

    main(spark, year_month_param, layers_param)