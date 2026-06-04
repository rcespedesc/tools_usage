"""
================================================================================
  TOOL USAGE PLATFORM — Bronze Pipeline
  bronze/ingest_tool_usage.py

  Pipeline genérico y robusto para ingestar las 13 fuentes de herramientas.
  Lee archivos Excel desde SharePoint (montado en DBFS/ADLS) y persiste
  en tablas Delta particionadas por año-mes.

  Diseñado para correr como Databricks Job con parámetros:
    --tool_ids   : lista separada por coma (ej: "T01,T02") o "ALL"
    --year_month : período a procesar en formato YYYY-MM (ej: "2024-11")
    --mode       : "upsert" | "overwrite_partition"

  Uso:
    dbutils.widgets.text("tool_ids", "ALL")
    dbutils.widgets.text("year_month", "2024-11")
    dbutils.widgets.text("mode", "overwrite_partition")
================================================================================
"""

import sys
import os
import re
from datetime import datetime
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, TimestampType, IntegerType
)

# Añadir raíz del proyecto al path
sys.path.insert(0, "/Workspace/Repos/tool_usage_platform")

from config.tools_config import TOOL_SOURCES, STORAGE_CONFIG, DQ_CONFIG, ToolSourceConfig
from utils.pipeline_utils import (
    get_logger, get_spark_session, pipeline_step,
    add_audit_columns, run_bronze_quality_checks,
    overwrite_partition, upsert_delta_table,
    optimize_and_zorder, table_exists
)

logger = get_logger("bronze.ingest_tool_usage")

PIPELINE_NAME = "bronze_ingest_tool_usage"
CATALOG = STORAGE_CONFIG["catalog"]
SCHEMA = STORAGE_CONFIG["bronze_schema"]


# ─────────────────────────────────────────────
#  LECTURA DE EXCEL
# ─────────────────────────────────────────────

@pipeline_step("read_excel_from_sharepoint")
def read_excel_file(
    spark: SparkSession,
    tool_cfg: ToolSourceConfig,
    year_month: str,
) -> DataFrame:
    """
    Lee el archivo Excel de la carpeta SharePoint correspondiente.
    
    Estrategia de búsqueda:
      1. Busca archivos con patrón: *{YYYY-MM}* o *{YYYYMM}* o *{MMM_YYYY}*
      2. Si hay más de un archivo, toma el más reciente por fecha de modificación.
      3. Usa pandas para leer el Excel y lo convierte a Spark DataFrame.
    
    Returns:
        DataFrame crudo con todas las columnas del Excel como StringType.
    """
    import pandas as pd

    folder_path = os.path.join(
        STORAGE_CONFIG["sharepoint_mount"],
        tool_cfg.sharepoint_folder
    )

    # Construir patrones de búsqueda para el mes
    year, month = year_month.split("-")
    ym_compact = f"{year}{month}"  # 202411
    patterns = [year_month, ym_compact, f"{month}_{year}", f"{month}-{year}"]

    logger.info(f"[{tool_cfg.tool_id}] Buscando archivos en: {folder_path}")
    logger.info(f"[{tool_cfg.tool_id}] Patrones de búsqueda: {patterns}")

    # Listar archivos en la carpeta
    try:
        files = [
            f for f in os.listdir(folder_path)
            if f.lower().endswith((".xlsx", ".xls"))
        ]
    except FileNotFoundError:
        raise FileNotFoundError(
            f"[{tool_cfg.tool_id}] Carpeta no encontrada: {folder_path}"
        )

    if not files:
        raise FileNotFoundError(
            f"[{tool_cfg.tool_id}] No se encontraron archivos Excel en {folder_path}"
        )

    # Filtrar por patrón de fecha
    matched = [
        f for f in files
        if any(p.lower() in f.lower() for p in patterns)
    ]

    if not matched:
        logger.warning(
            f"[{tool_cfg.tool_id}] Sin match de fecha. Tomando el archivo más reciente."
        )
        matched = sorted(
            files,
            key=lambda f: os.path.getmtime(os.path.join(folder_path, f)),
            reverse=True
        )[:1]

    if len(matched) > 1:
        logger.warning(
            f"[{tool_cfg.tool_id}] Múltiples archivos encontrados. "
            f"Tomando el más reciente: {matched}"
        )
        matched = sorted(
            matched,
            key=lambda f: os.path.getmtime(os.path.join(folder_path, f)),
            reverse=True
        )[:1]

    file_path = os.path.join(folder_path, matched[0])
    logger.info(f"[{tool_cfg.tool_id}] Leyendo archivo: {file_path}")

    # Leer con pandas (soporte robusto de Excel)
    pd_df = pd.read_excel(
        file_path,
        sheet_name=tool_cfg.sheet_name if tool_cfg.sheet_name else 0,
        header=tool_cfg.header_row,
        skiprows=tool_cfg.skip_rows if tool_cfg.skip_rows > 0 else None,
        dtype=str,  # Todo como string en bronze
        na_values=tool_cfg.null_values,
        engine="openpyxl" if file_path.endswith(".xlsx") else "xlrd",
    )

    # Limpiar nombres de columnas
    pd_df.columns = [
        re.sub(r"[^a-zA-Z0-9_]", "_", str(c)).strip("_")
        for c in pd_df.columns
    ]

    # Eliminar filas completamente vacías
    pd_df.dropna(how="all", inplace=True)
    pd_df.reset_index(drop=True, inplace=True)

    logger.info(
        f"[{tool_cfg.tool_id}] Archivo leído: {len(pd_df)} filas, "
        f"{len(pd_df.columns)} columnas"
    )

    # Agregar metadata del archivo
    pd_df["_source_file"] = matched[0]
    pd_df["_source_folder"] = tool_cfg.sharepoint_folder

    # Convertir a Spark DataFrame (todos String en raw)
    spark_df = spark.createDataFrame(pd_df.astype(str).fillna(""))
    return spark_df


# ─────────────────────────────────────────────
#  NORMALIZACIÓN BRONZE
# ─────────────────────────────────────────────

@pipeline_step("normalize_bronze")
def normalize_bronze(
    df: DataFrame,
    tool_cfg: ToolSourceConfig,
    year_month: str,
) -> DataFrame:
    """
    Normalización mínima en la capa Bronze:
    - Renombrar columna de ID a nombre estándar
    - Agregar columnas de período y herramienta
    - Eliminar filas sin ID de empleado
    - Todas las columnas permanecen como String (fidelidad al dato original)
    """

    # Renombrar columna de employee_id al estándar
    src_id = re.sub(r"[^a-zA-Z0-9_]", "_", tool_cfg.employee_id_col).strip("_")
    if src_id in df.columns:
        df = df.withColumnRenamed(src_id, "raw_employee_id")
    else:
        logger.warning(
            f"[{tool_cfg.tool_id}] Columna ID '{src_id}' no encontrada. "
            f"Columnas disponibles: {df.columns}"
        )
        # Intentar match case-insensitive
        for col in df.columns:
            if col.lower() == src_id.lower():
                df = df.withColumnRenamed(col, "raw_employee_id")
                break
        else:
            raise ValueError(
                f"[{tool_cfg.tool_id}] No se puede identificar columna de empleado."
            )

    # Limpiar y validar ID
    df = (
        df
        .withColumn("raw_employee_id", F.trim(F.col("raw_employee_id")))
        .filter(
            F.col("raw_employee_id").isNotNull() &
            (F.col("raw_employee_id") != "") &
            (F.col("raw_employee_id") != "None") &
            (F.length(F.col("raw_employee_id")) >= DQ_CONFIG["min_employee_id_length"])
        )
    )

    # Agregar columnas de contexto
    df = (
        df
        .withColumn("tool_id", F.lit(tool_cfg.tool_id))
        .withColumn("tool_name", F.lit(tool_cfg.tool_name))
        .withColumn("period_year_month", F.lit(year_month))
        .withColumn("period_year", F.lit(year_month[:4]).cast("int"))
        .withColumn("period_month", F.lit(year_month[5:7]).cast("int"))
    )

    return df


# ─────────────────────────────────────────────
#  ESCRITURA EN DELTA
# ─────────────────────────────────────────────

@pipeline_step("write_bronze_delta")
def write_bronze_delta(
    spark: SparkSession,
    df: DataFrame,
    tool_cfg: ToolSourceConfig,
    year_month: str,
    mode: str,
) -> None:
    """
    Persiste el DataFrame en la tabla Delta Bronze correspondiente.
    
    Convención de nombres:
        {catalog}.bronze.tool_usage_{tool_id_lower}
        Ej: corporate_analytics.bronze.tool_usage_t01_microsoft365
    
    Partición: (period_year_month)
    """
    table_suffix = f"{tool_cfg.tool_id}_{tool_cfg.tool_name}".lower()
    table_suffix = re.sub(r"[^a-z0-9_]", "_", table_suffix)
    table_name = f"tool_usage_{table_suffix}"
    target_path = f"{STORAGE_CONFIG['bronze_path']}/{table_name}"

    # Agregar columnas de auditoría
    df = add_audit_columns(
        df,
        source_name=tool_cfg.tool_name,
        pipeline_name=PIPELINE_NAME,
        period_year_month=year_month,
    )

    partition_cols = ["period_year_month"]

    logger.info(
        f"[{tool_cfg.tool_id}] Escribiendo en {CATALOG}.{SCHEMA}.{table_name} "
        f"| modo={mode} | filas={df.count()}"
    )

    if mode == "overwrite_partition":
        overwrite_partition(
            df=df,
            target_path=target_path,
            partition_cols=partition_cols,
            catalog=CATALOG,
            schema=SCHEMA,
            table_name=table_name,
        )
    elif mode == "upsert":
        upsert_delta_table(
            spark=spark,
            source_df=df,
            target_path=target_path,
            merge_keys=["raw_employee_id", "tool_id", "period_year_month"],
            partition_cols=partition_cols,
            catalog=CATALOG,
            schema=SCHEMA,
            table_name=table_name,
        )
    else:
        raise ValueError(f"Modo no soportado: {mode}. Use 'overwrite_partition' o 'upsert'.")

    # Comentario en Unity Catalog
    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SCHEMA}.{table_name} IS
        'Bronze: datos crudos de herramienta {tool_cfg.tool_name} (ID: {tool_cfg.tool_id}).
         Fuente: SharePoint/{tool_cfg.sharepoint_folder}. 
         Particionado por period_year_month. 
         Sin transformaciones, fidelidad total al dato origen.'
    """)

    logger.info(f"[{tool_cfg.tool_id}] ✔ Tabla bronze actualizada: {table_name}")


# ─────────────────────────────────────────────
#  ORQUESTADOR POR HERRAMIENTA
# ─────────────────────────────────────────────

def process_tool(
    spark: SparkSession,
    tool_id: str,
    year_month: str,
    mode: str,
) -> dict:
    """
    Orquesta el pipeline completo para una herramienta específica.
    Retorna un dict con el resultado de la ejecución.
    """
    if tool_id not in TOOL_SOURCES:
        raise ValueError(f"tool_id '{tool_id}' no encontrado en configuración.")

    tool_cfg = TOOL_SOURCES[tool_id]
    result = {
        "tool_id": tool_id,
        "tool_name": tool_cfg.tool_name,
        "year_month": year_month,
        "status": "PENDING",
        "rows_processed": 0,
        "dq_passed": 0,
        "dq_failed": 0,
        "error": None,
    }

    try:
        logger.info(f"\n{'─'*60}")
        logger.info(f"  Procesando: [{tool_id}] {tool_cfg.tool_name} | {year_month}")
        logger.info(f"{'─'*60}")

        # 1. Leer Excel
        raw_df = read_excel_file(spark, tool_cfg, year_month)

        # 2. Normalizar
        bronze_df = normalize_bronze(raw_df, tool_cfg, year_month)

        # 3. Calidad de datos
        dq_cols = [
            re.sub(r"[^a-zA-Z0-9_]", "_", c).strip("_")
            for c in tool_cfg.usage_metric_cols
            if re.sub(r"[^a-zA-Z0-9_]", "_", c).strip("_") in bronze_df.columns
        ]

        dq_report = run_bronze_quality_checks(
            df=bronze_df,
            source_name=tool_cfg.tool_name,
            employee_id_col="raw_employee_id",
            usage_metric_cols=dq_cols,
            min_rows=DQ_CONFIG["min_rows_expected"],
            max_null_pct=DQ_CONFIG["max_null_pct_allowed"],
        )

        logger.info(dq_report.summary())
        result["dq_passed"] = dq_report.passed
        result["dq_failed"] = dq_report.failed

        # Falla si hay checks críticos fallidos (solo row_count e ID son bloqueantes)
        critical_fails = [c for c in dq_report.checks 
                          if c["status"] == "FAIL" 
                          and c["check"] in ("min_row_count", "employee_id_not_null")]
        if critical_fails:
            raise ValueError(
                f"Checks críticos fallidos: {[c['check'] for c in critical_fails]}"
            )

        # 4. Persistir en Delta
        rows = bronze_df.count()
        write_bronze_delta(spark, bronze_df, tool_cfg, year_month, mode)

        result["status"] = "SUCCESS"
        result["rows_processed"] = rows

    except Exception as e:
        result["status"] = "FAILED"
        result["error"] = str(e)
        logger.error(f"[{tool_id}] FALLÓ: {e}")

    return result


# ─────────────────────────────────────────────
#  ENTRYPOINT PRINCIPAL
# ─────────────────────────────────────────────

def main(spark: SparkSession, tool_ids: str, year_month: str, mode: str) -> None:
    """
    Punto de entrada principal del pipeline Bronze.
    
    Args:
        spark      : SparkSession activa
        tool_ids   : "ALL" o IDs separados por coma (ej: "T01,T05,T09")
        year_month : Período YYYY-MM (ej: "2024-11")
        mode       : "overwrite_partition" (default) | "upsert"
    """
    # Validar formato de fecha
    if not re.match(r"^\d{4}-\d{2}$", year_month):
        raise ValueError(f"year_month debe ser YYYY-MM. Recibido: '{year_month}'")

    # Resolver lista de herramientas
    if tool_ids.strip().upper() == "ALL":
        tools_to_process = list(TOOL_SOURCES.keys())
    else:
        tools_to_process = [t.strip().upper() for t in tool_ids.split(",")]

    logger.info(f"\n{'═'*60}")
    logger.info(f"  BRONZE PIPELINE — TOOL USAGE INGESTION")
    logger.info(f"  Herramientas : {tools_to_process}")
    logger.info(f"  Período      : {year_month}")
    logger.info(f"  Modo         : {mode}")
    logger.info(f"{'═'*60}\n")

    # Crear schema si no existe
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

    # Procesar cada herramienta
    results = []
    for tool_id in tools_to_process:
        result = process_tool(spark, tool_id, year_month, mode)
        results.append(result)

    # ── Resumen final ──
    total = len(results)
    success = sum(1 for r in results if r["status"] == "SUCCESS")
    failed = sum(1 for r in results if r["status"] == "FAILED")
    total_rows = sum(r["rows_processed"] for r in results)

    logger.info(f"\n{'═'*60}")
    logger.info(f"  RESUMEN FINAL | {year_month}")
    logger.info(f"  Total    : {total}")
    logger.info(f"  ✔ Éxito  : {success}")
    logger.info(f"  ✘ Error  : {failed}")
    logger.info(f"  Filas    : {total_rows:,}")
    logger.info(f"{'═'*60}")

    for r in results:
        icon = "✔" if r["status"] == "SUCCESS" else "✘"
        detail = f"{r['rows_processed']:,} filas" if r["status"] == "SUCCESS" else r["error"]
        logger.info(f"  {icon} [{r['tool_id']}] {r['tool_name']} — {detail}")

    # Guardar resumen en tabla de control
    _write_execution_log(spark, results, year_month)

    if failed > 0:
        raise RuntimeError(
            f"Pipeline completado con {failed} error(s). Revisar logs."
        )


def _write_execution_log(
    spark: SparkSession,
    results: list[dict],
    year_month: str,
) -> None:
    """Persiste el log de ejecución en una tabla Delta de control."""
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, LongType
    )

    schema = StructType([
        StructField("tool_id", StringType()),
        StructField("tool_name", StringType()),
        StructField("year_month", StringType()),
        StructField("status", StringType()),
        StructField("rows_processed", LongType()),
        StructField("dq_passed", IntegerType()),
        StructField("dq_failed", IntegerType()),
        StructField("error", StringType()),
        StructField("pipeline_name", StringType()),
        StructField("executed_at", TimestampType()),
    ])

    rows = [
        (
            r["tool_id"], r["tool_name"], r["year_month"],
            r["status"], r["rows_processed"], r["dq_passed"],
            r["dq_failed"], r["error"], PIPELINE_NAME,
            datetime.utcnow(),
        )
        for r in results
    ]

    log_df = spark.createDataFrame(rows, schema)
    log_path = f"{STORAGE_CONFIG['bronze_path']}/_execution_log"

    (
        log_df.write
        .format("delta")
        .partitionBy("year_month")
        .mode("append")
        .option("path", log_path)
        .saveAsTable(f"{CATALOG}.{SCHEMA}.pipeline_execution_log")
    )


# ─────────────────────────────────────────────
#  DATABRICKS ENTRY POINT
# ─────────────────────────────────────────────

if __name__ == "__main__":
    spark = get_spark_session(PIPELINE_NAME)

    # Leer parámetros del Job (Databricks Widgets o sys.argv)
    try:
        tool_ids_param = dbutils.widgets.get("tool_ids")      # noqa: F821
        year_month_param = dbutils.widgets.get("year_month")  # noqa: F821
        mode_param = dbutils.widgets.get("mode")              # noqa: F821
    except Exception:
        tool_ids_param = sys.argv[1] if len(sys.argv) > 1 else "ALL"
        year_month_param = sys.argv[2] if len(sys.argv) > 2 else datetime.now().strftime("%Y-%m")
        mode_param = sys.argv[3] if len(sys.argv) > 3 else "overwrite_partition"

    main(spark, tool_ids_param, year_month_param, mode_param)