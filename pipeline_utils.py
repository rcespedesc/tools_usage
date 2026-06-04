"""
================================================================================
  TOOL USAGE PLATFORM — Common Utilities
  utils/pipeline_utils.py

  Módulo de utilidades compartidas entre todos los pipelines.
  Incluye: logging estructurado, validación de calidad, helpers Delta Lake.
================================================================================
"""

import logging
import traceback
from datetime import datetime
from typing import Optional
from functools import wraps

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from delta.tables import DeltaTable


# ─────────────────────────────────────────────
#  LOGGER ESTRUCTURADO
# ─────────────────────────────────────────────

def get_logger(pipeline_name: str) -> logging.Logger:
    """Retorna un logger con formato estructurado para Databricks."""
    logger = logging.getLogger(pipeline_name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        fmt = "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s"
        handler.setFormatter(logging.Formatter(fmt, datefmt="%Y-%m-%d %H:%M:%S"))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


# ─────────────────────────────────────────────
#  DECORADOR DE PIPELINE
# ─────────────────────────────────────────────

def pipeline_step(step_name: str):
    """
    Decorador que envuelve cada paso del pipeline con:
    - Log de inicio / fin / error
    - Tiempo de ejecución
    - Propagación controlada de excepciones
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            logger = logging.getLogger("pipeline_step")
            start = datetime.now()
            logger.info(f"▶ INICIO  | {step_name}")
            try:
                result = func(*args, **kwargs)
                elapsed = (datetime.now() - start).total_seconds()
                logger.info(f"✔ FIN     | {step_name} | {elapsed:.2f}s")
                return result
            except Exception as e:
                elapsed = (datetime.now() - start).total_seconds()
                logger.error(f"✘ ERROR   | {step_name} | {elapsed:.2f}s | {e}")
                logger.error(traceback.format_exc())
                raise
        return wrapper
    return decorator


# ─────────────────────────────────────────────
#  SPARK SESSION
# ─────────────────────────────────────────────

def get_spark_session(app_name: str) -> SparkSession:
    """
    Obtiene o crea la SparkSession. En Databricks el contexto
    ya existe; esta función es segura en ambos entornos.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ─────────────────────────────────────────────
#  AUDITORÍA
# ─────────────────────────────────────────────

def add_audit_columns(
    df: DataFrame,
    source_name: str,
    pipeline_name: str,
    period_year_month: str,
) -> DataFrame:
    """
    Agrega columnas de auditoría estándar a cualquier DataFrame.

    Columnas añadidas:
        _source_name       : identificador de la fuente
        _pipeline_name     : nombre del job que procesó el registro
        _ingested_at       : timestamp de ingesta (UTC)
        _period_year_month : año-mes del período reportado (YYYY-MM)
        _record_hash       : hash MD5 de todas las columnas de negocio
    """
    business_cols = [c for c in df.columns if not c.startswith("_")]
    concat_expr = F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) 
                                      for c in business_cols])
    return (
        df
        .withColumn("_source_name", F.lit(source_name))
        .withColumn("_pipeline_name", F.lit(pipeline_name))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_period_year_month", F.lit(period_year_month))
        .withColumn("_record_hash", F.md5(concat_expr))
    )


# ─────────────────────────────────────────────
#  CALIDAD DE DATOS
# ─────────────────────────────────────────────

class DataQualityReport:
    """Acumula resultados de checks de calidad y genera un resumen."""

    def __init__(self, source_name: str):
        self.source_name = source_name
        self.checks: list[dict] = []
        self.passed = 0
        self.failed = 0

    def add_check(self, check_name: str, passed: bool, detail: str = ""):
        status = "PASS" if passed else "FAIL"
        self.checks.append({
            "source": self.source_name,
            "check": check_name,
            "status": status,
            "detail": detail,
            "ts": datetime.utcnow().isoformat(),
        })
        if passed:
            self.passed += 1
        else:
            self.failed += 1

    def summary(self) -> str:
        lines = [
            f"\n{'='*60}",
            f"  DQ REPORT | {self.source_name}",
            f"  PASS: {self.passed}  FAIL: {self.failed}",
            f"{'='*60}",
        ]
        for c in self.checks:
            icon = "✔" if c["status"] == "PASS" else "✘"
            lines.append(f"  {icon} {c['check']}: {c['detail']}")
        lines.append("=" * 60)
        return "\n".join(lines)

    def raise_if_failed(self):
        if self.failed > 0:
            raise ValueError(
                f"[DQ] {self.failed} check(s) fallaron para {self.source_name}. "
                "Revisar logs de calidad."
            )


def run_bronze_quality_checks(
    df: DataFrame,
    source_name: str,
    employee_id_col: str,
    usage_metric_cols: list[str],
    min_rows: int = 10,
    max_null_pct: float = 0.30,
) -> DataQualityReport:
    """
    Ejecuta checks de calidad básicos sobre datos en bronce.
    Retorna un DataQualityReport con todos los resultados.
    """
    report = DataQualityReport(source_name)
    total = df.count()

    # 1. Mínimo de registros
    report.add_check(
        "min_row_count",
        total >= min_rows,
        f"encontrados={total}, mínimo={min_rows}",
    )

    # 2. Columna de ID de empleado no nula
    id_nulls = df.filter(F.col(employee_id_col).isNull()).count()
    report.add_check(
        "employee_id_not_null",
        id_nulls == 0,
        f"nulos_en_id={id_nulls}",
    )

    # 3. Duplicados por ID de empleado
    dupes = total - df.select(employee_id_col).distinct().count()
    report.add_check(
        "no_duplicate_employee_ids",
        dupes == 0,
        f"duplicados={dupes}",
    )

    # 4. Porcentaje de nulos en columnas de métricas
    for col_name in usage_metric_cols:
        if col_name in df.columns:
            null_count = df.filter(F.col(col_name).isNull()).count()
            null_pct = null_count / total if total > 0 else 1.0
            report.add_check(
                f"null_pct_{col_name}",
                null_pct <= max_null_pct,
                f"null_pct={null_pct:.1%}, máximo={max_null_pct:.0%}",
            )

    return report


# ─────────────────────────────────────────────
#  DELTA LAKE HELPERS
# ─────────────────────────────────────────────

def table_exists(spark: SparkSession, catalog: str, schema: str, table: str) -> bool:
    """Verifica si una tabla Unity Catalog / Delta existe."""
    try:
        spark.sql(f"DESCRIBE TABLE {catalog}.{schema}.{table}")
        return True
    except Exception:
        return False


def upsert_delta_table(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    merge_keys: list[str],
    partition_cols: list[str],
    catalog: str,
    schema: str,
    table_name: str,
) -> dict:
    """
    Upsert (MERGE) genérico hacia una tabla Delta.
    Crea la tabla si no existe.

    Returns:
        dict con métricas de la operación (inserted, updated, rows_after).
    """
    full_table = f"{catalog}.{schema}.{table_name}"

    if not table_exists(spark, catalog, schema, table_name):
        (
            source_df.write
            .format("delta")
            .partitionBy(*partition_cols)
            .mode("overwrite")
            .option("path", target_path)
            .saveAsTable(full_table)
        )
        rows_after = source_df.count()
        return {"action": "CREATE", "rows": rows_after}

    delta_table = DeltaTable.forName(spark, full_table)
    merge_condition = " AND ".join(
        [f"target.{k} = source.{k}" for k in merge_keys]
    )

    (
        delta_table.alias("target")
        .merge(source_df.alias("source"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    history = delta_table.history(1).select("operationMetrics").collect()[0][0]
    return {
        "action": "MERGE",
        "numTargetRowsInserted": history.get("numTargetRowsInserted", 0),
        "numTargetRowsUpdated": history.get("numTargetRowsUpdated", 0),
    }


def overwrite_partition(
    df: DataFrame,
    target_path: str,
    partition_cols: list[str],
    catalog: str,
    schema: str,
    table_name: str,
) -> None:
    """
    Reemplaza una partición específica usando
    'overwrite' con dynamic partition overwrite activado.
    Idempotente: re-ejecutar produce el mismo resultado.
    """
    (
        df.write
        .format("delta")
        .partitionBy(*partition_cols)
        .mode("overwrite")
        .option("replaceWhere", build_replace_where(df, partition_cols))
        .option("path", target_path)
        .saveAsTable(f"{catalog}.{schema}.{table_name}")
    )


def build_replace_where(df: DataFrame, partition_cols: list[str]) -> str:
    """Construye la cláusula replaceWhere a partir de los valores únicos de partición."""
    conditions = []
    for col_name in partition_cols:
        values = [r[0] for r in df.select(col_name).distinct().collect()]
        if values:
            quoted = ", ".join([f"'{v}'" for v in values])
            conditions.append(f"{col_name} IN ({quoted})")
    return " AND ".join(conditions) if conditions else "1=1"


def optimize_and_zorder(
    spark: SparkSession,
    catalog: str,
    schema: str,
    table_name: str,
    zorder_cols: list[str],
) -> None:
    """
    Ejecuta OPTIMIZE + ZORDER en la tabla Delta indicada.
    Mejora el rendimiento en consultas con filtros sobre las columnas dadas.
    """
    full_table = f"{catalog}.{schema}.{table_name}"
    zorder_str = ", ".join(zorder_cols)
    spark.sql(f"OPTIMIZE {full_table} ZORDER BY ({zorder_str})")


def vacuum_table(
    spark: SparkSession,
    catalog: str,
    schema: str,
    table_name: str,
    retention_hours: int = 168,
) -> None:
    """Ejecuta VACUUM para limpiar versiones antiguas de Delta."""
    full_table = f"{catalog}.{schema}.{table_name}"
    spark.sql(f"VACUUM {full_table} RETAIN {retention_hours} HOURS")