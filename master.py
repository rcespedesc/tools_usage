"""
================================================================================
  TOOL USAGE PLATFORM — Bronze Pipeline: Maestro de Trabajadores
  bronze/ingest_workers_master.py

  Carga el maestro de trabajadores (fuente base) desde SharePoint.
  Este maestro es la fuente de verdad de todos los colaboradores activos
  y se usa para enriquecer y validar el uso de herramientas.

  Parámetros del Job:
    --year_month : período en formato YYYY-MM
    --mode       : "overwrite_partition" | "upsert"

  Tabla destino: {catalog}.bronze.workers_master
  Partición    : period_year_month
================================================================================
"""

import sys
import os
import re
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, DoubleType
)

sys.path.insert(0, "/Workspace/Repos/tool_usage_platform")

from config.tools_config import STORAGE_CONFIG, DQ_CONFIG
from utils.pipeline_utils import (
    get_logger, get_spark_session, pipeline_step,
    add_audit_columns, DataQualityReport,
    overwrite_partition, upsert_delta_table, table_exists
)

logger = get_logger("bronze.ingest_workers_master")

PIPELINE_NAME = "bronze_ingest_workers_master"
CATALOG = STORAGE_CONFIG["catalog"]
SCHEMA = STORAGE_CONFIG["bronze_schema"]
TABLE_NAME = "workers_master"
TARGET_PATH = f"{STORAGE_CONFIG['bronze_path']}/{TABLE_NAME}"

# Configuración de la fuente del maestro
MASTER_CONFIG = {
    "sharepoint_folder": "MaestroTrabajadores",
    "file_pattern": ["maestro", "master", "workers", "colaboradores", "empleados"],
    "sheet_name": "Maestro",           # None = primera hoja
    "header_row": 0,
    "skip_rows": 0,
    # Columnas requeridas (nombre en el archivo Excel)
    "columns": {
        "employee_id": "ID_EMPLEADO",
        "full_name": "NOMBRE_COMPLETO",
        "email": "CORREO_CORPORATIVO",
        "document_id": "NUMERO_DOCUMENTO",
        "document_type": "TIPO_DOCUMENTO",
        "cost_center": "CENTRO_COSTO",
        "department": "AREA",
        "sub_department": "SUB_AREA",
        "job_title": "CARGO",
        "job_level": "NIVEL_CARGO",
        "manager_id": "ID_JEFE_DIRECTO",
        "manager_name": "NOMBRE_JEFE",
        "country": "PAIS",
        "city": "CIUDAD",
        "location": "SEDE",
        "contract_type": "TIPO_CONTRATO",
        "hire_date": "FECHA_INGRESO",
        "status": "ESTADO_EMPLEADO",      # ACTIVO / INACTIVO
        "company": "EMPRESA",
        "business_unit": "UNIDAD_NEGOCIO",
        "generation": "GENERACION",       # Millennial, Gen X, etc.
        "gender": "GENERO",
    },
    "null_values": ["", "N/A", "NULL", "None", "#N/A", "na", "NA", "s/d", "S/D"],
}

# Columnas críticas que no pueden ser nulas
REQUIRED_COLUMNS = ["employee_id", "full_name", "email", "department", "status"]


# ─────────────────────────────────────────────
#  LECTURA
# ─────────────────────────────────────────────

@pipeline_step("read_workers_master_excel")
def read_workers_master(spark: SparkSession, year_month: str) -> DataFrame:
    """
    Lee el archivo Excel del maestro de trabajadores desde SharePoint.
    Retorna un DataFrame con todas las columnas como StringType.
    """
    import pandas as pd

    folder_path = os.path.join(
        STORAGE_CONFIG["sharepoint_mount"],
        MASTER_CONFIG["sharepoint_folder"]
    )

    logger.info(f"Buscando maestro de trabajadores en: {folder_path}")

    # Buscar archivos
    try:
        files = [
            f for f in os.listdir(folder_path)
            if f.lower().endswith((".xlsx", ".xls"))
        ]
    except FileNotFoundError:
        raise FileNotFoundError(f"Carpeta no encontrada: {folder_path}")

    if not files:
        raise FileNotFoundError(f"No hay archivos Excel en {folder_path}")

    year, month = year_month.split("-")
    patterns = MASTER_CONFIG["file_pattern"] + [year_month, f"{year}{month}"]

    # Intentar match por patrón o tomar el más reciente
    matched = [f for f in files if any(p.lower() in f.lower() for p in patterns)]
    if not matched:
        logger.warning("Sin match de nombre. Tomando el archivo más reciente.")
        matched = sorted(
            files,
            key=lambda f: os.path.getmtime(os.path.join(folder_path, f)),
            reverse=True
        )[:1]
    
    file_path = os.path.join(folder_path, matched[0])
    logger.info(f"Leyendo: {file_path}")

    sheet = MASTER_CONFIG["sheet_name"]
    pd_df = pd.read_excel(
        file_path,
        sheet_name=sheet if sheet else 0,
        header=MASTER_CONFIG["header_row"],
        skiprows=MASTER_CONFIG["skip_rows"] if MASTER_CONFIG["skip_rows"] > 0 else None,
        dtype=str,
        na_values=MASTER_CONFIG["null_values"],
        engine="openpyxl" if file_path.endswith(".xlsx") else "xlrd",
    )

    # Limpiar columnas
    pd_df.columns = [
        re.sub(r"[^a-zA-Z0-9_]", "_", str(c)).strip("_").upper()
        for c in pd_df.columns
    ]
    pd_df.dropna(how="all", inplace=True)
    pd_df.fillna("", inplace=True)

    pd_df["_source_file"] = matched[0]
    logger.info(f"Filas leídas: {len(pd_df):,} | Columnas: {len(pd_df.columns)}")

    return spark.createDataFrame(pd_df.astype(str))


# ─────────────────────────────────────────────
#  NORMALIZACIÓN
# ─────────────────────────────────────────────

@pipeline_step("normalize_workers_master")
def normalize_workers_master(df: DataFrame, year_month: str) -> DataFrame:
    """
    Normalización Bronze del maestro de trabajadores:
    - Renombra columnas al esquema estándar interno
    - Mantiene columnas originales con prefijo raw_
    - Agrega columnas de período
    - Filtra empleados sin ID
    """
    col_map = MASTER_CONFIG["columns"]

    # Mapear columnas del Excel al nombre estándar
    # Primero intentar match exacto, luego case-insensitive
    renamed_df = df
    for std_name, src_name in col_map.items():
        src_clean = re.sub(r"[^a-zA-Z0-9_]", "_", src_name).strip("_").upper()

        if src_clean in renamed_df.columns:
            renamed_df = renamed_df.withColumnRenamed(src_clean, f"raw_{std_name}")
        else:
            # Match case-insensitive
            found = False
            for actual_col in renamed_df.columns:
                if actual_col.upper() == src_clean.upper():
                    renamed_df = renamed_df.withColumnRenamed(actual_col, f"raw_{std_name}")
                    found = True
                    break
            if not found:
                logger.warning(
                    f"Columna '{src_name}' (→ {src_clean}) no encontrada. "
                    f"Se agregará como nula."
                )
                renamed_df = renamed_df.withColumn(f"raw_{std_name}", F.lit(None).cast(StringType()))

    # Limpiar ID de empleado
    renamed_df = (
        renamed_df
        .withColumn("raw_employee_id", F.upper(F.trim(F.col("raw_employee_id"))))
        .filter(
            F.col("raw_employee_id").isNotNull() &
            (F.col("raw_employee_id") != "") &
            (F.length(F.col("raw_employee_id")) >= DQ_CONFIG["min_employee_id_length"])
        )
    )

    # Normalizar email a lowercase
    renamed_df = renamed_df.withColumn(
        "raw_email", F.lower(F.trim(F.col("raw_email")))
    )

    # Agregar columnas de período
    renamed_df = (
        renamed_df
        .withColumn("period_year_month", F.lit(year_month))
        .withColumn("period_year", F.lit(year_month[:4]).cast("int"))
        .withColumn("period_month", F.lit(year_month[5:7]).cast("int"))
    )

    return renamed_df


# ─────────────────────────────────────────────
#  CALIDAD DE DATOS
# ─────────────────────────────────────────────

@pipeline_step("run_master_dq_checks")
def run_master_quality_checks(df: DataFrame) -> DataQualityReport:
    """Checks de calidad específicos para el maestro de trabajadores."""
    report = DataQualityReport("workers_master")
    total = df.count()

    # Conteo mínimo
    report.add_check("min_rows", total >= 50, f"total={total:,}")

    # Columnas críticas no nulas
    for col_key in REQUIRED_COLUMNS:
        col_name = f"raw_{col_key}"
        null_count = df.filter(
            F.col(col_name).isNull() | (F.col(col_name) == "")
        ).count()
        report.add_check(
            f"not_null_{col_key}",
            null_count == 0,
            f"nulos={null_count}"
        )

    # IDs únicos
    unique_ids = df.select("raw_employee_id").distinct().count()
    dupes = total - unique_ids
    report.add_check(
        "unique_employee_ids",
        dupes == 0,
        f"duplicados={dupes}"
    )

    # Emails con formato válido
    invalid_emails = df.filter(
        ~F.col("raw_email").rlike(r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$")
        & F.col("raw_email").isNotNull()
        & (F.col("raw_email") != "")
    ).count()
    report.add_check(
        "valid_email_format",
        invalid_emails == 0,
        f"emails_invalidos={invalid_emails}"
    )

    # Empleados activos presentes
    active_count = df.filter(
        F.upper(F.col("raw_status")) == "ACTIVO"
    ).count()
    report.add_check(
        "active_employees_present",
        active_count > 0,
        f"activos={active_count:,}"
    )

    logger.info(report.summary())
    return report


# ─────────────────────────────────────────────
#  ESCRITURA
# ─────────────────────────────────────────────

@pipeline_step("write_workers_master_delta")
def write_workers_master(
    spark: SparkSession,
    df: DataFrame,
    year_month: str,
    mode: str,
) -> None:
    """Persiste el maestro en la tabla Delta Bronze."""
    df = add_audit_columns(
        df,
        source_name="workers_master",
        pipeline_name=PIPELINE_NAME,
        period_year_month=year_month,
    )

    logger.info(
        f"Escribiendo {CATALOG}.{SCHEMA}.{TABLE_NAME} | "
        f"modo={mode} | filas={df.count():,}"
    )

    if mode == "overwrite_partition":
        overwrite_partition(
            df=df,
            target_path=TARGET_PATH,
            partition_cols=["period_year_month"],
            catalog=CATALOG,
            schema=SCHEMA,
            table_name=TABLE_NAME,
        )
    elif mode == "upsert":
        upsert_delta_table(
            spark=spark,
            source_df=df,
            target_path=TARGET_PATH,
            merge_keys=["raw_employee_id", "period_year_month"],
            partition_cols=["period_year_month"],
            catalog=CATALOG,
            schema=SCHEMA,
            table_name=TABLE_NAME,
        )

    # Comentario en Unity Catalog
    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SCHEMA}.{TABLE_NAME} IS
        'Bronze: Maestro de trabajadores. Fuente de verdad de colaboradores.
         Particionado por period_year_month. Sin transformaciones de negocio.'
    """)

    logger.info(f"✔ Maestro persistido: {CATALOG}.{SCHEMA}.{TABLE_NAME}")


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main(spark: SparkSession, year_month: str, mode: str) -> None:
    logger.info(f"\n{'═'*60}")
    logger.info(f"  WORKERS MASTER PIPELINE")
    logger.info(f"  Período : {year_month}  |  Modo : {mode}")
    logger.info(f"{'═'*60}\n")

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

    # 1. Leer
    raw_df = read_workers_master(spark, year_month)

    # 2. Normalizar
    bronze_df = normalize_workers_master(raw_df, year_month)

    # 3. Calidad
    dq_report = run_master_quality_checks(bronze_df)
    critical = [c for c in dq_report.checks
                if c["status"] == "FAIL" and "not_null" in c["check"]]
    if critical:
        raise ValueError(f"Checks críticos fallidos: {[c['check'] for c in critical]}")

    # 4. Escribir
    write_workers_master(spark, bronze_df, year_month, mode)

    logger.info("✔ Pipeline Workers Master completado.")


if __name__ == "__main__":
    spark = get_spark_session(PIPELINE_NAME)
    try:
        year_month_param = dbutils.widgets.get("year_month")  # noqa: F821
        mode_param = dbutils.widgets.get("mode")              # noqa: F821
    except Exception:
        year_month_param = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m")
        mode_param = sys.argv[2] if len(sys.argv) > 2 else "overwrite_partition"

    main(spark, year_month_param, mode_param)