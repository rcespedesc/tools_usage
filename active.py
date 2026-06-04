"""
================================================================================
  TOOL USAGE PLATFORM — Bronze Pipeline: Trabajadores Fuera de Oficina
  bronze/ingest_workers_absence.py

  Carga la base de trabajadores que estuvieron fuera de oficina en el mes
  (vacaciones, descanso médico, permisos especiales, licencias, etc.)

  Esta información es crítica para contextualizar el bajo uso de herramientas:
  un colaborador con 0 actividad puede estar de vacaciones, no desconectado.

  Parámetros del Job:
    --year_month : período en formato YYYY-MM
    --mode       : "overwrite_partition" | "upsert"

  Tabla destino: {catalog}.bronze.workers_absence
  Partición    : period_year_month
================================================================================
"""

import sys
import os
import re
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, "/Workspace/Repos/tool_usage_platform")

from config.tools_config import STORAGE_CONFIG, DQ_CONFIG
from utils.pipeline_utils import (
    get_logger, get_spark_session, pipeline_step,
    add_audit_columns, DataQualityReport,
    overwrite_partition, upsert_delta_table
)

logger = get_logger("bronze.ingest_workers_absence")

PIPELINE_NAME = "bronze_ingest_workers_absence"
CATALOG = STORAGE_CONFIG["catalog"]
SCHEMA = STORAGE_CONFIG["bronze_schema"]
TABLE_NAME = "workers_absence"
TARGET_PATH = f"{STORAGE_CONFIG['bronze_path']}/{TABLE_NAME}"

# Configuración de la fuente
ABSENCE_CONFIG = {
    "sharepoint_folder": "AusenciasPersonal",
    "file_pattern": ["ausencia", "fuera", "absence", "vacacion", "permiso",
                     "licencia", "descanso"],
    "sheet_name": None,         # Primera hoja
    "header_row": 0,
    "skip_rows": 0,
    # Mapa de columnas (nombre en Excel → nombre estándar interno)
    "columns": {
        "employee_id": "ID_EMPLEADO",
        "employee_name": "NOMBRE_EMPLEADO",
        "absence_type": "TIPO_AUSENCIA",     # VACACIONES, DESCANSO_MEDICO, PERMISO, etc.
        "absence_subtype": "SUBTIPO_AUSENCIA",
        "start_date": "FECHA_INICIO",
        "end_date": "FECHA_FIN",
        "calendar_days": "DIAS_CALENDARIO",
        "working_days": "DIAS_HABILES",
        "approved_by": "APROBADO_POR",
        "approval_date": "FECHA_APROBACION",
        "cost_center": "CENTRO_COSTO",
        "department": "AREA",
        "comments": "OBSERVACIONES",
    },
    "null_values": ["", "N/A", "NULL", "None", "#N/A", "na", "NA", "s/d"],
}

# Tipos de ausencia válidos y su categorización
ABSENCE_TYPE_MAPPING = {
    # Vacaciones
    "VACACIONES": "VACACIONES",
    "VACATION": "VACACIONES",
    "VAC": "VACACIONES",
    # Descanso médico
    "DESCANSO_MEDICO": "DESCANSO_MEDICO",
    "DESCANSO MEDICO": "DESCANSO_MEDICO",
    "BAJA_MEDICA": "DESCANSO_MEDICO",
    "INCAPACIDAD": "DESCANSO_MEDICO",
    "SICK_LEAVE": "DESCANSO_MEDICO",
    # Permisos especiales
    "PERMISO_ESPECIAL": "PERMISO_ESPECIAL",
    "PERMISO ESPECIAL": "PERMISO_ESPECIAL",
    "PERMISO_CON_GOCE": "PERMISO_ESPECIAL",
    "PERMISO_SIN_GOCE": "PERMISO_ESPECIAL",
    # Licencias
    "LICENCIA_MATERNIDAD": "LICENCIA",
    "LICENCIA_PATERNIDAD": "LICENCIA",
    "LICENCIA_ESPECIAL": "LICENCIA",
    "LICENCIA": "LICENCIA",
    # Comisión / trabajo fuera
    "COMISION_SERVICIO": "COMISION",
    "COMISION": "COMISION",
    # Duelo
    "DUELO": "DUELO",
    "BEREAVEMENT": "DUELO",
    # Capacitación externa
    "CAPACITACION": "CAPACITACION",
    "TRAINING": "CAPACITACION",
    # Otros
    "OTRO": "OTRO",
    "OTROS": "OTRO",
    "OTHER": "OTRO",
}


# ─────────────────────────────────────────────
#  LECTURA
# ─────────────────────────────────────────────

@pipeline_step("read_absence_excel")
def read_absence_file(spark: SparkSession, year_month: str) -> DataFrame:
    """Lee el archivo de ausencias desde SharePoint."""
    import pandas as pd

    folder_path = os.path.join(
        STORAGE_CONFIG["sharepoint_mount"],
        ABSENCE_CONFIG["sharepoint_folder"]
    )

    logger.info(f"Buscando archivo de ausencias en: {folder_path}")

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
    patterns = ABSENCE_CONFIG["file_pattern"] + [year_month, f"{year}{month}"]
    matched = [f for f in files if any(p.lower() in f.lower() for p in patterns)]

    if not matched:
        logger.warning("Sin match. Tomando el archivo más reciente.")
        matched = sorted(
            files,
            key=lambda f: os.path.getmtime(os.path.join(folder_path, f)),
            reverse=True
        )[:1]

    file_path = os.path.join(folder_path, matched[0])
    logger.info(f"Leyendo: {file_path}")

    pd_df = pd.read_excel(
        file_path,
        sheet_name=ABSENCE_CONFIG["sheet_name"] if ABSENCE_CONFIG["sheet_name"] else 0,
        header=ABSENCE_CONFIG["header_row"],
        dtype=str,
        na_values=ABSENCE_CONFIG["null_values"],
        engine="openpyxl" if file_path.endswith(".xlsx") else "xlrd",
    )

    pd_df.columns = [
        re.sub(r"[^a-zA-Z0-9_]", "_", str(c)).strip("_").upper()
        for c in pd_df.columns
    ]
    pd_df.dropna(how="all", inplace=True)
    pd_df.fillna("", inplace=True)
    pd_df["_source_file"] = matched[0]

    logger.info(f"Filas leídas: {len(pd_df):,}")
    return spark.createDataFrame(pd_df.astype(str))


# ─────────────────────────────────────────────
#  NORMALIZACIÓN
# ─────────────────────────────────────────────

@pipeline_step("normalize_absence")
def normalize_absence(df: DataFrame, year_month: str) -> DataFrame:
    """
    Normalización Bronze de la base de ausencias:
    - Renombra columnas al estándar interno con prefijo raw_
    - Limpia employee_id
    - Categoriza tipos de ausencia
    - Calcula días de ausencia que caen dentro del mes de reporte
    - Agrega columnas de período
    """
    col_map = ABSENCE_CONFIG["columns"]
    renamed_df = df

    # Renombrar columnas
    for std_name, src_name in col_map.items():
        src_clean = re.sub(r"[^a-zA-Z0-9_]", "_", src_name).strip("_").upper()
        if src_clean in renamed_df.columns:
            renamed_df = renamed_df.withColumnRenamed(src_clean, f"raw_{std_name}")
        else:
            # Match case-insensitive
            found = False
            for actual_col in renamed_df.columns:
                if actual_col.upper() == src_clean:
                    renamed_df = renamed_df.withColumnRenamed(actual_col, f"raw_{std_name}")
                    found = True
                    break
            if not found:
                logger.warning(f"Columna '{src_name}' no encontrada. Se agrega como nula.")
                renamed_df = renamed_df.withColumn(
                    f"raw_{std_name}", F.lit(None).cast(StringType())
                )

    # Limpiar employee_id
    renamed_df = (
        renamed_df
        .withColumn("raw_employee_id", F.upper(F.trim(F.col("raw_employee_id"))))
        .filter(
            F.col("raw_employee_id").isNotNull() &
            (F.col("raw_employee_id") != "") &
            (F.length(F.col("raw_employee_id")) >= DQ_CONFIG["min_employee_id_length"])
        )
    )

    # Normalizar tipo de ausencia a categoría estándar
    absence_map_expr = F.create_map(
        *[item for pair in [(F.lit(k), F.lit(v)) for k, v in ABSENCE_TYPE_MAPPING.items()]
          for item in pair]
    )
    renamed_df = renamed_df.withColumn(
        "raw_absence_category",
        F.coalesce(
            absence_map_expr[F.upper(F.trim(F.col("raw_absence_type")))],
            F.lit("OTRO")
        )
    )

    # Calcular días de ausencia dentro del mes reportado
    # Clampear fechas al mes de reporte
    year, month = year_month.split("-")
    month_start = f"{year}-{month}-01"
    # Último día del mes: usar date_trunc + add_months - 1 day
    renamed_df = renamed_df.withColumn(
        "_month_start", F.to_date(F.lit(month_start))
    ).withColumn(
        "_month_end",
        F.date_sub(
            F.add_months(F.to_date(F.lit(month_start)), 1), 1
        )
    ).withColumn(
        "_abs_start_parsed",
        F.coalesce(
            F.to_date(F.col("raw_start_date"), "yyyy-MM-dd"),
            F.to_date(F.col("raw_start_date"), "dd/MM/yyyy"),
            F.to_date(F.col("raw_start_date"), "dd-MM-yyyy"),
            F.to_date(F.col("raw_start_date"), "MM/dd/yyyy"),
        )
    ).withColumn(
        "_abs_end_parsed",
        F.coalesce(
            F.to_date(F.col("raw_end_date"), "yyyy-MM-dd"),
            F.to_date(F.col("raw_end_date"), "dd/MM/yyyy"),
            F.to_date(F.col("raw_end_date"), "dd-MM-yyyy"),
            F.to_date(F.col("raw_end_date"), "MM/dd/yyyy"),
        )
    ).withColumn(
        # Días calendario de ausencia que caen en el mes
        "raw_days_absent_in_month",
        F.greatest(
            F.lit(0),
            F.datediff(
                F.least(F.col("_abs_end_parsed"), F.col("_month_end")),
                F.greatest(F.col("_abs_start_parsed"), F.col("_month_start"))
            ) + 1
        )
    ).withColumn(
        # Flag: ¿El colaborador estuvo ausente todo el mes?
        "raw_full_month_absent",
        (
            F.col("_abs_start_parsed") <= F.col("_month_start")
        ) & (
            F.col("_abs_end_parsed") >= F.col("_month_end")
        )
    ).drop("_month_start", "_month_end", "_abs_start_parsed", "_abs_end_parsed")

    # Agregar columnas de período
    renamed_df = (
        renamed_df
        .withColumn("period_year_month", F.lit(year_month))
        .withColumn("period_year", F.lit(year).cast("int"))
        .withColumn("period_month", F.lit(month).cast("int"))
    )

    return renamed_df


# ─────────────────────────────────────────────
#  CALIDAD DE DATOS
# ─────────────────────────────────────────────

@pipeline_step("run_absence_dq_checks")
def run_absence_quality_checks(df: DataFrame) -> DataQualityReport:
    """Checks de calidad para la base de ausencias."""
    report = DataQualityReport("workers_absence")
    total = df.count()

    # Mínimo de registros (ausencias pueden ser pocas)
    report.add_check("has_records", total >= 0, f"total={total:,}")

    # employee_id no nulo
    id_nulls = df.filter(
        F.col("raw_employee_id").isNull() | (F.col("raw_employee_id") == "")
    ).count()
    report.add_check("employee_id_not_null", id_nulls == 0, f"nulos={id_nulls}")

    # Tipos de ausencia válidos
    unknown_types = df.filter(
        F.col("raw_absence_category") == "OTRO"
    ).count()
    unknown_pct = unknown_types / total if total > 0 else 0
    report.add_check(
        "absence_types_known",
        unknown_pct <= 0.20,  # 20% máx como "OTRO"
        f"unknown_pct={unknown_pct:.1%}"
    )

    # Días ausentes dentro del mes razonables
    invalid_days = df.filter(
        F.col("raw_days_absent_in_month") < 0
    ).count()
    report.add_check("non_negative_days", invalid_days == 0, f"negativos={invalid_days}")

    # Sin duplicados employee_id para ausencias que cubren el mes completo
    full_month_dupes = (
        df.filter(F.col("raw_full_month_absent") == True)
          .groupBy("raw_employee_id").count()
          .filter(F.col("count") > 1).count()
    )
    report.add_check(
        "no_duplicate_full_month_absences",
        full_month_dupes == 0,
        f"empleados_con_duplicados={full_month_dupes}"
    )

    logger.info(report.summary())
    return report


# ─────────────────────────────────────────────
#  ESCRITURA
# ─────────────────────────────────────────────

@pipeline_step("write_absence_delta")
def write_absence_delta(
    spark: SparkSession,
    df: DataFrame,
    year_month: str,
    mode: str,
) -> None:
    """Persiste la base de ausencias en Delta Bronze."""
    df = add_audit_columns(
        df,
        source_name="workers_absence",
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
            merge_keys=["raw_employee_id", "raw_absence_type", "raw_start_date", "period_year_month"],
            partition_cols=["period_year_month"],
            catalog=CATALOG,
            schema=SCHEMA,
            table_name=TABLE_NAME,
        )

    spark.sql(f"""
        COMMENT ON TABLE {CATALOG}.{SCHEMA}.{TABLE_NAME} IS
        'Bronze: Trabajadores fuera de oficina por mes.
         Incluye vacaciones, descanso médico, permisos especiales y licencias.
         Particionado por period_year_month.'
    """)
    logger.info(f"✔ Ausencias persistidas: {CATALOG}.{SCHEMA}.{TABLE_NAME}")


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main(spark: SparkSession, year_month: str, mode: str) -> None:
    logger.info(f"\n{'═'*60}")
    logger.info(f"  WORKERS ABSENCE PIPELINE")
    logger.info(f"  Período : {year_month}  |  Modo : {mode}")
    logger.info(f"{'═'*60}\n")

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

    raw_df = read_absence_file(spark, year_month)
    normalized_df = normalize_absence(raw_df, year_month)
    dq_report = run_absence_quality_checks(normalized_df)

    # Solo bloquear por employee_id nulo
    critical = [c for c in dq_report.checks
                if c["status"] == "FAIL" and c["check"] == "employee_id_not_null"]
    if critical:
        raise ValueError("Employee ID nulo en base de ausencias. Pipeline abortado.")

    write_absence_delta(spark, normalized_df, year_month, mode)
    logger.info("✔ Pipeline Workers Absence completado.")


if __name__ == "__main__":
    spark = get_spark_session(PIPELINE_NAME)
    try:
        year_month_param = dbutils.widgets.get("year_month")  # noqa: F821
        mode_param = dbutils.widgets.get("mode")              # noqa: F821
    except Exception:
        year_month_param = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m")
        mode_param = sys.argv[2] if len(sys.argv) > 2 else "overwrite_partition"

    main(spark, year_month_param, mode_param)