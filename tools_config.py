"""
================================================================================
  TOOL USAGE PLATFORM — Source Configuration
  tools_config.py
  
  Centraliza la configuración de las 13 fuentes de herramientas corporativas.
  Cada fuente define su esquema, columnas clave y reglas de normalización.
================================================================================
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ToolSourceConfig:
    """Configuración por fuente de herramienta."""
    tool_id: str                          # ID único de la herramienta
    tool_name: str                        # Nombre descriptivo
    sharepoint_folder: str                # Subcarpeta en SharePoint
    sheet_name: Optional[str]            # Nombre de la hoja Excel (None = primera)
    header_row: int                       # Fila donde están los headers (0-indexed)
    employee_id_col: str                  # Columna con el ID del colaborador
    employee_name_col: Optional[str]      # Columna con nombre del colaborador
    usage_metric_cols: list[str]          # Columnas de métricas de uso
    date_col: Optional[str]              # Columna de fecha si existe en el archivo
    skip_rows: int                        # Filas a saltar antes del header
    extra_cols: list[str]                 # Columnas adicionales a preservar
    encoding: str                         # Encoding del archivo
    null_values: list[str]                # Valores que representan nulos


TOOL_SOURCES: dict[str, ToolSourceConfig] = {

    "T01_MICROSOFT365": ToolSourceConfig(
        tool_id="T01",
        tool_name="Microsoft 365",
        sharepoint_folder="Microsoft365",
        sheet_name="Usage",
        header_row=0,
        employee_id_col="UserPrincipalName",
        employee_name_col="DisplayName",
        usage_metric_cols=["TeamsMinutes", "OutlookEmails", "SharePointFiles",
                           "OneDriveFiles", "MeetingsAttended"],
        date_col="ReportDate",
        skip_rows=0,
        extra_cols=["Department", "AssignedProducts"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "#N/A", "na"]
    ),

    "T02_SALESFORCE": ToolSourceConfig(
        tool_id="T02",
        tool_name="Salesforce CRM",
        sharepoint_folder="Salesforce",
        sheet_name="LoginHistory",
        header_row=0,
        employee_id_col="Username",
        employee_name_col="FullName",
        usage_metric_cols=["LoginCount", "ActiveDays", "RecordsCreated",
                           "RecordsModified", "ReportsRun"],
        date_col="PeriodMonth",
        skip_rows=0,
        extra_cols=["Profile", "UserType", "LastLoginDate"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),

    "T03_SAP": ToolSourceConfig(
        tool_id="T03",
        tool_name="SAP ERP",
        sharepoint_folder="SAP",
        sheet_name=None,
        header_row=2,
        employee_id_col="PERNR",
        employee_name_col="ENAME",
        usage_metric_cols=["TransactionsExecuted", "LoginCount", "ActiveDays",
                           "ModulesAccessed"],
        date_col=None,
        skip_rows=2,
        extra_cols=["MANDT", "BUKRS", "UserGroup"],
        encoding="latin-1",
        null_values=["", "N/A", "NULL", "None", "0000000000"]
    ),

    "T04_POWERBI": ToolSourceConfig(
        tool_id="T04",
        tool_name="Power BI",
        sharepoint_folder="PowerBI",
        sheet_name="ActivityLog",
        header_row=0,
        employee_id_col="UserId",
        employee_name_col="UserDisplayName",
        usage_metric_cols=["ReportsViewed", "DashboardsViewed", "ReportsCreated",
                           "DatasetRefreshes", "SessionCount", "ActiveDays"],
        date_col="ActivityDate",
        skip_rows=0,
        extra_cols=["WorkspaceId", "WorkspaceName", "IsOnDedicatedCapacity"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),

    "T05_SERVICENOW": ToolSourceConfig(
        tool_id="T05",
        tool_name="ServiceNow",
        sharepoint_folder="ServiceNow",
        sheet_name="UserActivity",
        header_row=0,
        employee_id_col="user_id",
        employee_name_col="user_name",
        usage_metric_cols=["incidents_created", "incidents_resolved",
                           "tasks_completed", "login_count", "active_days"],
        date_col="report_period",
        skip_rows=0,
        extra_cols=["department", "role", "location"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "n/a"]
    ),

    "T06_CONFLUENCE": ToolSourceConfig(
        tool_id="T06",
        tool_name="Confluence",
        sharepoint_folder="Confluence",
        sheet_name="UserStats",
        header_row=1,
        employee_id_col="Email",
        employee_name_col="FullName",
        usage_metric_cols=["PagesCreated", "PagesEdited", "PagesViewed",
                           "CommentsAdded", "ActiveDays", "SpacesContributed"],
        date_col=None,
        skip_rows=1,
        extra_cols=["UserType", "Groups"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "-"]
    ),

    "T07_JIRA": ToolSourceConfig(
        tool_id="T07",
        tool_name="Jira",
        sharepoint_folder="Jira",
        sheet_name="ActivityReport",
        header_row=0,
        employee_id_col="accountId",
        employee_name_col="displayName",
        usage_metric_cols=["issuesCreated", "issuesResolved", "issuesUpdated",
                           "commentsAdded", "loggedHours", "activeDays",
                           "projectsInvolved"],
        date_col="reportMonth",
        skip_rows=0,
        extra_cols=["emailAddress", "accountType", "active"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),

    "T08_GITHUB": ToolSourceConfig(
        tool_id="T08",
        tool_name="GitHub Enterprise",
        sharepoint_folder="GitHub",
        sheet_name="Contributions",
        header_row=0,
        employee_id_col="github_username",
        employee_name_col="display_name",
        usage_metric_cols=["commits", "pull_requests_opened",
                           "pull_requests_merged", "code_reviews",
                           "issues_opened", "active_days", "repos_contributed"],
        date_col="period",
        skip_rows=0,
        extra_cols=["email", "team", "primary_language"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "0"]
    ),

    "T09_ZOOM": ToolSourceConfig(
        tool_id="T09",
        tool_name="Zoom",
        sharepoint_folder="Zoom",
        sheet_name="MeetingUsage",
        header_row=0,
        employee_id_col="Email",
        employee_name_col="Name",
        usage_metric_cols=["MeetingsHosted", "MeetingsJoined", "TotalMinutes",
                           "WebinarsAttended", "ActiveDays"],
        date_col="Month",
        skip_rows=0,
        extra_cols=["Department", "License"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),

    "T10_MIRO": ToolSourceConfig(
        tool_id="T10",
        tool_name="Miro",
        sharepoint_folder="Miro",
        sheet_name=None,
        header_row=0,
        employee_id_col="user_email",
        employee_name_col="user_name",
        usage_metric_cols=["boards_created", "boards_edited", "frames_created",
                           "collaborations", "active_days"],
        date_col=None,
        skip_rows=0,
        extra_cols=["team_name", "role", "plan_type"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "nan"]
    ),

    "T11_WORKDAY": ToolSourceConfig(
        tool_id="T11",
        tool_name="Workday HCM",
        sharepoint_folder="Workday",
        sheet_name="AccessLog",
        header_row=0,
        employee_id_col="Employee_ID",
        employee_name_col="Employee_Name",
        usage_metric_cols=["LoginCount", "TransactionsCompleted", "ReportsAccessed",
                           "SelfServiceActions", "ActiveDays"],
        date_col="Report_Period",
        skip_rows=0,
        extra_cols=["Cost_Center", "Job_Profile", "Location"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),

    "T12_TABLEAU": ToolSourceConfig(
        tool_id="T12",
        tool_name="Tableau",
        sharepoint_folder="Tableau",
        sheet_name="UserActivity",
        header_row=0,
        employee_id_col="login_name",
        employee_name_col="friendly_name",
        usage_metric_cols=["views_loaded", "dashboards_accessed",
                           "workbooks_published", "datasource_connections",
                           "active_days", "total_session_duration_minutes"],
        date_col="activity_month",
        skip_rows=0,
        extra_cols=["site_role", "last_login", "license_type"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None", "0"]
    ),

    "T13_COUPA": ToolSourceConfig(
        tool_id="T13",
        tool_name="Coupa Procurement",
        sharepoint_folder="Coupa",
        sheet_name="UserReport",
        header_row=0,
        employee_id_col="user_login",
        employee_name_col="user_full_name",
        usage_metric_cols=["requisitions_created", "purchase_orders_approved",
                           "invoices_processed", "login_count", "active_days"],
        date_col="report_date",
        skip_rows=0,
        extra_cols=["department", "cost_center", "approval_level"],
        encoding="utf-8",
        null_values=["", "N/A", "NULL", "None"]
    ),
}


# Configuración global de rutas en ADLS / Databricks
STORAGE_CONFIG = {
    "base_path": "abfss://datalake@<storage_account>.dfs.core.windows.net",
    "raw_path": "abfss://datalake@<storage_account>.dfs.core.windows.net/raw/tool_usage",
    "bronze_path": "abfss://datalake@<storage_account>.dfs.core.windows.net/bronze/tool_usage",
    "silver_path": "abfss://datalake@<storage_account>.dfs.core.windows.net/silver/tool_usage",
    "gold_path": "abfss://datalake@<storage_account>.dfs.core.windows.net/gold/tool_usage",
    "sharepoint_mount": "/mnt/sharepoint/tool_usage",
    "catalog": "corporate_analytics",
    "bronze_schema": "bronze",
    "silver_schema": "silver",
    "gold_schema": "gold",
}

# Configuración de calidad de datos
DQ_CONFIG = {
    "min_employee_id_length": 3,
    "max_null_pct_allowed": 0.30,        # 30% máximo de nulos por columna de métrica
    "min_rows_expected": 10,             # Mínimo de filas esperadas por archivo
    "max_active_days_per_month": 31,
    "partition_date_format": "yyyy-MM",  # Formato de partición: año-mes
}