"""
Bronze layer input validation for the healthcare medallion pipeline.

GOAL
----
Catch bad source data at the front door so Silver and Gold never inherit
broken rows. This is the project's data-quality gate between raw CSV landing
zone and trusted Bronze tables.

FLOW (per Autoloader micro-batch)
---------------------------------
  1. Apply entity-specific business rules (nulls, enums, dates, FK checks)
  2. Tag each failed row with a machine-readable rejection_reason
  3. Route rows:
       valid   -> ibrahim.bronze.<entity>_raw
       invalid -> ibrahim.bronze.quarantine_<entity>_raw

WHY QUARANTINE INSTEAD OF FAILING THE JOB?
-----------------------------------------
A few bad rows should not stop the whole pipeline. Quarantine lets ops teams
review, fix, and re-ingest bad records while good data keeps flowing downstream.

Used by all four Bronze ingestion notebooks via foreachBatch.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    row_number,
    to_date,
    trim,
    when,
)
from pyspark.sql.window import Window


def _is_blank(column):
    """Return True when a value is null or only whitespace."""
    return column.isNull() | (trim(column) == "")


def _mark_duplicates(df: DataFrame, key_col: str, order_cols: list[str] | None = None) -> DataFrame:
    """
    Detect duplicate primary keys within a single batch.

    Goal: enforce one canonical row per business key (e.g. patient_id).
    When duplicates appear, keep the best candidate row and quarantine the rest
    so dimension merges downstream do not oscillate between conflicting values.
    """
    order_exprs = [col(c).desc_nulls_last() for c in (order_cols or [])] or [lit(1)]
    window = Window.partitionBy(key_col).orderBy(*order_exprs)
    return (
        df.withColumn("_row_num", row_number().over(window))
        .withColumn(
            "rejection_reason",
            when(
                col("rejection_reason").isNull() & (col("_row_num") > 1),
                lit(f"DUPLICATE_{key_col.upper()}"),
            ).otherwise(col("rejection_reason")),
        )
        .drop("_row_num")
    )


def _split_and_write(
    df: DataFrame,
    bronze_table: str,
    quarantine_table: str,
    source_columns: list[str],
) -> None:
    """
    Split a validated batch into trusted vs rejected paths.

    Goal: physically separate good and bad data at write time.
    - Valid rows feed Silver dimensions and Gold KPIs.
    - Quarantine rows keep rejection_reason for auditing and manual remediation.
    """
    audit_columns = source_columns + ["rejection_reason", "quarantine_timestamp"]
    quarantined = (
        df.filter(col("rejection_reason").isNotNull())
        .withColumn("quarantine_timestamp", current_timestamp())
    )
    valid = df.filter(col("rejection_reason").isNull()).drop("rejection_reason")

    if valid.count() > 0:
        valid.write.format("delta").mode("append").saveAsTable(bronze_table)

    if quarantined.count() > 0:
        (
            quarantined.select(*[c for c in audit_columns if c in quarantined.columns])
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(quarantine_table)
        )


def validate_patient_batch(batch_df: DataFrame) -> DataFrame:
    """
    Validate patient master rows before they become the patient dimension source.

    Goal: ensure every patient has an identifiable key, usable demographics,
    and no duplicate IDs. Invalid rows cannot safely join to visits in Silver.
    """
    if "_rescued_data" in batch_df.columns:
        batch_df = batch_df.drop("_rescued_data")

    validated = (
        batch_df.withColumn("rejection_reason", lit(None).cast("string"))
        .withColumn(
            "rejection_reason",
            when(_is_blank(col("patient_id")), lit("NULL_PATIENT_ID"))
            .when(_is_blank(col("dob")), lit("NULL_DOB"))
            .when(
                col("gender").isNotNull() & ~col("gender").isin("M", "F", "O", "U"),
                lit("INVALID_GENDER"),
            )
            .when(
                _is_blank(col("first_name")) & _is_blank(col("last_name")),
                lit("NULL_PATIENT_NAME"),
            )
            .otherwise(col("rejection_reason")),
        )
    )
    return _mark_duplicates(validated, "patient_id", ["created_at"])


def validate_hospital_batch(batch_df: DataFrame) -> DataFrame:
    """
    Validate hospital reference data used for operational and cost KPIs.

    Goal: guarantee each hospital has a stable ID, readable name, and realistic
    operational attributes (bed_count, hospital_type) for Gold aggregations.
    """
    if "_rescued_data" in batch_df.columns:
        batch_df = batch_df.drop("_rescued_data")

    validated = (
        batch_df.withColumn("rejection_reason", lit(None).cast("string"))
        .withColumn(
            "rejection_reason",
            when(_is_blank(col("hospital_id")), lit("NULL_HOSPITAL_ID"))
            .when(_is_blank(col("hospital_name")), lit("NULL_HOSPITAL_NAME"))
            .when(col("bed_count").isNotNull() & (col("bed_count") < 0), lit("NEGATIVE_BED_COUNT"))
            .when(
                col("hospital_type").isNotNull()
                & ~col("hospital_type").isin("Private", "Government"),
                lit("INVALID_HOSPITAL_TYPE"),
            )
            .otherwise(col("rejection_reason")),
        )
    )
    return _mark_duplicates(validated, "hospital_id", ["bed_count"])


def validate_diagnosis_batch(batch_df: DataFrame) -> DataFrame:
    """
    Validate diagnosis reference data that powers disease-level analytics.

    Goal: every diagnosis must map to a category (e.g. Cardiology) so Gold can
    answer questions like 'which disease drives readmissions or highest cost'.
    """
    if "_rescued_data" in batch_df.columns:
        batch_df = batch_df.drop("_rescued_data")

    validated = (
        batch_df.withColumn("rejection_reason", lit(None).cast("string"))
        .withColumn(
            "rejection_reason",
            when(_is_blank(col("diagnosis_code")), lit("NULL_DIAGNOSIS_CODE"))
            .when(_is_blank(col("diagnosis_desc")), lit("NULL_DIAGNOSIS_DESC"))
            .when(_is_blank(col("diagnosis_category")), lit("NULL_DIAGNOSIS_CATEGORY"))
            .when(
                col("is_chronic").isNotNull() & ~col("is_chronic").isin(0, 1),
                lit("INVALID_IS_CHRONIC"),
            )
            .otherwise(col("rejection_reason")),
        )
    )
    return _mark_duplicates(validated, "diagnosis_code", ["is_chronic"])


def validate_visit_batch(batch_df: DataFrame) -> DataFrame:
    """
    Validate visit fact rows — the core transactional feed for the whole pipeline.

    Goal: a visit must reference real patients/hospitals/diagnoses and contain
    coherent dates and costs. This protects readmission logic and financial KPIs
    in Gold from orphan keys or impossible timelines (discharge before admission).
    """
    if "_rescued_data" in batch_df.columns:
        batch_df = batch_df.drop("_rescued_data")

    validated = (
        batch_df.withColumn("rejection_reason", lit(None).cast("string"))
        .withColumn("admission_date_parsed", to_date(col("admission_date")))
        .withColumn("discharge_date_parsed", to_date(col("discharge_date")))
        .withColumn(
            "rejection_reason",
            when(_is_blank(col("visit_id")), lit("NULL_VISIT_ID"))
            .when(_is_blank(col("patient_id")), lit("NULL_PATIENT_ID"))
            .when(_is_blank(col("hospital_id")), lit("NULL_HOSPITAL_ID"))
            .when(col("admission_date_parsed").isNull(), lit("NULL_OR_INVALID_ADMISSION_DATE"))
            .when(col("discharge_date_parsed").isNull(), lit("NULL_OR_INVALID_DISCHARGE_DATE"))
            .when(
                col("admission_date_parsed").isNotNull()
                & col("discharge_date_parsed").isNotNull()
                & (col("discharge_date_parsed") < col("admission_date_parsed")),
                lit("DISCHARGE_BEFORE_ADMISSION"),
            )
            .when(col("cost").isNull(), lit("NULL_COST"))
            .when(col("cost").isNotNull() & (col("cost") < 0), lit("NEGATIVE_COST"))
            .when(
                col("visit_type").isNotNull()
                & ~col("visit_type").isin("Inpatient", "Outpatient", "Emergency"),
                lit("INVALID_VISIT_TYPE"),
            )
            .when(
                col("discharge_disposition").isNotNull()
                & ~col("discharge_disposition").isin("Home", "Transfer", "Deceased"),
                lit("INVALID_DISCHARGE_DISPOSITION"),
            )
            .otherwise(col("rejection_reason")),
        )
        .drop("admission_date_parsed", "discharge_date_parsed")
    )

    spark = batch_df.sparkSession

    # Referential integrity: visits must point to masters already loaded in Bronze.
    # Visits Bronze task is intentionally scheduled AFTER patient/hospital/diagnosis Bronze.
    if spark.catalog.tableExists("ibrahim.bronze.patient_raw"):
        patient_ids = [
            row.patient_id
            for row in spark.read.table("ibrahim.bronze.patient_raw")
            .select("patient_id")
            .distinct()
            .collect()
        ]
        validated = validated.withColumn(
            "rejection_reason",
            when(
                col("rejection_reason").isNull() & ~col("patient_id").isin(patient_ids),
                lit("ORPHAN_PATIENT_ID"),
            ).otherwise(col("rejection_reason")),
        )

    # FK check: hospital must already exist in Bronze hospital_raw
    if spark.catalog.tableExists("ibrahim.bronze.hospital_raw"):
        hospital_ids = [
            row.hospital_id
            for row in spark.read.table("ibrahim.bronze.hospital_raw")
            .select("hospital_id")
            .distinct()
            .collect()
        ]
        validated = validated.withColumn(
            "rejection_reason",
            when(
                col("rejection_reason").isNull() & ~col("hospital_id").isin(hospital_ids),
                lit("ORPHAN_HOSPITAL_ID"),
            ).otherwise(col("rejection_reason")),
        )

    # FK check: diagnosis must already exist in Bronze diagnosis_raw
    if spark.catalog.tableExists("ibrahim.bronze.diagnosis_raw"):
        diagnosis_codes = [
            row.diagnosis_code
            for row in spark.read.table("ibrahim.bronze.diagnosis_raw")
            .select("diagnosis_code")
            .distinct()
            .collect()
        ]
        validated = validated.withColumn(
            "rejection_reason",
            when(
                col("rejection_reason").isNull()
                & col("diagnosis_code").isNotNull()
                & ~col("diagnosis_code").isin(diagnosis_codes),
                lit("ORPHAN_DIAGNOSIS_CODE"),
            ).otherwise(col("rejection_reason")),
        )

    return _mark_duplicates(validated, "visit_id", ["admission_date"])


def process_patient_batch(batch_df, batch_id, bronze_table, quarantine_table):
    """Entry point for patient Autoloader batches — validate then route to Bronze or quarantine."""
    if batch_df.isEmpty():
        return
    validated = validate_patient_batch(batch_df)
    source_columns = [c for c in validated.columns if c != "rejection_reason"]
    _split_and_write(validated, bronze_table, quarantine_table, source_columns)


def process_hospital_batch(batch_df, batch_id, bronze_table, quarantine_table):
    """Entry point for hospital Autoloader batches — validate then route to Bronze or quarantine."""
    if batch_df.isEmpty():
        return
    validated = validate_hospital_batch(batch_df)
    source_columns = [c for c in validated.columns if c != "rejection_reason"]
    _split_and_write(validated, bronze_table, quarantine_table, source_columns)


def process_diagnosis_batch(batch_df, batch_id, bronze_table, quarantine_table):
    """Entry point for diagnosis Autoloader batches — validate then route to Bronze or quarantine."""
    if batch_df.isEmpty():
        return
    validated = validate_diagnosis_batch(batch_df)
    source_columns = [c for c in validated.columns if c != "rejection_reason"]
    _split_and_write(validated, bronze_table, quarantine_table, source_columns)


def process_visit_batch(batch_df, batch_id, bronze_table, quarantine_table):
    """Entry point for visit Autoloader batches — validate then route to Bronze or quarantine."""
    if batch_df.isEmpty():
        return
    validated = validate_visit_batch(batch_df)
    source_columns = [c for c in validated.columns if c != "rejection_reason"]
    _split_and_write(validated, bronze_table, quarantine_table, source_columns)
