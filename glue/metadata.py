import sys
import boto3
from botocore.exceptions import ClientError
from datetime import datetime, date
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import regexp_replace, to_timestamp, col
from pyspark.sql.functions import trim, regexp_replace
from pyspark.sql.functions import (
    col,
    to_timestamp,
    current_timestamp,
    lit,
    row_number,
    date_format,
    max as spark_max,
    when,
    length
)
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit
from pyspark.sql.window import Window
import pyspark.sql.types as T
import logging
logger = logging.getLogger("glue_incremental")
logger.setLevel(logging.INFO)
# job args
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
JOB_NAME = args["JOB_NAME"]
# update this to your bucket
S3_BUCKET = "sales-data-demo12"
RAW_PREFIX = "raw/"
RAW_BASE = f"s3://{S3_BUCKET}/{RAW_PREFIX}"
PROCESSED_PATH = f"s3://{S3_BUCKET}/processed/"
METADATA_KEY = "metadata/last_load_time.txt"
# glue and spark
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, args)
# s3 client
s3 = boto3.client("s3")
def read_watermark():
    try:
        resp = s3.get_object(Bucket=S3_BUCKET, Key=METADATA_KEY)
        text = resp["Body"].read().decode("utf-8").strip()
        print("Read watermark:", text)
        return text
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            return "1900-01-01 00:00:00"
        raise
def write_watermark(ts_str: str):
    s3.put_object(Bucket=S3_BUCKET, Key=METADATA_KEY, Body=ts_str)
    print("Wrote watermark:", ts_str)
def s3_prefix_exists(prefix: str) -> bool:
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix, MaxKeys=1)
    return "Contents" in resp
def list_raw_date_folders():
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=S3_BUCKET, Prefix=RAW_PREFIX, Delimiter="/")
    prefixes = []
    for p in pages:
        for cp in p.get("CommonPrefixes", []):
            prefixes.append(cp.get("Prefix"))
    return prefixes
# read watermark
last_load_time_str = read_watermark()
try:
    last_load_dt = datetime.strptime(last_load_time_str, "%Y-%m-%d %H:%M:%S")
except Exception:
    last_load_dt = datetime.strptime(last_load_time_str.split()[0], "%Y-%m-%d")
wm_date = last_load_dt.date()
# list raw folders and select those newer than watermark date
date_folders = list_raw_date_folders()
print("folders", date_folders)
paths_to_read = []
for folder in date_folders:
    if "dt=" not in folder:
        print("Not correct format")
        continue
    dt_str = folder.rstrip("/").split("dt=")[1]
    try:
        if "-" in dt_str:
            dt_val = datetime.strptime(dt_str, "%Y-%m-%d").date()
        else:
            dt_val = datetime.strptime(dt_str, "%Y%m%d").date()
    except ValueError:
        print(f"Skipping folder with unrecognized date format: {dt_str}")
        continue
    print("dt_val:", dt_val, "wm_date:", wm_date)
    if dt_val > wm_date:
        paths_to_read.append(f"s3://{S3_BUCKET}/{folder}")
if len(paths_to_read) == 0:
    print("No raw date folders newer than watermark. Exiting.")
    job.commit()
print("Reading raw paths:", paths_to_read)
# Read the CSVs in the selected date folders
raw_df = (
    spark.read.option("header", True)
    .csv(paths_to_read)
)
print("Raw data sample:")
raw_df.select("order_id", "last_updated").show(5, truncate=False)
# Cast numeric column
raw_df = raw_df.withColumn("amount", col("amount").cast(T.DoubleType()))
# FIXED: Better approach for timestamp parsing with inconsistent formatting
# First, let's see what we're working with
print("Sample last_updated values:")
raw_df.select("last_updated").distinct().show(20, truncate=False)
# Approach 1: Use multiple parsing attempts with different formats
def parse_timestamp_robust(df):
    """Try multiple timestamp formats to handle inconsistent data"""
    # Clean the timestamp string first
    df_clean = df.withColumn(
        "last_updated_clean",
        trim(regexp_replace(col("last_updated"), "  +", " "))
    )
    # Try multiple timestamp formats
    df_parsed = df_clean.withColumn(
        "last_updated_ts",
        when(
            to_timestamp(col("last_updated_clean"), "M/d/yyyy H:mm").isNotNull(),
            to_timestamp(col("last_updated_clean"), "M/d/yyyy H:mm")
        ).when(
            to_timestamp(col("last_updated_clean"), "MM/dd/yyyy HH:mm").isNotNull(),
            to_timestamp(col("last_updated_clean"), "MM/dd/yyyy HH:mm")
        ).when(
            to_timestamp(col("last_updated_clean"), "M/d/yyyy HH:mm").isNotNull(),
            to_timestamp(col("last_updated_clean"), "M/d/yyyy HH:mm")
        ).when(
            to_timestamp(col("last_updated_clean"), "MM/d/yyyy H:mm").isNotNull(),
            to_timestamp(col("last_updated_clean"), "MM/d/yyyy H:mm")
        ).otherwise(lit(None))
    )
    return df_parsed
# Parse timestamps
raw_df = parse_timestamp_robust(raw_df)
print("After timestamp parsing:")
raw_df.select("order_id", "last_updated", "last_updated_ts").show(10, truncate=False)
# Check for any failed parses
failed_parses = raw_df.filter(col("last_updated_ts").isNull())
if failed_parses.count() > 0:
    print(f"WARNING: {failed_parses.count()} records failed timestamp parsing:")
    failed_parses.select("last_updated").show(truncate=False)
    # If we have failed parses, let's try a more aggressive approach
    print("Trying alternative parsing approach...")
    # Use regex to extract date components and build proper timestamp
    from pyspark.sql.functions import regexp_extract, concat_ws, lpad
    raw_df = raw_df.withColumn(
        "month", regexp_extract(col("last_updated"), r"^(\d+)/", 1)
    ).withColumn(
        "day", regexp_extract(col("last_updated"), r"^(\d+)/(\d+)/", 2)
    ).withColumn(
        "year", regexp_extract(col("last_updated"), r"^(\d+)/(\d+)/(\d+)", 3)
    ).withColumn(
        "time_part", regexp_extract(col("last_updated"), r"\s+(\d+:\d+)", 1)
    ).withColumn(
        "normalized_ts",
        concat_ws(
            "-",
            col("year"),
            lpad(col("month"), 2, "0"),
            lpad(col("day"), 2, "0")
        )
    ).withColumn(
        "normalized_ts",
        concat_ws(" ", col("normalized_ts"), col("time_part"))
    )
    # If last_updated_ts is still null, use the normalized version
    raw_df = raw_df.withColumn(
        "last_updated_ts",
        when(
            col("last_updated_ts").isNotNull(),
            col("last_updated_ts")
        ).otherwise(
            to_timestamp(col("normalized_ts"), "yyyy-MM-dd HH:mm")
        )
    )
    # Clean up temporary columns
    raw_df = raw_df.drop("month", "day", "year", "time_part", "normalized_ts", "last_updated_clean")
print("Final timestamp parsing result:")
raw_df.select("order_id", "last_updated", "last_updated_ts").show(10, truncate=False)
# Check if we still have null timestamps
null_timestamps = raw_df.filter(col("last_updated_ts").isNull()).count()
if null_timestamps > 0:
    print(f"ERROR: {null_timestamps} records still have null timestamps. Cannot proceed.")
    job.commit()
# Convert watermark to timestamp
wm_ts_literal = datetime.strptime(last_load_time_str, "%Y-%m-%d %H:%M:%S")
print(f'wm_ts_literal: {wm_ts_literal}')
# Filter using the parsed timestamp column
incremental_df = raw_df.filter(col("last_updated_ts") > lit(wm_ts_literal))
print(f"Records after filtering: {incremental_df.count()}")
if incremental_df.count() > 0:
    incremental_df.select("order_id", "last_updated", "last_updated_ts").show(truncate=False)
# Check if there are new records
if incremental_df.limit(1).count() == 0:
    print("No new or updated records after timestamp filter. Exiting.")
    job.commit()
# Deduplicate incoming rows by order_id keeping latest last_updated_ts
w_inc = Window.partitionBy("order_id").orderBy(col("last_updated_ts").desc())
incoming_dedup = incremental_df.withColumn("rn", row_number().over(w_inc)).filter(col("rn") == 1).drop("rn")
incoming_dedup = incoming_dedup.withColumn("load_timestamp", current_timestamp())
# Create dt column from last_updated_ts
incoming_dedup = incoming_dedup.withColumn("dt", date_format(col("last_updated_ts"), "yyyy-MM-dd"))
# Collect affected region dt pairs
pairs = incoming_dedup.select("region", "dt").distinct().collect()
region_dt_pairs = [(row["region"], row["dt"]) for row in pairs]
print("Affected region dt pairs:", region_dt_pairs)
# Set dynamic overwrite mode
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
def read_existing_partition(region: str, dt_str: str) -> DataFrame:
    prefix = f"processed/region={region}/dt={dt_str}/"
    if s3_prefix_exists(prefix):
        path = PROCESSED_PATH + f"region={region}/dt={dt_str}/"
        try:
            df = spark.read.parquet(path)
            return df
        except Exception as e:
            print("Error reading existing partition path", path, "exception", e)
            return None
    else:
        return None
# Process each partition pair individually
for region, dt_str in region_dt_pairs:
    print("Processing region", region, "dt", dt_str)
    existing_part = read_existing_partition(region, dt_str)
    new_rows = incoming_dedup.filter((col("region") == region) & (col("dt") == dt_str))
    if existing_part is None:
        merged = new_rows
    else:
        merged = existing_part.unionByName(new_rows, allowMissingColumns=True)
    # Final dedupe for this partition by order_id keep latest last_updated_ts
    w_final = Window.partitionBy("order_id").orderBy(col("last_updated_ts").desc())
    final_part = merged.withColumn("rn", row_number().over(w_final)).filter(col("rn") == 1).drop("rn")
    # Ensure dt column exists on final dataframe
    if "dt" not in final_part.columns:
        final_part = final_part.withColumn("dt", lit(dt_str))
    # Write back only this partition
    final_part.write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy("region", "dt").parquet(PROCESSED_PATH)
    print("Wrote partition region", region, "dt", dt_str)
# Update watermark to max last_updated_ts from incoming_dedup
new_max_ts = incoming_dedup.agg(spark_max("last_updated_ts").alias("max_ts")).collect()[0]["max_ts"]
if new_max_ts is None:
    print("No new max timestamp found, skipping watermark update.")
else:
    if isinstance(new_max_ts, datetime):
        new_wm_str = new_max_ts.strftime("%Y-%m-%d %H:%M:%S")
    else:
        new_wm_str = str(new_max_ts)
    write_watermark(new_wm_str)
job.commit()
print("Incremental job completed")