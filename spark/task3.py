#pip install pyspark
#source .venv/bin/activate
from pyspark.sql import SparkSession
from pyspark.sql import functions as pyspark_functions
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType
import os, glob, shutil

custom_schema = StructType([
    # ID fields
    StructField("NID", StringType(), True),
    StructField("JID", StringType(), True),
    # Name fields
    StructField("LAST_NAME", StringType(), True),
    StructField("FIRST_NAME", StringType(), True),
    StructField("MIDDLE_NAME", StringType(), True),
    StructField("SUFFIX", StringType(), True),
    # Birth data fields
    StructField("BIRTH_MONTH", StringType(), True),
    StructField("BIRTH_DAY", StringType(), True),
    StructField("BIRTH_YEAR", StringType(), True),
    StructField("BIRTH_CITY", StringType(), True),
    StructField("BIRTH_STATE", StringType(), True),
    # Death data fields
    StructField("DEATH_MONTH", StringType(), True),
    StructField("DEATH_DAY", StringType(), True),
    StructField("DEATH_YEAR", StringType(), True),
    StructField("DEATH_CITY", StringType(), True),
    StructField("DEATH_STATE", StringType(), True),
    # Misc data fields
    StructField("GENDER", StringType(), True),
    StructField("RACE_ETHNICITY", StringType(), True),
])

# starting spark session and context
spark = SparkSession.builder.appName("Judge Demographic Analysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
print("SparkSession initiated")

input_dir = os.path.abspath("stream_input")
output_dir = os.path.abspath("stream_output")
checkpoint_dir = os.path.abspath("stream_checpoints")

os.makedirs(input_dir, exist_ok=True)
os.makedirs(output_dir, exist_ok=True)
os.makedirs(checkpoint_dir, exist_ok=True)

stream_df = (
    spark.readStream
    .option("header", "true")
    .schema(custom_schema)
    .csv(f"file://{input_dir}")
)

stream_df = stream_df.select([
    pyspark_functions.when(pyspark_functions.trim(pyspark_functions.col(c)) == "", None).otherwise(pyspark_functions.col(c)).alias(c)
    for c in stream_df.columns
])

stream_df = stream_df.withColumn("BIRTH_CITY", pyspark_functions.regexp_replace("BIRTH_CITY", ' ', '_'))

# 1.2 capitalize every value in BIRTH_STATE
stream_df = stream_df.withColumn("BIRTH_STATE", pyspark_functions.upper(stream_df["BIRTH_STATE"]))
stream_df = stream_df.filter(stream_df.BIRTH_YEAR != "ca. 1793")
stream_df = stream_df.withColumn("BIRTH_YEAR", stream_df["BIRTH_YEAR"].cast(IntegerType()))
stream_df = stream_df.withColumn("DEATH_YEAR", stream_df["DEATH_YEAR"].cast(IntegerType()))
birth_year = pyspark_functions.col("BIRTH_YEAR").cast("int")
death_year = pyspark_functions.col("DEATH_YEAR").cast("int")
age_calc = death_year - birth_year

stream_df = stream_df.withColumn(
    "AGE",
    pyspark_functions.when(
        birth_year.isNull() | death_year.isNull() | (age_calc < 0),
        None
    ).otherwise(age_calc)
)

stream_df = (
    stream_df
    .groupBy("BIRTH_STATE", "BIRTH_CITY")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.round(pyspark_functions.avg("AGE"), 2).alias("avg_age"),
        pyspark_functions.max("AGE").alias("max_age"),
    )
    .filter(pyspark_functions.col("judge_count") >= 10)
    .orderBy(pyspark_functions.col("judge_count").desc())
)

def write_batch_to_csv(batch_df, batch_id):
    # Skip empty batches
    if batch_df.isEmpty():
        return

    (
        batch_df.orderBy(pyspark_functions.col("judge_count").desc())
        .coalesce(1)
        .write.format("csv")
        .mode("overwrite")
        .option("header", "true")
        .save(f"file://{output_dir}")
    )

    # Rename part-*.csv to a clean filename and remove extra Spark files
    part_files = glob.glob(os.path.join(output_dir, "part-*.csv"))
    if part_files:
        final_file = os.path.join(output_dir, "streaming.csv")
        shutil.move(part_files[0], final_file)

    for extra in glob.glob(os.path.join(output_dir, "_SUCCESS*")) + glob.glob(os.path.join(output_dir, ".*.crc")):
        os.remove(extra)

    print(f"[Batch {batch_id}] Updated streaming stats saved to {output_dir}/streaming.csv")

query = (
    stream_df.writeStream
    .outputMode("complete")
    .foreachBatch(write_batch_to_csv)
    .option("checkpointLocation", f"file://{checkpoint_dir}")
    .start()
)

print(f"Watching '{input_dir}' for CSV files... Press Ctrl+C to stop.")
query.awaitTermination()

