#pip install pyspark
#source .venv/bin/activate
from pyspark.sql import SparkSession
from pyspark.sql import functions as pyspark_functions
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType
import os, glob, shutil

# helper function for saving tables to single file csvs
# and not the jumbled mess that spark creates
def save_table(df, folder_name):
    output_dir = os.path.abspath(os.path.join("output", folder_name))
    output_path = f"file://{output_dir}"

    # 1. Write as a single partition CSV
    df.coalesce(1).write.format("csv").mode("overwrite").option("header", "true").save(output_path)

    # 2. Rename the generated part-*.csv file to <folder_name>.csv
    part_files = glob.glob(os.path.join(output_dir, "part-*.csv"))
    if part_files:
        final_file = os.path.join(output_dir, f"{folder_name}.csv")
        shutil.move(part_files[0], final_file)

    # 3. Remove _SUCCESS and hidden .crc files
    for extra in glob.glob(os.path.join(output_dir, "_SUCCESS*")) + glob.glob(os.path.join(output_dir, ".*.crc")):
        os.remove(extra)

    print(f"Saved {folder_name} to {final_file}")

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
    StructField("AGE", IntegerType(), True)
])

FILENAME = "cleaned/demographics_cleaned.csv"

if not os.path.exists(FILENAME):
    raise FileNotFoundError(f"'{FILENAME}' not found in current directory.")
    
print(f"Running locally with existing file: {FILENAME}")

# starting spark session and context
spark = SparkSession.builder.appName("Judge Demographic Analysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
print("SparkSession initiated")

dataframe = spark.read.csv(FILENAME, header=True, schema=custom_schema).toDF(*custom_schema.fieldNames())
dataframe.show(5)

# dataframes are named after the task they are for
# check docs/spark_requirements.pdf to see each one

df_2_1 = (
    dataframe
    .groupBy("GENDER")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.max("BIRTH_YEAR").alias("latest_birth_year"),
        pyspark_functions.round(pyspark_functions.avg("AGE"), 2).alias("avg_age"),
    )
)

df_2_1.show(5, truncate=True)
save_table(df_2_1, "2_1")

df_2_2 = (
    dataframe
    .groupBy("BIRTH_STATE", "BIRTH_CITY")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.round(pyspark_functions.avg("AGE"), 2).alias("avg_age"),
        pyspark_functions.max("AGE").alias("max_age"),
    )
    .filter(pyspark_functions.col("judge_count") >= 10)
    .orderBy(pyspark_functions.col("judge_count").desc())
)
df_2_2.show(5, truncate=True)
save_table(df_2_2, "2_2")

df_2_3 = (
    dataframe
    .groupBy("RACE_ETHNICITY", "GENDER")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.countDistinct("BIRTH_STATE").alias("distinct_birth_states"),
        pyspark_functions.count("DEATH_YEAR").alias("with_death_year"),
    )
    .orderBy(pyspark_functions.col("RACE_ETHNICITY").asc(), pyspark_functions.col("judge_count").desc())
)
df_2_3.show(5, truncate=True)
save_table(df_2_3, "2_3")

df_2_4 = (
    dataframe
    .filter(pyspark_functions.col("BIRTH_YEAR").isNotNull())
    .withColumn("birth_decade", (pyspark_functions.floor(pyspark_functions.col("BIRTH_YEAR") / 10) * 10).cast("int"))
    .groupBy("birth_decade", "GENDER")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.countDistinct("BIRTH_STATE").alias("distinct_birth_states"),
        pyspark_functions.round(pyspark_functions.avg("AGE"), 2).alias("avg_age"),
    )
    .orderBy(pyspark_functions.col("birth_decade").asc(), pyspark_functions.col("GENDER").asc())
)
df_2_4.show(5, truncate=True)
save_table(df_2_4, "2_4")

df_2_5 = (
    dataframe
    .filter(pyspark_functions.col("AGE").isNotNull())
    .withColumn(
        "age_category",
        pyspark_functions.when(pyspark_functions.col("AGE") < 50, "Under_50")
         .when(pyspark_functions.col("AGE").between(50, 59), "50_59")
         .when(pyspark_functions.col("AGE").between(60, 69), "60_69")
         .when(pyspark_functions.col("AGE").between(70, 79), "70_79")
         .when(pyspark_functions.col("AGE").between(80, 89), "80_89")
         .otherwise("90_plus")
    )
    .groupBy("age_category")
    .agg(
        pyspark_functions.count("*").alias("judge_count"),
        pyspark_functions.round(pyspark_functions.avg("AGE"), 2).alias("avg_age"),
        pyspark_functions.min("DEATH_YEAR").alias("earliest_death_year"),
        pyspark_functions.max("DEATH_YEAR").alias("latest_death_year"),
    )
)
df_2_5.show(5, truncate=True)
save_table(df_2_5, "2_5")