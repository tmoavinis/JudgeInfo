#pip install pyspark
#source .venv/bin/activate
from pyspark.sql import SparkSession
from pyspark.sql import functions as pyspark_functions
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType
import os, glob, shutil


# 1.1 nid & jid are kept as strings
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

FILENAME = "demographics.csv"

if not os.path.exists(FILENAME):
    raise FileNotFoundError(f"'{FILENAME}' not found in current directory.")
    
print(f"Running locally with existing file: {FILENAME}")

# starting spark session and context
spark = SparkSession.builder.appName("Judge Demographic Analysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
print("SparkSession initiated")

# 1.1 read csv with header
# 1.1 spark automatically converts empty cells to NULL values
dataframe_csv = spark.read.csv(FILENAME, header=True, schema=custom_schema).toDF(*custom_schema.fieldNames())

# 1.1 trim whitespace values
# 1.1 for some stupid fucking reason there were whitespace characters in empty cells
# said cell when trimmed have an empty string as a value and are replaced with None
dataframe_csv = dataframe_csv.select([
    pyspark_functions.when(pyspark_functions.trim(pyspark_functions.col(c)) == "", None).otherwise(pyspark_functions.col(c)).alias(c)
    for c in dataframe_csv.columns
])

# 1.2 in BIRTH_CITY replace each space with underscore
dataframe_csv = dataframe_csv.withColumn("BIRTH_CITY", pyspark_functions.regexp_replace("BIRTH_CITY", ' ', '_'))

# 1.2 capitalize every value in BIRTH_STATE
dataframe_csv = dataframe_csv.withColumn("BIRTH_STATE", pyspark_functions.upper(dataframe_csv["BIRTH_STATE"]))

# 1.2 uppercase test
#dataframe_csv = dataframe_csv.filter(dataframe_csv.BIRTH_STATE == "CANADA")
#dataframe_csv.show()

# 1.3 remove row with birth year = ca. 1793
dataframe_csv = dataframe_csv.filter(dataframe_csv.BIRTH_YEAR != "ca. 1793")

#dataframe_csv.printSchema()

# 1.3 cast birth and death year to int
dataframe_csv = dataframe_csv.withColumn("BIRTH_YEAR", dataframe_csv["BIRTH_YEAR"].cast(IntegerType()))
dataframe_csv = dataframe_csv.withColumn("DEATH_YEAR", dataframe_csv["DEATH_YEAR"].cast(IntegerType()))

#dataframe_csv.printSchema()

# 1.4 #judges born in [1940, 1960]
ny_1940_to_1960 = dataframe_csv.filter(
    (dataframe_csv.BIRTH_STATE == "NY") &
    (pyspark_functions.col("BIRTH_YEAR").cast("int").between(1940, 1960))).count()
print(ny_1940_to_1960) 


# 1.5 age column
birth_year = pyspark_functions.col("BIRTH_YEAR").cast("int")
death_year = pyspark_functions.col("DEATH_YEAR").cast("int")
age_calc = death_year - birth_year

dataframe_csv = dataframe_csv.withColumn(
    "AGE",
    pyspark_functions.when(
        birth_year.isNull() | death_year.isNull() | (age_calc < 0),
        None
    ).otherwise(age_calc)
)

dataframe_csv.show(10, truncate=True)

output_dir = os.path.abspath("cleaned")
output_path = f"file://{output_dir}"

# 1. Write as a single CSV file
dataframe_csv.coalesce(1).write.format("csv").mode("overwrite").option("header", "true").save(output_path)

# 2. Find the generated part-*.csv file and rename it
part_files = glob.glob(os.path.join(output_dir, "part-*.csv"))
if part_files:
    final_file = os.path.join(output_dir, "demographics_cleaned.csv")
    shutil.move(part_files[0], final_file)
    print(f"Saved cleaned file to: {final_file}")

# 3. Optional: remove Spark's _SUCCESS marker and .crc files
for extra in glob.glob(os.path.join(output_dir, "_SUCCESS*")) + glob.glob(os.path.join(output_dir, ".*.crc")):
    os.remove(extra)