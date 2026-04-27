import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from pyspark.sql.functions import col, concat, lit, count, corr, floor, when
from pyspark.sql.types import IntegerType

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Load Job 2 output
dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
    database="flights",
    table_name="flights-timezone"
)
df = dynamic_frame.toDF()

# Task 1: Deduplication
total_before = df.count()
df_dedup = df.dropDuplicates()
total_after = df_dedup.count()
duplicates_removed = total_before - total_after

from pyspark.sql.functions import stddev, mean, round as spark_round

def get_stats(dataframe, cols):
    return dataframe.select(
        *[spark_round(mean(c), 0).alias(f"mean_{c}") for c in cols] +
         [spark_round(stddev(c), 0).alias(f"std_{c}") for c in cols]
    ).collect()[0]

cols = ["departure_delay", "air_time", "arrival_delay"]
before = get_stats(df, cols)
after = get_stats(df_dedup, cols)

mean_change = sum([abs(after[f"mean_{c}"] - before[f"mean_{c}"]) for c in cols])
std_change = sum([abs(after[f"std_{c}"] - before[f"std_{c}"]) for c in cols])

print(f"Task 1 answer: [{int(duplicates_removed)}, {int(mean_change)}, {int(std_change)}]")

# Task 2: Route popularity
df_routes = df_dedup.withColumn("Route", concat(col("origin_airport"), lit("-"), col("destination_airport")))
top10 = df_routes.groupBy("Route").count().orderBy(col("count").desc()).limit(10)
top10.show()
top10.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    "s3://mp9-flights-tableau-635245520742-us-east-1-an/job3-top10-routes/"
)

# Task 3: Correlation
corr_cols = ['scheduled_time', 'elapsed_time', 'diverted', 'departure_time', 'day']
correlations = {c: df_dedup.select(corr("departure_delay", c)).collect()[0][0] for c in corr_cols}
best = max(correlations, key=lambda x: abs(correlations[x]))
print(f"Task 3 answer: {best}")
print(f"All correlations: {correlations}")

# Task 4: Time-of-day bucketing
def get_bucket(hour):
    if 5 <= hour <= 11:
        return "Morning"
    elif 12 <= hour <= 17:
        return "Afternoon"
    elif (18 <= hour <= 23) or (0 <= hour <= 4):
        return "Night"
    else:
        return "Unknown"

from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

bucket_udf = udf(get_bucket, StringType())

df_final = df_dedup.withColumn(
    "DepartureTimeBucket",
    bucket_udf(floor(col("departure_time") / 100).cast(IntegerType()))
)

# Write final output to new S3 folder
sink = glueContext.getSink(
    connection_type="s3",
    path="s3://mp9-flights-tableau-635245520742-us-east-1-an/flights-final/",
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE"
)
sink.setCatalogInfo(
    catalogDatabase="flights",
    catalogTableName="flights-final"
)
sink.setFormat("json")
sink.writeFrame(DynamicFrame.fromDF(df_final, glueContext, "df_final"))

job.commit()