import sys
import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from pyspark.sql.functions import col, floor, when
from pyspark.sql.types import IntegerType

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
# Get Spark context
sc = SparkContext()
# From spark context get glue context and spark session
glueContext = GlueContext(sc)
# Create and init job
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Begin TODOs - add your code starting from here. Comments
# are provided for each statement that you may need to add.

# 1. Create a Glue client to access the Data Catalog API
client = boto3.client('glue')

# 2. Create a dynamic frame from AWS Glue catalog table. In the following lines
# use the create_dynamic_frame.from_catalog() API of the GlueContext class. Use
# the Glue catalog database and table name (output of job 1) as arguments.
dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
    database = "flights",
    table_name = "flights-uncanceled"
)

# 3. Get Spark dataframe from the Glue dynamic frame created above
# syntax: spark_df = dyf.toDF()
df = dynamic_frame.toDF()

# 4. Create a new time_zone_difference column and add it to the Spark data frame.
# See the MP description on how to calculate the value of the time zone
# difference between the arrival and departure airports. You may need to check the
# data type when doing the time zone difference calculations to get the correct values.

# time_zone_difference = (col("scheduled_arrival / 100)*60 + (col("scheduled_arrival % 100) - ((col("scheduled_departure / 100)*60 + (col("scheduled_departure % 100) + col("scheduled_time)%(24*60)
# This needs to be a new DataFrame column using withColumn(), not a standalone variable.
# And column references in PySpark expressions use col("column_name") not col("column_name when inside withColumn.

df = df.withColumn("time_zone_difference", 
    floor(col("scheduled_arrival") / 100) * 60 + (col("scheduled_arrival") % 100)
    - (floor(col("scheduled_departure") / 100) * 60 + (col("scheduled_departure") % 100) 
       + col("scheduled_time")) % 1440
).withColumn("time_zone_difference",
    when(col("time_zone_difference") < -720, col("time_zone_difference") + 1440)
    .when(col("time_zone_difference") > 720, col("time_zone_difference") - 1440)
    .otherwise(col("time_zone_difference"))
)
# 5. Convert Spark data frame back to Glue dynamic frame
# Note - you can do step 4 using AWS Glue dynamic frame APIs also if you want
# to avoid steps 3 and 5. However, it maybe easier to do the transformations
# in step 4 using Spark data frame.
dynamic_frame = DynamicFrame.fromDF(df, glueContext, "dynamic_frame")

# df.withColumn() does NOT update the Glue Data Catalog schema. Athena reads that schema to know what columns exist. 
# So you need to do two separate things:
# Tell the Glue catalog the table now has this new column (steps 6-10)

# 6. Get the existing Glue catalog table schema. You can use the glue client
# created in step 1 and use its get_table() API to get the table schema which
# will be a python dictionary. You can see get_table() request and response syntax here: #modified
# https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/glue/client/get_table.html

response = client.get_table(
    DatabaseName='flights', # REQUIRED: Name of the database
    Name='flights-uncanceled'         # REQUIRED: Name of the table
)

table = response['Table']

# 7. Delete the following fields in the table schema dictionary as
# the update_table API gives ParamValidationError when these fields are present:
# 'UpdateTime', 'IsRegisteredWithLakeFormation', 'CreatedBy', 'DatabaseName',
# 'CreateTime', 'CatalogId'. If there is an error related to 'VersionId', that
# field also needs to be deleted. #added: IsMultiDialectView from instructions.
del table['UpdateTime']
del table['IsRegisteredWithLakeFormation']
del table['CreatedBy']
del table['DatabaseName']
del table['CreateTime']
del table['CatalogId']
table.pop('VersionId', None)          # ← add this
table.pop('IsMultiDialectView', None) # ← add this

# 8. Define the new column 'time_zone_difference' to be added to the table schema
new_column = {
    'Name': 'time_zone_difference',
    'Type': 'int'
}
# 9. Append the new column info to the table dictionary (obtained in step 6) columns list
table['StorageDescriptor']['Columns'].append(new_column)

# 10. Update the table with the new schema. Use the update_table() API of glue client:
# https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/glue/client/update_table.html
client.update_table(
    DatabaseName='flights',
    TableInput=table
)

# 11. Get the output S3 bucket in which the transformed table data will be
# stored. Use the getSink() API of the GlueContext class.
sink = glueContext.getSink(
    connection_type="s3",
    path="s3://mp9-flights-tableau-635245520742-us-east-1-an/flights-timezone/",
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    database="flights",
    table_name="flights-timezone"
)

# 12. Set the catalog database and table using the setCatalogInfo() API on
# the object obtained in step 11.
sink.setCatalogInfo(
    catalogDatabase="flights", 
    catalogTableName="flights-timezone"
)

# 13. Set the format to 'json' using setFormat() API
sink.setFormat("json")

# 14. Write data into S3 bucket using writeFrame()
sink.writeFrame("dynamic_frame")

# End TODOs

# Commit job
job.commit()
