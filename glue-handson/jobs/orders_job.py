
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import *
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "INPUT_PATH", "OUTPUT_PATH"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

orders = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [args["INPUT_PATH"]]},
    format="csv", format_options={"withHeader": True},
    transformation_ctx="orders_src")

orders = orders.resolveChoice(specs=[("amount", "cast:double")],
                              transformation_ctx="orders_resolved")
orders = Filter.apply(frame=orders, f=lambda r: r["amount"] is not None,
                      transformation_ctx="orders_filtered")

glueContext.write_dynamic_frame.from_options(
    frame=orders, connection_type="s3",
    connection_options={"path": args["OUTPUT_PATH"]},
    format="glueparquet", format_options={"compression": "snappy"},
    transformation_ctx="orders_sink")

print("rows written:", orders.count())
job.commit()
