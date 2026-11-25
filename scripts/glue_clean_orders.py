import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as f
from pyspark.sql.window import Window

args= getResolvedOptions(sys.argv, 
['JOB_NAME','RAW_S3_PATH','CURATED_S3_PATH','QUARANTINE_S3_PATH'])

sc=SparkContext()
glueContext=GlueContext(sc)
spark=glueContext.spark_session
job=Job(glueContext)
job.init(args['JOB_NAME'], args)


raw_df=(
    spark.read.option('header',True).option('inferSchema',False).csv(args['RAW_S3_PATH']))



staged_df=(
    raw_df.withColumn('order_id',f.trim(f.col('order_id')))
    .withColumn('customer_id',f.trim(f.col('customer_id')))
    .withColumn('order_date',f.to_date(f.trim(f.col('order_date')),'yyyy-MM-dd'))
    .withColumn('product_name',f.trim(f.col('product_name')))
    .withColumn('amount',f.col('amount').cast('double'))
    .withColumn('status',f.upper(f.trim(f.col('status'))))
    .withColumn('processed_timestamp',f.current_timestamp())
)

#defining data quality checks
valid_condition=(
    f.col('order_id').isNotNull() & (f.col('order_id') != "") & f.col('customer_id').isNotNull()
    & (f.col('customer_id') != "") & f.col('order_date').isNotNull() & f.col('amount').isNotNull()
    & (f.col('amount')>0))

valid_df=staged_df.filter(valid_condition)
quarantine_df=staged_df.filter(~valid_condition).withColumn('quarantine_reason',f.lit('Failed null, date, or positive amount validation'))

if quarantine_df.count()>0:
    (
        quarantine_df.coalesce(1).write.mode('overwrite').option('header',True).csv(args['QUARANTINE_S3_PATH'])
    )

window_spec=Window.partitionBy('order_id').orderBy(f.col('processed_timestamp').desc())

deduped_df=(
    valid_df.withColumn('row_num',f.row_number().over(window_spec))
    .filter(f.col('row_num')==1)
    .drop('row_num')
)

(
    deduped_df.coalesce(1).write.mode('overwrite').partitionBy('order_date').parquet(args['CURATED_S3_PATH'])
)

job.commit()