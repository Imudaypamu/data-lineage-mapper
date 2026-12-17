import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext

glueContext = GlueContext(SparkContext.getOrCreate())
LANDING = "s3://acme-landing/orders/"

orders = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [LANDING]},
    format="json",
)

glueContext.write_dynamic_frame.from_catalog(
    frame=orders,
    database="raw_db",
    table_name="orders",
)