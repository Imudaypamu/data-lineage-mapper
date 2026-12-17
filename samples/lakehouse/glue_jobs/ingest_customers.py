from awsglue.context import GlueContext
from pyspark.context import SparkContext

glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session

df = spark.read.option("header", "true").csv("s3://acme-landing/crm/customers/dt=2024-06-01/")
sink = glueContext.getSink(connection_type="s3", path="s3://acme-raw/customers/", enableUpdateCatalog=True)
sink.setCatalogInfo(catalogDatabase="raw_db", catalogTableName="customers")