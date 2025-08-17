from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import time

from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.generated.schema.entity.data.table import TableType
from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import OpenMetadataConnection
from metadata.generated.schema.security.client.openMetadataJWTClientConfig import OpenMetadataJWTClientConfig

from metadata.generated.schema.api.data.createDatabase import CreateDatabase
from metadata.generated.schema.api.data.createDatabaseSchema import CreateDatabaseSchema
from metadata.generated.schema.api.data.createTable import CreateTable

from metadata.generated.schema.entity.services.metadataService import MetadataService
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.generated.schema.entity.data.column import Column
from metadata.generated.schema.type.type import DataType

# ------------------------
# Setup Spark with Delta
# ------------------------
builder = SparkSession.builder \
    .appName("DeltaOpenMetadataDemo") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.shuffle.partitions", "1") \
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")  # if deleting data later

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# ------------------------
# Create a Delta Table
# ------------------------
data = [("Alice", 34), ("Bob", 45), ("Cathy", 29)]
columns = ["name", "age"]

df = spark.createDataFrame(data, schema=columns)

delta_table_path = "/tmp/delta/demo_table"

# Write Delta table
df.write.format("delta").mode("overwrite").save(delta_table_path)

print(f"Delta table written to {delta_table_path}")

# ------------------------
# Read and query Delta table
# ------------------------
df_read = spark.read.format("delta").load(delta_table_path)
df_read.show()

# ------------------------
# Register table in OpenMetadata
# ------------------------

jwt_token = "eyJhbGciOiJSUzI1NiIsImtpZCI6IkdiMzg5YS05Zjc2LWdkanMtYTkyai0wMjQyYms5NDM1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhZG1pbiIsImVtYWlsIjoiYWRtaW5AZXhhbXBsZS5jb20iLCJpc3MiOiJvcGVuLW1ldGFkYXRhLm9yZyIsImlhdCI6MTc0OTg0NTI0NiwiZXhwIjoxNzQ5ODQ4ODQ2fQ.PFs2vasntZR2OYmFfzQUmSZrRv4ToiT-2XMP5nbVlJaE5rkJOUmlZYfmxyGFrQeID7xuhZIW_Tm90xt8TgLIefmMhabSuDZX5ZlmRytcQG8f0O-JKnIPzjKwp8k6-JaaK8CB2GrfdyyA9_rlfVa7IQskNRUi9_PpPd7qU1ySiRyvUHm81Bzmr3S9sKuz_LTsS7X5-mQe39Xox7EoMX5MHddsL4hpDeb7fNvL0blJEAy57okZQHppCjy4liHndvMzWxjLAGZ04gQhDZMHbVdIomiY9jCKLeZhrycvOTWn64SD1lWW_-jidRL_ZeNrd4g1WovO-4r6eLBvn3umf3PKFA"

security_config = OpenMetadataJWTClientConfig(jwtToken=jwt_token)

config = OpenMetadataConnection(
    hostPort="http://openmetadata_server:8585/api",
    securityConfig=security_config
)

metadata = OpenMetadata(config)

service_name = "OpenMetadata"
services = metadata.list_entities(entity=MetadataService, limit=10)

print("Available metadata services:")
for s in services.entities:
    service_name_value = s.name.root if hasattr(s.name, "root") else s.name
    print(f"- {service_name_value}")

metadata_service = next(
    (s for s in services.entities if (s.name.root if hasattr(s.name, "root") else s.name) == service_name),
    None,
)

if not metadata_service:
    raise Exception(f"Metadata service '{service_name}' not found")

service_entity = EntityReference(id=metadata_service.id, type="metadataService")

# Create Database using CreateDatabase (no id)
create_db = CreateDatabase(
    name="default_db",
    description="Demo database",
    service=service_entity,
)

database = metadata.create_or_update(create_db)
print(f"Database registered: {database.name}")

# Create Schema using CreateDatabaseSchema (no id)
create_schema = CreateDatabaseSchema(
    name="default_schema",
    description="Demo schema",
    database=EntityReference(id=database.id, type="database"),
    service=service_entity,
)

schema = metadata.create_or_update(create_schema)
print(f"Schema registered: {schema.name}")

# Compose fully qualified name for table
table_fqn = f"{service_entity.id}.{database.name}.{schema.name}.demo_table"

# Prepare table columns metadata
table_columns = []
for i, (col_name, dtype) in enumerate(zip(df.columns, df.dtypes)):
    spark_type = dtype[1]
    if "int" in spark_type:
        data_type = DataType(type="INT")
    elif "string" in spark_type:
        data_type = DataType(type="STRING")
    else:
        data_type = DataType(type="STRING")

    column = Column(
        name=col_name,
        dataType=data_type,
        description=f"Column {col_name} of type {spark_type}",
        fullyQualifiedName=f"{table_fqn}.{col_name}",
        dataLength=None,
        ordinalPosition=i + 1,
    )
    table_columns.append(column)

# Create Table using CreateTable (no id)
create_table = CreateTable(
    name="demo_table",
    databaseSchema=EntityReference(id=schema.id, type="databaseSchema"),
    service=service_entity,
    tableType=TableType.Regular,
    columns=table_columns,
    description="Demo Delta Lake table",
    fullyQualifiedName=table_fqn,
)

table = metadata.create_or_update(create_table)
print(f"Table registered: {table.name}")

# ------------------------
# Keep Spark session alive for a short time
# ------------------------
time.sleep(10)
spark.stop()

