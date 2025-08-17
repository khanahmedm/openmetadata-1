from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import time
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.generated.schema.entity.data.table import Table, TableType
from metadata.generated.schema.entity.data.database import Database
from metadata.generated.schema.entity.data.databaseSchema import DatabaseSchema
from metadata.generated.schema.metadataIngestion.workflow import Source as OMetaSource

from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import OpenMetadataConnection
from metadata.ingestion.ometa.ometa_api import OpenMetadata
#from metadata.ingestion.ometa.ometa_api import MetadataServerConfig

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

# Initialize OpenMetadata client
#metadata = OpenMetadata(server_config={"hostPort": "http://localhost:8585/api"})

#config = MetadataServerConfig(api_endpoint="http://localhost:8585/api")
#metadata = OpenMetadata(config)

#config = OpenMetadataConnection(hostPort="http://openmetadata_server:8585/api", securityConfig=None, authProvider=None)
#metadata = OpenMetadata(config)

from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import OpenMetadataConnection
from metadata.generated.schema.security.client.openMetadataJWTClientConfig import OpenMetadataJWTClientConfig

# Provide a dummy JWT config with empty token string
#dummy_security_config = OpenMetadataJWTClientConfig(jwtToken="")

#config = OpenMetadataConnection(
#    hostPort="http://openmetadata_server:8585/api",
#    securityConfig=dummy_security_config
#)

#metadata = OpenMetadata(config)

jwt_token = "eyJhbGciOiJSUzI1NiIsImtpZCI6IkdiMzg5YS05Zjc2LWdkanMtYTkyai0wMjQyYms5NDM1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhZG1pbiIsImVtYWlsIjoiYWRtaW5AZXhhbXBsZS5jb20iLCJpc3MiOiJvcGVuLW1ldGFkYXRhLm9yZyIsImlhdCI6MTc0OTg0NTI0NiwiZXhwIjoxNzQ5ODQ4ODQ2fQ.PFs2vasntZR2OYmFfzQUmSZrRv4ToiT-2XMP5nbVlJaE5rkJOUmlZYfmxyGFrQeID7xuhZIW_Tm90xt8TgLIefmMhabSuDZX5ZlmRytcQG8f0O-JKnIPzjKwp8k6-JaaK8CB2GrfdyyA9_rlfVa7IQskNRUi9_PpPd7qU1ySiRyvUHm81Bzmr3S9sKuz_LTsS7X5-mQe39Xox7EoMX5MHddsL4hpDeb7fNvL0blJEAy57okZQHppCjy4liHndvMzWxjLAGZ04gQhDZMHbVdIomiY9jCKLeZhrycvOTWn64SD1lWW_-jidRL_ZeNrd4g1WovO-4r6eLBvn3umf3PKFA"

# Create a security config with your JWT token
security_config = OpenMetadataJWTClientConfig(jwtToken=jwt_token)

config = OpenMetadataConnection(
    hostPort="http://openmetadata_server:8585/api",
    securityConfig=security_config
)

metadata = OpenMetadata(config)



# service entity
#service_name = "openmetadata"  # or your service name

#services = metadata.list_entities(entity="services", limit=10)
#metadata_service = next(
#    (s for s in services.entities if s.name == service_name), None
#)
#if not metadata_service:
#    raise Exception(f"Metadata service '{service_name}' not found")

#service_entity = EntityReference(id=metadata_service.id.__root__, type="metadataService")

from metadata.generated.schema.entity.services.metadataService import MetadataService
from metadata.generated.schema.type.entityReference import EntityReference

service_name = "OpenMetadata"

services = metadata.list_entities(entity=MetadataService, limit=10)

print(services)

print("Available metadata services:")
for s in services.entities:
    # Unwrap name if it has __root__, otherwise print directly
    #service_name_value = getattr(s.name, "__root__", s.name)
    #service_name_value = s.name.__root__ if hasattr(s.name, "__root__") else s.name
    service_name_value = s.name.root if hasattr(s.name, "root") else s.name
    print(f"- {service_name_value}")

#metadata_service = next(
#    (s for s in services.entities if getattr(s.name, "__root__", s.name) == service_name),
#    None,
#)
#metadata_service = next(
#    (s for s in services.entities if (s.name.__root__ if hasattr(s.name, "__root__") else s.name) == service_name),
#    None,
#)
metadata_service = next(
    (s for s in services.entities if (s.name.root if hasattr(s.name, "root") else s.name) == service_name),
    None,
)

if not metadata_service:
    raise Exception(f"Metadata service '{service_name}' not found")

service_entity = EntityReference(id=metadata_service.id, type="metadataService")


import uuid

# Define database, schema, and table metadata
database = Database(
    id=uuid.uuid4(),
    name="default_db",
    description="Demo database",
    service=service_entity,
)

schema = DatabaseSchema(
    id=uuid.uuid4(),
    name="default_schema",
    database=EntityReference(id=database.id, type="database"),
    service=service_entity,
    description="Demo schema",
)

# Register database and schema (create or update)
try:
    database = metadata.create_or_update(database)
    print(f"Database registered: {database.name}")
except Exception as e:
    print(f"Error registering database: {e}")

try:
    schema.database = database
    schema = metadata.create_or_update(schema)
    print(f"Schema registered: {schema.name}")
except Exception as e:
    print(f"Error registering schema: {e}")


table_fqn = f"{service_entity.id}.{database.name}.{schema.name}.{table.name}"

# Prepare table columns metadata
table_columns = []
#for col_name, dtype in zip(df.columns, df.dtypes):
for i, (col_name, dtype) in enumerate(zip(df.columns, df.dtypes)):
    from metadata.generated.schema.entity.data.column import Column
    from metadata.generated.schema.type.entityReference import EntityReference
    from metadata.generated.schema.type.type import DataType
    # Simplify datatype mapping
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
        ordinalPosition=i+1,
    )
    table_columns.append(column)

#table_fqn = f"{service_entity.id.__root__}.{database.name}.{schema.name}.{table.name}"

# Define the Table entity
table = Table(
    id=None,
    name="demo_table",
    #databaseSchema=EntityReference(id=schema.id, type="databaseSchema"),
    databaseSchema=EntityReference(id=schema.id, type="databaseSchema"),
    #service=EntityReference(id=None, type="databaseService"),  # You can specify your DB service ID here if any
    service=EntityReference(id=metadata_service.id, type="metadataService"),
    tableType=TableType.Regular,
    columns=table_columns,
    description="Demo Delta Lake table",
    #fullyQualifiedName=None,
    fullyQualifiedName=table_fqn
)

# Create or update table metadata
try:
    table = metadata.create_or_update(table)
    print(f"Table registered: {table.name}")
except Exception as e:
    print(f"Error registering table: {e}")

# ------------------------
# Keep Spark session alive for a short time
# ------------------------
time.sleep(10)
spark.stop()

