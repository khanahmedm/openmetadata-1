import uuid
from metadata.generated.schema.entity.services.metadataService import MetadataService
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.generated.schema.entity.data.database import Database
from metadata.generated.schema.entity.data.databaseSchema import DatabaseSchema
from metadata.generated.schema.entity.data.table import Table, TableType
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import OpenMetadataConnection
from metadata.generated.schema.security.client.openMetadataJWTClientConfig import OpenMetadataJWTClientConfig

# Set up OpenMetadata connection (adjust your JWT and hostPort accordingly)
jwt_token = "eyJhbGciOiJSUzI1NiIsImtpZCI6IkdiMzg5YS05Zjc2LWdkanMtYTkyai0wMjQyYms5NDM1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhZG1pbiIsImVtYWlsIjoiYWRtaW5AZXhhbXBsZS5jb20iLCJpc3MiOiJvcGVuLW1ldGFkYXRhLm9yZyIsImlhdCI6MTc0OTg3NTI3MSwiZXhwIjoxNzQ5ODc4ODcxfQ.P0pTAqvOyOHhf5Zb3Kdn2zyNquuIhfcKem3-coxtrcE4TNf6wYICbByog5-jEKJJhTaWThRM_i3mtYQcRP-ovlvdhGhuadhFSZpaF2-tAYH_Zem_CNYw81KD-dcFKuFLJ3mA5eja4JjPIuCixHjt0pd6LuibD0jlLi8XXyaqYFtPtKHjiijfIHIXdVlzLNoBhlyYHYUrfU_zPJ6T_OFAU92oiyNWEQ5o69n3WgM3d03K4CCenkh3VLemX2CpGC-0YIChfaMt7cx61rNREQwIXK_M5KI2rawx_su9J5LUn8LwMQwNikfxC42c1efEiZjcEDsLuguJOwxluKbYtWivsw"

security_config = OpenMetadataJWTClientConfig(jwtToken=jwt_token)
config = OpenMetadataConnection(
    hostPort="http://openmetadata_server:8585/api",
    securityConfig=security_config,
)
metadata = OpenMetadata(config)

# Lookup the metadata service entity
service_name = "OpenMetadata"
services = metadata.list_entities(entity=MetadataService, limit=10)

metadata_service = next(
    (s for s in services.entities if (s.name.root if hasattr(s.name, "root") else s.name) == service_name),
    None,
)
if not metadata_service:
    raise Exception(f"Metadata service '{service_name}' not found")

service_entity = EntityReference(id=metadata_service.id, type="metadataService")

from metadata.generated.schema.api.data.createDatabase import CreateDatabase
from metadata.generated.schema.api.data.createDatabaseSchema import CreateDatabaseSchema

import uuid

# Create database entity
#database = Database(
database_create = CreateDatabase(
    #id=uuid.uuid4(),
    name="default_db",
    description="Demo database",
    service=service_entity,
)

#database_create = CreateDatabase(
#    name="default_db",
#    description="Demo database",
#    service=service_entity,
#)

database = metadata.create_or_update(database)  # Create database in OpenMetadata
#print(f"Database registered: {database.name} with id {database.id}")
print(f"Database registered: {database.name}")

# Create schema entity
schema = DatabaseSchema(
    id=uuid.uuid4(),
    name="default_schema",
    description="Demo schema",
    database=EntityReference(id=database.id, type="database"),
    service=service_entity,
)
schema = metadata.create_or_update(schema)  # Create schema in OpenMetadata
print(f"Schema registered: {schema.name} with id {schema.id}")

# Prepare and create table entity
table_fqn = f"{service_entity.id}.{database.name}.{schema.name}.demo_table"

# Assume you have df with columns
table_columns = []
from metadata.generated.schema.entity.data.column import Column
from metadata.generated.schema.type.type import DataType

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

table = Table(
    id=uuid.uuid4(),
    name="demo_table",
    databaseSchema=EntityReference(id=schema.id, type="databaseSchema"),
    service=service_entity,
    tableType=TableType.Regular,
    columns=table_columns,
    description="Demo Delta Lake table",
    fullyQualifiedName=table_fqn,
)

table = metadata.create_or_update(table)
print(f"Table registered: {table.name} with id {table.id}")

