
import os
from pyiceberg.catalog import load_catalog
import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, StringType

catalog = load_catalog(
    "default",
    **{
        "type": "rest",
        "uri": "http://localhost:8181",
        "warehouse": "s3://warehouse/",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": os.environ["MINIO_ROOT_USER"],
        "s3.secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
    },
)

# # Create a namespace
# catalog.create_namespace("ga_analytics")
#
# print("Namespaces:", catalog.list_namespaces())
#
# # Check namespace properties
# print("Namespace created successfully!")

# Create a small test table
schema = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="name", field_type=StringType(), required=False),
)

table = catalog.load_table("ga_analytics.connection_test")

# Prepare sample data
data = pa.Table.from_pylist(
    [
        {"id": 1, "name": "Google Analytics"},
        {"id": 2, "name": "Iceberg Storage"},
    ],
    schema=pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("name", pa.string(), nullable=True),
    ]),
)
# Write data into Iceberg
table.append(data)

print("Test table created and data written!")
print("Rows:", table.scan().to_arrow().to_pylist())