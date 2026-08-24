# This script tests the connection to Databricks by 
# uploading a test file to a specified volume path and listing the contents of that directory.    

import os
import io

from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient


load_dotenv()

host = os.environ["DATABRICKS_HOST"]
token = os.environ["DATABRICKS_TOKEN"]

print(f"Connecting to: {host}")

workspace = WorkspaceClient(
    host=host,
    token=token
)

volume_path = "/Volumes/main/qsr_kafka/landing/orders"
test_file = f"{volume_path}/_connectivity_test.json"

workspace.files.upload(
    test_file,
    io.BytesIO(b'{"test": true}\n'),
    overwrite=True
)

print("SUCCESS: HTTPS upload to Databricks worked!")
print()
print("Files in the orders landing directory:")

for file in workspace.files.list_directory_contents(volume_path):
    print(file.path)