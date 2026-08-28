"""Check Databricks Files API access without contaminating Auto Loader landing paths."""

import io
import os
from datetime import datetime, timezone
from uuid import uuid4

from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceAlreadyExists


load_dotenv()

host = os.environ["DATABRICKS_HOST"]
token = os.environ["DATABRICKS_TOKEN"]

print(f"Connecting to: {host}")

workspace = WorkspaceClient(
    host=host,
    token=token
)

# This directory is deliberately outside the Auto Loader source directories
# (landing/orders and landing/payments), but remains inside the same Volume.
volume_root = os.getenv("DATABRICKS_VOLUME_ROOT", "/Volumes/main/qsr_stream/landing")
volume_path = f"{volume_root.rstrip('/')}/connectivity-checks"
try:
    workspace.files.create_directory(volume_path)
except ResourceAlreadyExists:
    pass

timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
test_file = f"{volume_path}/connectivity-{timestamp}-{uuid4().hex[:8]}.json"

workspace.files.upload(
    test_file,
    io.BytesIO(b'{"test": true}\n'),
    overwrite=False,
)

print("SUCCESS: HTTPS upload to Databricks worked!")
print()
print("Files in the connectivity-check directory:")

for file in workspace.files.list_directory_contents(volume_path):
    print(file.path)
