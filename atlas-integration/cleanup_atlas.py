import requests
from requests.auth import HTTPBasicAuth

ATLAS_URL = "http://localhost:21000"
USERNAME = "admin"
PASSWORD = "admin"

response = requests.get(
    f"{ATLAS_URL}/api/atlas/v2/search/basic?typeName=DataSet&limit=200",
    auth=HTTPBasicAuth(USERNAME, PASSWORD)
)

data = response.json()

entities = data.get("entities", [])

print(f"Found {len(entities)} entities")

for entity in entities:
    guid = entity["guid"]
    name = entity["displayText"]

    delete = requests.delete(
        f"{ATLAS_URL}/api/atlas/v2/entity/guid/{guid}",
        auth=HTTPBasicAuth(USERNAME, PASSWORD)
    )

    print(delete.status_code, name)