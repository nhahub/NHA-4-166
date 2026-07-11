import requests
from requests.auth import HTTPBasicAuth

BASE_URL = "http://localhost:21000/api/atlas/v2/types/typedefs"

USERNAME = "admin"
PASSWORD = "admin"

payload = {
    "relationshipDefs": [
        {
            "category": "RELATIONSHIP",
            "name": "dataset_schema_columns",
            "description": "Relationship between DataSet and SchemaColumn",
            "relationshipCategory": "COMPOSITION",

            "endDef1": {
                "type": "DataSet",
                "name": "columns",
                "cardinality": "SET",
                "isContainer": True
            },

            "endDef2": {
                "type": "SchemaColumn",
                "name": "dataset",
                "cardinality": "SINGLE",
                "isContainer": False
            }
        }
    ]
}

r = requests.post(
    BASE_URL,
    auth=HTTPBasicAuth(USERNAME, PASSWORD),
    json=payload
)

print(r.status_code)
print(r.text)