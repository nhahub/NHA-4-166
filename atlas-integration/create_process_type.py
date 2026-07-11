import requests
from requests.auth import HTTPBasicAuth

ATLAS_URL = "http://localhost:21000/api/atlas/v2/types/typedefs"

payload = {
    "enumDefs": [],
    "structDefs": [],
    "classificationDefs": [],
    "relationshipDefs": [],
    "entityDefs": [
        {
            "name": "SparkProcess",
            "superTypes": [
                "Process"
            ],
            "typeVersion": "1.0",
            "attributeDefs": []
        }
    ]
}

r = requests.post(
    ATLAS_URL,
    auth=HTTPBasicAuth("admin", "admin"),
    json=payload
)

print(r.status_code)
print(r.text)