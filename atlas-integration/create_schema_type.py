import requests
from requests.auth import HTTPBasicAuth

BASE_URL = "http://localhost:21000/api/atlas/v2/types/typedefs"

USERNAME = "admin"
PASSWORD = "admin"

payload = {
    "entityDefs": [
        {
            "category": "ENTITY",
            "name": "SchemaColumn",
            "description": "Dataset column",
            "superTypes": ["Asset"],
            "attributeDefs": [
                {
                    "name": "dataType",
                    "typeName": "string",
                    "isOptional": False
                },
                {
                    "name": "position",
                    "typeName": "int",
                    "isOptional": False
                }
            ]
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