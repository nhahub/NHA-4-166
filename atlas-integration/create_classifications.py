import requests
from requests.auth import HTTPBasicAuth

ATLAS_URL = "http://localhost:21000/api/atlas/v2/types/typedefs"

USERNAME = "admin"
PASSWORD = "admin"

classification_names = [
    "Raw",
    "Curated",
    "CSV",
    "JSON",
    "Spark",
    "Aggregated",
    "Energy",
    "Output",
    "Simulation"
]

payload = {
    "classificationDefs": []
}

for name in classification_names:

    payload["classificationDefs"].append({

        "category": "CLASSIFICATION",

        "name": name,

        "description": f"{name} classification",

        "attributeDefs": []
    })

response = requests.post(
    ATLAS_URL,
    auth=HTTPBasicAuth(USERNAME, PASSWORD),
    json=payload
)

print(response.status_code)
print(response.text)