import requests
from requests.auth import HTTPBasicAuth

BASE = "http://localhost:21000/api/atlas/v2"

USER = "admin"
PASS = "admin"


def get_dataset_guid(qname):
    r = requests.get(
        f"{BASE}/entity/uniqueAttribute/type/DataSet",
        auth=HTTPBasicAuth(USER, PASS),
        params={"attr:qualifiedName": qname},
    )
    r.raise_for_status()
    return r.json()["entity"]["guid"]


dataset_guid = get_dataset_guid("raw/LCL-June2015v2_0.csv")

columns = [
    ("LCLid", "string", 1),
    ("stdorToU", "string", 2),
    ("DateTime", "timestamp", 3),
    ("KWH_hh", "double", 4)
]

for name, dtype, pos in columns:

    payload = {
        "entity": {
            "typeName": "SchemaColumn",
            "attributes": {
                "qualifiedName": f"raw/LCL-June2015v2_0.csv#{name}",
                "name": name,
                "dataType": dtype,
                "position": pos
            },
            "relationshipAttributes": {
                "dataset": {
                    "guid": dataset_guid,
                    "typeName": "DataSet"
                }
            }
        }
    }

    r = requests.post(
        f"{BASE}/entity",
        auth=HTTPBasicAuth(USER, PASS),
        json=payload
    )

    print(name, r.status_code)
    print(r.text)