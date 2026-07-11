import requests
from requests.auth import HTTPBasicAuth

BASE = "http://localhost:21000/api/atlas/v2"

USER = "admin"
PASS = "admin"


def get_guid(qualified_name):
    r = requests.get(
        f"{BASE}/entity/uniqueAttribute/type/DataSet",
        auth=HTTPBasicAuth(USER, PASS),
        params={
            "attr:qualifiedName": qualified_name
        }
    )

    r.raise_for_status()

    return r.json()["entity"]["guid"]


def add_schema(dataset, columns):

    guid = get_guid(dataset)

    for pos, (name, dtype) in enumerate(columns, start=1):

        payload = {
            "entity": {
                "typeName": "SchemaColumn",
                "attributes": {
                    "qualifiedName": f"{dataset}#{name}",
                    "name": name,
                    "dataType": dtype,
                    "position": pos
                },
                "relationshipAttributes": {
                    "dataset": {
                        "guid": guid,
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

        print(dataset, name, r.status_code)


# ===========================
# cleaned datasets
# ===========================

clean_schema = [
    ("LCLid", "string"),
    ("stdorToU", "string"),
    ("DateTime", "timestamp"),
    ("KWH_hh", "double")
]

for ds in [
    "curated/cleaned_power_data",
    "curated/cleaned_power_data_csv",
    "curated/json_cleaned_data"
]:
    add_schema(ds, clean_schema)


# ===========================
# aggregation datasets
# ===========================

avg_schema = [
    ("LCLid", "string"),
    ("avg_consumption", "double")
]

for ds in [
    "curated/avg_consumption",
    "curated/avg_consumption_csv",
    "curated/json_avg_consumption"
]:
    add_schema(ds, avg_schema)


# ===========================
# output datasets
# ===========================

output_schema = [
    ("LCLid", "string"),
    ("DateTime", "timestamp"),
    ("prediction", "double")
]

for ds in [
    "curated/output",
    "curated/simulated_output"
]:
    add_schema(ds, output_schema)

print("\nDone.")