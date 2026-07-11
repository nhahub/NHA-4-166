import requests
from requests.auth import HTTPBasicAuth

BASE_URL = "http://localhost:21000/api/atlas/v2"

USERNAME = "admin"
PASSWORD = "admin"


def get_guid(qualified_name):
    url = f"{BASE_URL}/entity/uniqueAttribute/type/DataSet"

    r = requests.get(
        url,
        auth=HTTPBasicAuth(USERNAME, PASSWORD),
        params={
            "attr:qualifiedName": qualified_name
        }
    )

    if r.status_code != 200:
        print("Not Found:", qualified_name)
        return None

    return r.json()["entity"]["guid"]


inputs = [
    "raw/LCL-June2015v2_0.csv",
    "raw/LCL-June2015v2_1.csv",
    "raw/LCL-June2015v2_2.csv",
    "raw/LCL-June2015v2_3.csv",
    "raw/LCL-June2015v2_4.json"
]

outputs = [
    "curated/cleaned_power_data",
    "curated/cleaned_power_data_csv",
    "curated/json_cleaned_data"
]


payload = {
    "entity": {
        "typeName": "SparkProcess",
        "attributes": {

            "qualifiedName":
                "spark-cleaning-process",

            "name":
                "Spark Cleaning",

            "inputs": [],

            "outputs": []
        }
    }
}

for ds in inputs:

    guid = get_guid(ds)

    payload["entity"]["attributes"]["inputs"].append({
        "guid": guid,
        "typeName": "DataSet"
    })


for ds in outputs:

    guid = get_guid(ds)

    payload["entity"]["attributes"]["outputs"].append({
        "guid": guid,
        "typeName": "DataSet"
    })


r = requests.post(
    f"{BASE_URL}/entity",
    auth=HTTPBasicAuth(USERNAME, PASSWORD),
    json=payload
)

print(r.status_code)
print(r.text)