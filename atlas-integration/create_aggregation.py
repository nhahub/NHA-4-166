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
    "curated/cleaned_power_data",
    "curated/json_cleaned_data"
]

outputs = [
    "curated/avg_consumption",
    "curated/avg_consumption_csv",
    "curated/json_avg_consumption"
]


payload = {
    "entity": {
        "typeName": "SparkProcess",
        "attributes": {
            "qualifiedName": "average-consumption-process",
            "name": "Average Consumption Aggregation",
            "inputs": [],
            "outputs": []
        }
    }
}


for ds in inputs:
    payload["entity"]["attributes"]["inputs"].append({
        "guid": get_guid(ds),
        "typeName": "DataSet"
    })


for ds in outputs:
    payload["entity"]["attributes"]["outputs"].append({
        "guid": get_guid(ds),
        "typeName": "DataSet"
    })


r = requests.post(
    f"{BASE_URL}/entity",
    auth=HTTPBasicAuth(USERNAME, PASSWORD),
    json=payload
)

print(r.status_code)
print(r.text)