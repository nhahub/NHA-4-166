import requests
from requests.auth import HTTPBasicAuth

ATLAS_URL = "http://localhost:21000"
USERNAME = "admin"
PASSWORD = "admin"

# اقرأ كل الـ DataSets
response = requests.get(
    f"{ATLAS_URL}/api/atlas/v2/search/basic?typeName=DataSet&excludeDeletedEntities=true&limit=100",
    auth=HTTPBasicAuth(USERNAME, PASSWORD)
)

datasets = response.json().get("entities", [])

for ds in datasets:

    guid = ds["guid"]
    name = ds["displayText"]

    tags = []

    # ---------- RAW ----------
    if name.startswith("LCL-"):
        tags.append("Raw")
        tags.append("Energy")

        if name.endswith(".csv"):
            tags.append("CSV")

        if name.endswith(".json"):
            tags.append("JSON")

    # ---------- CURATED ----------
    elif name == "cleaned_power_data":
        tags = ["Curated", "Spark"]

    elif name == "cleaned_power_data_csv":
        tags = ["Curated", "CSV"]

    elif name == "avg_consumption":
        tags = ["Curated", "Spark", "Aggregated"]

    elif name == "avg_consumption_csv":
        tags = ["Curated", "CSV", "Aggregated"]

    elif name == "json_cleaned_data":
        tags = ["Curated", "JSON"]

    elif name == "json_avg_consumption":
        tags = ["Curated", "JSON", "Aggregated"]

    elif name == "output":
        tags = ["Output"]

    elif name == "simulated_output":
        tags = ["Output", "Simulation"]

    elif name.startswith("simulated/"):
        tags = ["Raw", "CSV", "Simulation"]

    if not tags:
        continue

    payload = []

    for tag in tags:
        payload.append({
            "typeName": tag
        })

    r = requests.post(
        f"{ATLAS_URL}/api/atlas/v2/entity/guid/{guid}/classifications",
        auth=HTTPBasicAuth(USERNAME, PASSWORD),
        json=payload
    )

    print(f"{name} -> {tags} -> {r.status_code}")