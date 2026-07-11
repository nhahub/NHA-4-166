import requests
from requests.auth import HTTPBasicAuth

ATLAS = "http://localhost:21000"
AUTH = HTTPBasicAuth("admin", "admin")

# اقرأ كل الـ DataSets
r = requests.get(
    f"{ATLAS}/api/atlas/v2/search/basic?typeName=DataSet&excludeDeletedEntities=true&limit=100",
    auth=AUTH
)

# تأكد إن الطلب نجح
if r.status_code != 200:
    print("Failed to get datasets")
    print("Status Code:", r.status_code)
    print("Response:")
    print(r.text)
    exit()

data = r.json()

if "entities" not in data:
    print("No 'entities' key found in response.")
    print(data)
    exit()

datasets = data["entities"]

print(f"Found {len(datasets)} datasets.\n")

for ds in datasets:
    guid = ds["guid"]

    # اقرأ الـ Entity كاملة
    entity_response = requests.get(
        f"{ATLAS}/api/atlas/v2/entity/guid/{guid}",
        auth=AUTH
    )

    if entity_response.status_code != 200:
        print(f"Failed to read entity: {ds['displayText']}")
        print(entity_response.text)
        continue

    entity = entity_response.json()

    classifications = entity.get("entity", {}).get("classifications", [])

    if not classifications:
        print(f"{ds['displayText']} -> No classifications")
        continue

    for c in classifications:
        name = c["typeName"]

        d = requests.delete(
            f"{ATLAS}/api/atlas/v2/entity/guid/{guid}/classification/{name}",
            auth=AUTH
        )

        print(f"{ds['displayText']} -> {name} -> {d.status_code}")

        if d.status_code != 204:
            print(d.text)