from adls_reader import get_all_files
from atlas_client import create_entity


datasets = get_all_files()

for ds in datasets:

    payload = {
        "entity": {
            "typeName": "DataSet",
            "attributes": {

                "qualifiedName":
                    f"{ds['container']}/{ds['path']}",

                "name":
                    ds["name"],

                "description":
                    "Dataset from Azure Data Lake"
            }
        }
    }

    code, response = create_entity(payload)

    print(code, ds["name"])