import json

from azure.storage.filedatalake import DataLakeServiceClient
from config import ACCOUNT_NAME, ACCOUNT_KEY

service = DataLakeServiceClient(
    account_url=f"https://{ACCOUNT_NAME}.dfs.core.windows.net",
    credential=ACCOUNT_KEY
)


def get_all_files():

    datasets = []

    for filesystem in service.list_file_systems():

        fs = service.get_file_system_client(filesystem.name)

        added = set()

        for path in fs.get_paths():

            # تجاهل ملفات Synapse
            if path.name.startswith("synapse"):
                continue

            # ==========================
            # RAW CONTAINER
            # ==========================
            if filesystem.name == "raw":

                # نريد الملفات فقط
                if path.is_directory:
                    continue

                if not (
                    path.name.endswith(".csv")
                    or path.name.endswith(".json")
                ):
                    continue

                dataset_name = path.name

            # ==========================
            # CURATED CONTAINER
            # ==========================
            elif filesystem.name == "curated":

                # تجاهل ملفات Spark الداخلية
                if (
                    "/part-" in path.name
                    or path.name.endswith("_SUCCESS")
                ):
                    continue

                dataset_name = path.name.split("/")[0]

            else:
                continue

            if dataset_name in added:
                continue

            added.add(dataset_name)

            datasets.append({
                "container": filesystem.name,
                "path": dataset_name,
                "name": dataset_name
            })

    return datasets


def get_real_file(container, dataset_path):
    """
    Returns the actual file path.

    RAW:
        LCL-June2015v2_0.csv

    CURATED:
        cleaned_power_data/part-00000....
    """

    fs = service.get_file_system_client(container)

    # RAW
    if container == "raw":
        return dataset_path

    # CURATED
    for item in fs.get_paths(path=dataset_path):

        if item.is_directory:
            continue

        if "/part-" in item.name:
            return item.name

    return None


def read_header(container, dataset_path):

    real_file = get_real_file(container, dataset_path)

    if real_file is None:
        return []

    file_client = (
        service
        .get_file_system_client(container)
        .get_file_client(real_file)
    )

    data = (
        file_client
        .download_file()
        .readall()
        .decode("utf-8")
    )

    if real_file.endswith(".csv"):

        return [
            c.strip()
            for c in data.splitlines()[0].split(",")
        ]

    if real_file.endswith(".json"):

        first = json.loads(
            data.splitlines()[0]
        )

        return list(first.keys())

    return []


if __name__ == "__main__":

    files = get_all_files()

    print("\nRegistered Datasets:\n")

    for dataset in files:
        print(f"[{dataset['container']}] {dataset['name']}")