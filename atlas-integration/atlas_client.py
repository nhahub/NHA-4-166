import json
import requests

from requests.auth import HTTPBasicAuth

from config import *


def create_entity(entity):

    url = f"{ATLAS_URL}/api/atlas/v2/entity"

    r = requests.post(
        url,
        auth=HTTPBasicAuth(
            ATLAS_USERNAME,
            ATLAS_PASSWORD
        ),
        headers={
            "Content-Type": "application/json"
        },
        data=json.dumps(entity)
    )

    return r.status_code, r.text