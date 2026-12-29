"""Read a single immutable assessment snapshot with a read-only Elasticsearch key."""
from http.client import HTTPSConnection, HTTPException
import json
import os
import re
import ssl
from urllib.parse import urlsplit

MAX_BYTES = 8 * 1024 * 1024


def read_snapshot(origin, index, document, key, ca=None):
    url = urlsplit(origin)
    if (not url.hostname or url.scheme != "https" or url.username is not None
            or origin != f"https://{url.netloc}" or not url.port and ":" in url.netloc
            or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,127}", index)
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", document)
            or not re.fullmatch(r"[A-Za-z0-9+/=_-]+", key)):
        raise ValueError("Invalid evidence source")
    conn = HTTPSConnection(url.hostname, url.port, timeout=10, context=ssl.create_default_context(cafile=ca))
    try:
        conn.request("GET", f"/{index}/_source/{document}",
                     headers={"Authorization": f"ApiKey {key}", "Accept": "application/json"})
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError("Evidence source refused request")
        payload = response.read(MAX_BYTES + 1)
        if len(payload) > MAX_BYTES or response.length:
            raise ValueError("Incomplete or oversized snapshot")
        return json.loads(payload)
    except HTTPException:
        raise ValueError("Could not retrieve snapshot") from None
    finally:
        conn.close()


def load_document(document):
    return read_snapshot(os.environ.get("ES_ORIGIN", ""), os.environ.get("ES_INDEX", ""),
                         document, os.environ.get("ES_API_KEY", ""), os.environ.get("ES_CA_FILE"))
