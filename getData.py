
import json
import boto3
import requests
from datetime import datetime, timezone

BUCKET = "avis-apple-store-raw"
APPS = {"spotify": 324684580, "deezer": 292738169}

s3 = boto3.client("s3")  # uses the instance role automatically


def fetch_raw(app_id, country="fr", pages=10):
    raw_pages = []
    for p in range(1, pages + 1):
        url = f"https://itunes.apple.com/{country}/rss/customerreviews/page={p}/id={app_id}/sortby=mostrecent/json"
        r = requests.get(url, timeout=15)
        if r.status_code != 200:
            break
        data = r.json()
        raw_pages.append(data)  # raw response, no modification
        if not data.get("feed", {}).get("entry"):
            break
    return raw_pages


ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
for name, app_id in APPS.items():
    pages = fetch_raw(app_id)
    key = f"{name}_fr_{ts}.json"  # app/country/date in the file name
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(pages, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(key, len(pages), "pages")
