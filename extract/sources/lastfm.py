import dlt
import requests
import os
import time
import logging
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from typing import Iterator

logger = logging.getLogger(__name__)

BASE_URL = "http://ws.audioscrobbler.com/2.0/"
USERNAME = "schmidt2k"
API_KEY = os.environ["LASTFM_API_KEY"] # not using .get(). Fail early

_retry = Retry(
    total=5,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    raise_on_status=False,
)
session = requests.Session()
session.mount("http://", HTTPAdapter(max_retries=_retry))


@dlt.resource(write_disposition="append", primary_key="listened_at")
def scrobbles(
    listened_at: dlt.sources.incremental[int] = dlt.sources.incremental(
        "listened_at", initial_value=0
    ),
) -> Iterator[dict]:
    from_ts = listened_at.last_value or 0
    page = 1
    while True:
        try:
            resp = session.get(
                BASE_URL,
                params={
                    "method": "user.getRecentTracks",
                    "user": USERNAME,
                    "api_key": API_KEY,
                    "format": "json",
                    "limit": 200,
                    "page": page,
                    **({"from": from_ts + 1} if from_ts else {}),
                },
            )
            resp.raise_for_status()
        except requests.exceptions.HTTPError as e:
            logger.warning("skipping page %d after failed retries: %s", page, e)
            page += 1
            time.sleep(0.25)
            continue
        data = resp.json()["recenttracks"]
        total_pages = int(data["@attr"]["totalPages"])
        logger.info("page %d / %d", page, total_pages)

        tracks = data.get("track", [])
        if isinstance(tracks, dict):  # API returns dict when only 1 result
            tracks = [tracks]

        for track in tracks:
            if "date" not in track:  # skip currently-playing track
                continue
            yield {
                "listened_at": int(track["date"]["uts"]),
                "track_name": track["name"],
                "artist_name": track["artist"]["#text"],
                "artist_mbid": track["artist"]["mbid"] or None,
                "album_name": track["album"]["#text"],
                "album_mbid": track["album"]["mbid"] or None,
                "track_mbid": track["mbid"] or None,
                "track_url": track["url"],
            }

        if page >= total_pages:
            break
        page += 1
        time.sleep(0.25)
