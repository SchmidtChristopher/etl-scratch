import dlt
import gcsfs
import pyarrow.parquet as pq
import logging
import os
from pydantic import ValidationError
from typing import Iterator

from models.lastfm import Scrobble

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger(__name__)


@dlt.resource(write_disposition="merge", primary_key="listened_at", columns=Scrobble)
def validated_scrobbles() -> Iterator[Scrobble]:
    bucket = os.environ["GCS_BUCKET"].removeprefix("gs://")
    fs = gcsfs.GCSFileSystem()

    files = fs.glob(f"{bucket}/raw/scrobbles/**/*.parquet")
    logger.info("found %d parquet file(s) in GCS", len(files))

    for file_path in files:
        table = pq.read_table(file_path, filesystem=fs)
        for record in table.to_pylist():
            try:
                yield Scrobble(**record)
            except ValidationError as e:
                logger.warning("validation failed, skipping record: %s", e)


def run():
    pipeline = dlt.pipeline(
        pipeline_name="lastfm_curated",
        destination="bigquery",
        dataset_name="curated",
    )
    load_info = pipeline.run(validated_scrobbles())
    print(load_info)


if __name__ == "__main__":
    run()
