import dlt
import logging
import os

from sources.lastfm import scrobbles

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")


def run():
    pipeline = dlt.pipeline(
        pipeline_name="lastfm_raw",
        destination=dlt.destinations.filesystem(os.environ["GCS_BUCKET"]),
        dataset_name="raw",
    )
    load_info = pipeline.run(scrobbles())
    print(load_info)


if __name__ == "__main__":
    run()
