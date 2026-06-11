import dlt
import logging

from sources.lastfm import scrobbles

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")

if __name__ == "__main__":
    pipeline = dlt.pipeline(
        pipeline_name="lastfm",
        destination="duckdb",
        dataset_name="raw",
    )
    load_info = pipeline.run(scrobbles())
    print(load_info)
