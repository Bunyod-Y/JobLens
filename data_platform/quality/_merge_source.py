"""Temporary sources for Bronze and Silver quality evidence writes."""

from contextlib import contextmanager
from uuid import uuid4


@contextmanager
def merge_source(spark, rows, prefix):
    view = f"{prefix}_{uuid4().hex}"
    # Acquire ownership before scheduling cleanup. A name conflict must neither
    # replace the existing view nor drop it on the way out.
    spark.sql(" UNION ALL ".join(rows)).createTempView(view)
    try:
        yield view
    except BaseException as merge_error:
        try:
            spark.catalog.dropTempView(view)
        except Exception as cleanup_error:
            raise merge_error from cleanup_error
        raise
    else:
        spark.catalog.dropTempView(view)
