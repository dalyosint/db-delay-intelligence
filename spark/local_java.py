"""Pick a Spark-compatible Java for local runs.

Spark 4.x runs on Java 17 or 21. If SPARK_JAVA_HOME is set (in the shell or .env),
use it as JAVA_HOME for local Spark, so a newer global JAVA_HOME doesn't break it.
Does nothing on Databricks or in CI, where SPARK_JAVA_HOME is not set.
"""

from __future__ import annotations

import os

from dotenv import load_dotenv


def use_spark_java() -> None:
    load_dotenv()
    java_home = os.getenv("SPARK_JAVA_HOME")
    if java_home:
        os.environ["JAVA_HOME"] = java_home
