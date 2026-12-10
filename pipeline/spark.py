from pyspark.sql import SparkSession


def get_spark(app: str = "lakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        # Overwrite only the partitions a run writes, so a monthly rerun never wipes other months.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
