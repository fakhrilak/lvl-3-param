import sys
from pyspark.sql import SparkSession


def main():
    args = sys.argv[1:]

    spark = (
        SparkSession.builder
        .appName("HelloWorldPySpark")
        .getOrCreate()
    )

    try:
        print(f"Argumen diterima: {args}")
        df = spark.createDataFrame(
            [(i, f"item_{i}") for i in range(1, 6)],
            ["id", "nama"],
        )
        df.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()