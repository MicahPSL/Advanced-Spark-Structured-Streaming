
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from schema import event_schema


# ------------------------------------------
# 1. Command-line arguments
# ------------------------------------------

parser = argparse.ArgumentParser()

parser.add_argument(
    "--query",
    required=True,
    choices=["valid", "rejected", "tumbling", "sliding", "session"]
)

parser.add_argument(
    "--mode",
    default="complete",
    choices=["append", "update", "complete"]
)

parser.add_argument("--gap", type=int, default=2)
parser.add_argument("--batch-size", type=int, default=100)
parser.add_argument("--run-id", default="v1")

args = parser.parse_args()


# ------------------------------------------
# 2. Create Spark session
# ------------------------------------------

spark = (
    SparkSession.builder
    .appName("AdvancedSparkStructuredStreaming")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

WATERMARK = "10 minutes"


# ------------------------------------------
# 3. Read events from Kafka
# ------------------------------------------

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "events")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", args.batch_size)
    .load()
)

raw_events = kafka_stream.select(
    F.col("value").cast("string").alias("raw_payload"),
    F.col("partition"),
    F.col("offset"),
    F.col("timestamp").alias("kafka_timestamp")
)


# ------------------------------------------
# 4. Parse JSON using explicit schema
# ------------------------------------------

parsed = (
    raw_events
    .withColumn(
        "data",
        F.from_json(
            F.col("raw_payload"),
            event_schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
                "allowSingleQuotes": "false",
                "allowNonNumericNumbers": "false"
            }
        )
    )
    .select(
        "raw_payload",
        "partition",
        "offset",
        "kafka_timestamp",
        "data.*"
    )
)


# ------------------------------------------
# 5. Convert event timestamp
# ------------------------------------------

parsed = parsed.withColumn(
    "event_time",
    F.try_to_timestamp(F.col("event_time"))
)


# ------------------------------------------
# 6. Normalize country names
# ------------------------------------------

parsed = parsed.withColumn(
    "country",
    F.lower(F.trim(F.col("country")))
)

parsed = parsed.withColumn(
    "country",

    F.when(
        F.col("country").isin("fr", "france"),
        "France"
    )
    .when(
        F.col("country").isin("us", "usa", "united states"),
        "United States"
    )
    .when(
        F.col("country").isin("de", "germany"),
        "Germany"
    )
    .when(
        F.col("country").isin("es", "spain"),
        "Spain"
    )
    .otherwise(F.col("country"))
)


# ------------------------------------------
# 7. Validate records
# ------------------------------------------

validated = parsed.withColumn(
    "rejection_reason",

    F.when(
        F.col("_corrupt_record").isNotNull()
        | F.col("raw_payload").isNull(),
        "Malformed JSON or incorrect field type"
    )

    .when(
        F.col("device_id").isNull()
        | ~F.col("device_id").rlike(r"^sensor-[0-9]+$"),
        "Missing or invalid device ID"
    )

    .when(
        F.col("event_time").isNull(),
        "Missing or invalid event timestamp"
    )

    .when(
        F.col("temperature").isNull(),
        "Missing or non-numeric temperature"
    )

    .when(
        F.isnan("temperature")
        | (F.col("temperature") < -50)
        | (F.col("temperature") > 80),
        "Temperature outside allowed range"
    )

    .when(
        F.col("country").isNull()
        | ~F.col("country").isin(
            "France",
            "United States",
            "Germany",
            "Spain"
        ),
        "Missing or invalid country"
    )

    .otherwise(F.lit(None).cast("string"))
)


# ------------------------------------------
# 8. Separate valid and invalid records
# ------------------------------------------

valid_events = validated.filter(
    F.col("rejection_reason").isNull()
).select(
    "device_id",
    "event_time",
    "temperature",
    "country",
    "partition",
    "offset"
)

invalid_events = validated.filter(
    F.col("rejection_reason").isNotNull()
).select(
    "raw_payload",
    "rejection_reason",
    "partition",
    "offset",
    "kafka_timestamp"
)


# ------------------------------------------
# 9. Apply event-time watermark
# ------------------------------------------

watermarked_events = valid_events.withWatermark(
    "event_time",
    WATERMARK
)


# ------------------------------------------
# 10. Select streaming query
# ------------------------------------------

if args.query == "rejected":

    result = invalid_events
    mode = "append"

elif args.query == "valid":

    result = valid_events
    mode = "append"

elif args.query == "tumbling":

    result = (
        watermarked_events
        .groupBy(
            F.window("event_time", "5 minutes"),
            "device_id"
        )
        .count()
    )

    mode = args.mode

elif args.query == "sliding":

    result = (
        watermarked_events
        .groupBy(
            F.window(
                "event_time",
                "5 minutes",
                "1 minute"
            ),
            "device_id"
        )
        .count()
    )

    mode = args.mode

elif args.query == "session":

    result = (
        watermarked_events
        .groupBy(
            F.session_window(
                "event_time",
                f"{args.gap} minutes"
            ).alias("window"),
            "device_id"
        )
        .count()
    )

    mode = args.mode


# ------------------------------------------
# 11. Configure separate checkpoints
# ------------------------------------------

query_name = (
    f"{args.query}_{mode}"
    f"_gap{args.gap}"
    f"_batch{args.batch_size}"
    f"_{args.run_id}"
)

output_path = f"/lab/outputs/{query_name}"
checkpoint_path = f"/lab/checkpoints/{query_name}"

print(f"\nRunning query: {query_name}")
print(f"Output mode: {mode}")
print(f"Watermark: {WATERMARK}")
print(f"Checkpoint: {checkpoint_path}")


# Flatten window columns for easier inspection

if args.query in ["tumbling", "sliding", "session"]:

    result = result.select(
        "device_id",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "count"
    )


# ------------------------------------------
# 12. Save and display each micro-batch
# ------------------------------------------

def write_batch(batch_df, batch_id):

    print(f"\n===== {query_name} | Batch {batch_id} =====")

    batch_df.persist()

    try:

        (
            batch_df.write
            .mode("overwrite")
            .json(f"{output_path}/batch_{batch_id:05d}")
        )

        if args.query in ["tumbling", "sliding", "session"]:

            batch_df.orderBy(
                "device_id",
                "window_start"
            ).show(20, truncate=False)

        else:

            batch_df.orderBy("offset").show(
                10,
                truncate=False
            )

    finally:

        batch_df.unpersist()


# ------------------------------------------
# 13. Execute streaming query
# ------------------------------------------

try:

    query = (
        result.writeStream
        .queryName(query_name)
        .outputMode(mode)
        .foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()


    # --------------------------------------
    # 14. Save watermark and state statistics
    # --------------------------------------

    print("\n===== STREAMING STATISTICS =====")

    statistics = []

    for progress in query.recentProgress:

        stats = {
            "batchId": progress.get("batchId"),
            "numInputRows": progress.get("numInputRows"),
            "eventTime": progress.get("eventTime", {}),
            "stateOperators": progress.get("stateOperators", []),
            "sources": progress.get("sources", [])
        }

        statistics.append(stats)

        print(json.dumps(stats, indent=2))

    Path(output_path).mkdir(parents=True, exist_ok=True)

    with open(
        f"{output_path}/statistics.json",
        "w"
    ) as file:

        json.dump(statistics, file, indent=2)

    print(f"\nFinished: {query_name}")
    print(f"Results saved in: {output_path}")

finally:

    spark.stop()
