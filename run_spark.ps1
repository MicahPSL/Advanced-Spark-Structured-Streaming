
param(
    [string]$Query = "tumbling",
    [string]$Mode = "complete",
    [int]$Gap = 2,
    [int]$BatchSize = 100,
    [string]$RunId = "v1"
)

docker run --rm `
    --network container:kafka `
    --user root `
    --mount "type=bind,source=$PSScriptRoot,target=/lab" `
    --mount "type=volume,source=spark-lab-ivy,target=/ivy" `
    -w /lab `
    apache/spark:3.5.6-python3 `
    /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --driver-memory 2g `
    --conf spark.jars.ivy=/ivy `
    --conf spark.driver.host=127.0.0.1 `
    --conf spark.driver.bindAddress=127.0.0.1 `
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 `
    --py-files /lab/spark/schema.py `
    /lab/spark/streaming_app.py `
    --query $Query `
    --mode $Mode `
    --gap $Gap `
    --batch-size $BatchSize `
    --run-id $RunId
