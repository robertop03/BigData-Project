# NYC Mobility Analysis — AWS Deployment

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Execution dates:** 15 December 2026 (full), 16 December 2026 (sample)  
**Language:** English | [Italiano](ita/06_aws_deployment_IT.md)

Operational guide to the Scala applications submitted to AWS Academy EMR. Run host commands in Git Bash from the repository root; run Gradle in the Dev Container. The sample and full benchmark both completed and their results and histories were retained. All commands are for reproduction, not required to inspect the saved results.

## 1. AWS CLI and S3

Start the Learner Lab. Copy temporary credentials from **AWS Details → AWS CLI** into the private `aws/credentials` file, using the course template. Refresh them after a lab restart. Region: `us-east-1`. Never include credentials or private keys in Git or the submission.

```bash
export AWS_SHARED_CREDENTIALS_FILE=aws/credentials
export AWS_CONFIG_FILE=aws/config
BUCKET="unibo-bd2627-nyc-mobility"
```

Use a globally unique bucket name if reproducing in another account. Create the bucket only once. Prepare the development sample and twelve 2023 Parquet inputs with notebook 02 and upload:

```bash
aws s3api create-bucket --bucket "$BUCKET"
aws s3 sync datasets/sample/trips/ "s3://$BUCKET/datasets/sample_2023/trips/" \
  --exclude "*" --include "*.parquet"
aws s3 cp datasets/sample/taxi_zone_lookup.csv "s3://$BUCKET/datasets/sample_2023/taxi_zone_lookup.csv"
aws s3 cp datasets/lookup/taxi_zone_lookup.csv "s3://$BUCKET/datasets/lookup/taxi_zone_lookup.csv"
aws s3 sync datasets/raw/ "s3://$BUCKET/datasets/raw/" \
  --exclude "*" --include "fhvhv_tripdata_2023-*.parquet"
aws s3api put-object --bucket "$BUCKET" --key log/
```

The benchmark uses 5.82 GB of 2023 data. The sample includes January and July of 2023 and occupies 3.17 MB locally.

## 2. Build and create cluster

In the Dev Container, build the JAR using the course Gradle configuration (Spark 4.1.1, Scala 2.13, Java 17 target).

```bash
./gradlew clean jar
```

On the host:

```bash
aws s3 cp build/libs/BigDataProject.jar "s3://$BUCKET/jars/BigDataProject-benchmark-ser.jar"
```

Use an existing EC2 key pair in the region. If none exists, choose an unused key-pair name, create it once with the following command and keep the downloaded key private. Do not overwrite an existing key file.

```bash
mkdir -p aws/keys
KEY_NAME="nyc-mobility-key"
(set -o noclobber; aws ec2 create-key-pair --key-name "$KEY_NAME" --key-type rsa \
  --key-format ppk --query KeyMaterial --output text > "aws/keys/$KEY_NAME.ppk")
```

For the sample use `m4.large`. The final full benchmark and subsequent validation use `m4.xlarge`. Create a cluster with the chosen instance type (one primary and two core nodes, course EMR 8.1.0 release and roles), using the actual existing key name if different.

```bash
KEY_NAME="nyc-mobility-key"
INSTANCE_TYPE="m4.large"

CLUSTER_ID=$(aws emr create-cluster \
  --name "NYC Mobility Cluster" \
  --log-uri "s3://$BUCKET/log/" \
  --release-label "emr-spark-8.1.0" \
  --instance-groups \
    InstanceGroupType=MASTER,InstanceCount=1,InstanceType=$INSTANCE_TYPE \
    InstanceGroupType=CORE,InstanceCount=2,InstanceType=$INSTANCE_TYPE \
  --service-role EMR_DefaultRole \
  --ec2-attributes InstanceProfile=EMR_EC2_DefaultRole,KeyName="$KEY_NAME" \
  --step-concurrency-level 1 \
  --region us-east-1 --query 'ClusterId' --output text)
```

Wait for the cluster to be ready and use step concurrency 1 so the jobs execute sequentially. In the AWS console: **EMR → Clusters → selected cluster → Steps**. The first cluster became ready after roughly 7 min 19 s.

## 3. Sample execution

Submit the Scala application in both modes with separate sample outputs:

```bash
for MODE in baseline optimized; do
  aws emr add-steps --cluster-id "$CLUSTER_ID" --steps "[{
    \"Name\":\"NYC Mobility - Sample $MODE\",
    \"Type\":\"CUSTOM_JAR\",
    \"ActionOnFailure\":\"CANCEL_AND_WAIT\",
    \"Jar\":\"command-runner.jar\",
    \"Args\":[\"spark-submit\",\"--master\",\"yarn\",\"--deploy-mode\",\"cluster\",
      \"--conf\",\"spark.mobility.validate=true\",
      \"--class\",\"mobility.MobilityApp\",
      \"s3://$BUCKET/jars/BigDataProject-benchmark-ser.jar\",\"$MODE\",
      \"s3://$BUCKET/outputs/sample_2023\",
      \"s3://$BUCKET/datasets/sample_2023/taxi_zone_lookup.csv\",
      \"s3://$BUCKET/datasets/sample_2023/trips/\"]
  }]" || break
done
```

After both steps complete, retrieve the outputs:

```bash
aws s3 sync "s3://$BUCKET/outputs/sample_2023/" outputs/aws/sample/
```

Export the original histories using a dedicated step:

```bash
aws emr add-steps --cluster-id "$CLUSTER_ID" --steps "[{
  \"Name\":\"Export Sample 2023 Spark Event Logs\",
  \"Type\":\"CUSTOM_JAR\",
  \"ActionOnFailure\":\"CONTINUE\",
  \"Jar\":\"command-runner.jar\",
  \"Args\":[\"s3-dist-cp\",\"--src=hdfs:///var/log/spark/apps/\",
    \"--dest=s3://$BUCKET/event_logs/sample_2023/\"]
}]"
```

After `COMPLETED`:

```bash
aws s3 sync "s3://$BUCKET/event_logs/sample_2023/" event_logs/aws/sample_2023/
```

Notebook 05 verifies the six implementations (15/15 exact comparisons); notebook 06 analyzes the histories.

## 4. Full-year benchmark

Initial full optimized trials on m4.large failed with Java heap exhaustion, even after serialized caching was tried. The final benchmark was run on a new cluster with the same one-primary/two-core layout using m4.xlarge. After collecting results and histories from the initial cluster, terminate it when no longer needed (Section 7). Repeat the cluster creation command in Section 2 with `INSTANCE_TYPE="m4.xlarge"` and the existing key, retaining the new cluster ID. Use the final Scala source: `MEMORY_AND_DISK_SER` for `validTrips` and optional diagnostics disabled in both benchmark modes. Rebuild the JAR in the Dev Container (`./gradlew clean jar`) and upload from the host:

```bash
aws s3 cp build/libs/BigDataProject.jar "s3://$BUCKET/jars/BigDataProject-benchmark-ser.jar"
```

Submit exactly the twelve 2023 monthly files. Both modes use the same resource configuration (2 executors × 2 cores, 8 GiB heap each, 2 GiB driver, no dynamic allocation, parallelism and optimized keyed partition count 192).

```bash
TRIP_ARGS=""
for MONTH in 2023-{01..12}; do
  TRIP_ARGS="$TRIP_ARGS,\"s3://$BUCKET/datasets/raw/fhvhv_tripdata_$MONTH.parquet\""
done

submit_full() {
  MODE="$1"
  aws emr add-steps --cluster-id "$CLUSTER_ID" --steps "[{
    \"Name\":\"NYC Mobility - 2023 XL $MODE\",
    \"Type\":\"CUSTOM_JAR\",
    \"ActionOnFailure\":\"CANCEL_AND_WAIT\",
    \"Jar\":\"command-runner.jar\",
    \"Args\":[\"spark-submit\",\"--master\",\"yarn\",\"--deploy-mode\",\"cluster\",
      \"--num-executors\",\"2\",\"--executor-cores\",\"2\",\"--executor-memory\",\"8g\",
      \"--driver-cores\",\"1\",\"--driver-memory\",\"2g\",
      \"--conf\",\"spark.executor.memoryOverhead=1024\",
      \"--conf\",\"spark.driver.memoryOverhead=512\",
      \"--conf\",\"spark.dynamicAllocation.enabled=false\",
      \"--conf\",\"spark.default.parallelism=192\",
      \"--conf\",\"spark.mobility.partitions=192\",
      \"--conf\",\"spark.mobility.validate=false\",
      \"--class\",\"mobility.MobilityApp\",
      \"s3://$BUCKET/jars/BigDataProject-benchmark-ser.jar\",\"$MODE\",
      \"s3://$BUCKET/outputs/full_2023_xl\",
      \"s3://$BUCKET/datasets/lookup/taxi_zone_lookup.csv\"$TRIP_ARGS]
  }]"
}

submit_full optimized
# After the optimized step is COMPLETED:
submit_full baseline
```

Both completed. Retain the exact full runs, rather than mixing them with earlier trials:

| Mode | S3 run directory under `outputs/full_2023_xl/` | Application ID |
|---|---|---|
| Optimized | `optimized/run_20261215_180203_021944` | `application_1797357251692_0001` |
| Baseline | `baseline/run_20261215_182132_356159` | `application_1797357251692_0002` |

## 5. Export histories and aggregate outputs

When direct Spark History Server access was unavailable, the original rolling logs were exported from HDFS using an EMR step:

```bash
aws emr add-steps --cluster-id "$CLUSTER_ID" --steps "[{
  \"Name\":\"Export Spark Event Logs\",
  \"Type\":\"CUSTOM_JAR\",
  \"ActionOnFailure\":\"CONTINUE\",
  \"Jar\":\"command-runner.jar\",
  \"Args\":[\"s3-dist-cp\",\"--src=hdfs:///var/log/spark/apps/\",
    \"--dest=s3://$BUCKET/event_logs/full_2023_xl/\"]
}]"
```

After this export step is COMPLETED:

```bash
aws s3 sync "s3://$BUCKET/event_logs/full_2023_xl/" event_logs/aws/full_2023_xl/
```

Keep these original directories and the sample rolling histories. The four original event segments were also losslessly converted to portable ZIP DEFLATE (JSON Lines with a SHA-256 manifest) in `event_logs/aws/spark_events_portable.zip`. Notebook 06 reads this derived archive without Zstandard; retain it together with the original histories.

Download the two compact optimized aggregates used by notebook 07 to the expected flattened local paths:

```bash
OPTIMIZED_PATH="s3://$BUCKET/outputs/full_2023_xl/optimized/run_20261215_180203_021944"
for TABLE in zone_mobility final_mobility; do
  aws s3 sync "$OPTIMIZED_PATH/$TABLE/" "outputs/aws/full_2023_xl/optimized/$TABLE/"
done
```

The full enriched-routes outputs were retained on S3 for distributed validation; downloading them is unnecessary for the local notebooks.

## 6. Distributed full results validation

Since the original XL cluster terminated when the Learner Lab expired, the validation was performed on a new XL cluster against the existing S3 outputs. Rebuild the JAR with `mobility.FullResultsValidation` in the Dev Container (`./gradlew clean jar`) and upload from the host:

```bash
aws s3 cp build/libs/BigDataProject.jar "s3://$BUCKET/jars/BigDataProject-validation.jar"
```

Set `CLUSTER_ID` to the new ready cluster ID and use the exact completed run paths below (for a new experiment, substitute its actual run paths).

```bash
OUTPUT_ROOT="s3://$BUCKET/outputs/full_2023_xl"
BASELINE_PATH="$OUTPUT_ROOT/baseline/run_20261215_182132_356159"
OPTIMIZED_PATH="$OUTPUT_ROOT/optimized/run_20261215_180203_021944"
VALIDATION_PATH="s3://$BUCKET/outputs/validation/full_2023_xl/$(date -u +%Y%m%d_%H%M%S)"

aws emr add-steps --cluster-id "$CLUSTER_ID" --steps "[{
  \"Name\":\"NYC Mobility - Full Results Validation\",
  \"Type\":\"CUSTOM_JAR\",
  \"ActionOnFailure\":\"CANCEL_AND_WAIT\",
  \"Jar\":\"command-runner.jar\",
  \"Args\":[\"spark-submit\",\"--master\",\"yarn\",\"--deploy-mode\",\"cluster\",
    \"--num-executors\",\"2\",\"--executor-cores\",\"2\",\"--executor-memory\",\"8g\",
    \"--driver-cores\",\"1\",\"--driver-memory\",\"2g\",
    \"--conf\",\"spark.executor.memoryOverhead=1024\",
    \"--conf\",\"spark.driver.memoryOverhead=512\",
    \"--conf\",\"spark.dynamicAllocation.enabled=false\",
    \"--conf\",\"spark.sql.shuffle.partitions=192\",
    \"--class\",\"mobility.FullResultsValidation\",
    \"s3://$BUCKET/jars/BigDataProject-validation.jar\",
    \"$BASELINE_PATH\",\"$OPTIMIZED_PATH\",\"$VALIDATION_PATH\"]
}]"

```

Once the validation completes:

```bash
aws s3 sync "$VALIDATION_PATH/" outputs/aws/validation/full_2023_xl/
```

Notebook 05 verifies the report: all three full tables passed, with 75,245, 16,642,219 and 11,430 rows per mode respectively and zero error counters. Notebook 06 confirms 1.67× speedup and 40.2% shorter application duration. Notebook 07 interprets the validated aggregate results. See [Results Validation](05_results_validation.md), [Performance Analysis](06_performance_analysis.md) and [Mobility Analysis](07_mobility_analysis.md).

## 7. Shutdown

After collecting results and histories, terminate any remaining cluster to avoid unnecessary credit usage, then end the Learner Lab.

```bash
aws emr terminate-clusters --cluster-ids "$CLUSTER_ID"
```

Do not terminate running applications or destroy their histories before saving them.
