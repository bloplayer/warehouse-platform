#!/bin/bash
set -euo pipefail
umask 077

run_id=${1:-}
if [[ ! "$run_id" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$ ]]; then
  echo 'Invalid warehouse run identifier' >&2
  exit 2
fi
if [[ ! -r "/work/runs/$run_id/job.json" ]]; then
  echo 'Warehouse manifest unavailable' >&2
  exit 2
fi

export JAVA_HOME=/opt/java/warehouse-jdk
export SPARK_HOME=/opt/spark
export SPARK_LOCAL_DIRS=/work/spark-tmp
export WAREHOUSE_RUN_ROOT=/work/runs
export WAREHOUSE_INPUT_ROOT=/work/uploads
export TZ=UTC
jar_list=$(printf '%s,' /opt/warehouse/drivers/*.jar)
log="/work/runs/$run_id/spark.log"
touch "$log"
chmod 0600 "$log"
printf 'runId=%s spark-submit started\n' "$run_id" | tee -a "$log"
"$SPARK_HOME/bin/spark-submit" \
  --master "local[${WAREHOUSE_SPARK_THREADS:-2}]" \
  --driver-memory "${WAREHOUSE_SPARK_DRIVER_MEMORY:-1g}" \
  --conf "spark.driver.extraJavaOptions=-Djava.io.tmpdir=$SPARK_LOCAL_DIRS" \
  --jars "${jar_list%,}" \
  --class com.dataagent.warehouse.WarehouseJob /opt/warehouse/warehouse-jobs.jar "$run_id" \
  >/dev/null 2>&1 &
spark_pid=$!
stop_spark() {
  kill -TERM "$spark_pid" 2>/dev/null || true
  wait "$spark_pid" 2>/dev/null || true
  printf 'runId=%s spark-submit terminated\n' "$run_id" | tee -a "$log"
  exit 143
}
trap stop_spark INT TERM
code=0
wait "$spark_pid" || code=$?
printf 'runId=%s spark-submit finished exit=%s\n' "$run_id" "$code" | tee -a "$log"
exit "$code"
