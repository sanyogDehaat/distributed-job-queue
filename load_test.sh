#!/bin/bash
# Sends 200 jobs across all types in rapid succession.
# Run while the app is running to generate dashboard traffic.

BASE="http://localhost:8001/api/v1/jobs"
TYPES=("send_email" "generate_report" "process_image" "always_fail" "flaky_job")

for i in $(seq 1 200); do
  TYPE=${TYPES[$((i % ${#TYPES[@]}))]}
  curl -s -o /dev/null -X POST "$BASE" \
    -H "Content-Type: application/json" \
    -d "{\"type\": \"$TYPE\", \"payload\": {}}"
done

echo "Submitted 200 jobs."
