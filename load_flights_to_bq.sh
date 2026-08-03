#!/bin/bash

PROJECT="<gcp-project-id>"
DATASET="raw"
BUCKET="gs://<gcs-raw-bucket-name>"


echo "===================================="
echo "Starting BigQuery Load Process"
echo "===================================="


echo "Removing existing BigQuery tables..."

bq rm -f -t ${PROJECT}:${DATASET}.airlines
bq rm -f -t ${PROJECT}:${DATASET}.airports
bq rm -f -t ${PROJECT}:${DATASET}.flights


echo "Old tables removed"


echo "===================================="
echo "Loading Airlines table..."
echo "===================================="


bq load \
--replace \
--source_format=CSV \
--skip_leading_rows=1 \
--schema=IATA_CODE:STRING,AIRLINE:STRING \
${PROJECT}:${DATASET}.airlines \
${BUCKET}/airlines


if [ $? -ne 0 ]; then
    echo "Airlines table load failed"
    exit 1
fi


echo "Airlines loaded successfully"


echo "===================================="
echo "Loading Airports table..."
echo "===================================="


bq load \
--replace \
--source_format=CSV \
--skip_leading_rows=1 \
--schema=IATA_CODE:STRING,AIRPORT:STRING,CITY:STRING,STATE:STRING,COUNTRY:STRING,LATITUDE:FLOAT,LONGITUDE:FLOAT \
${PROJECT}:${DATASET}.airports \
${BUCKET}/airports


if [ $? -ne 0 ]; then
    echo "Airports table load failed"
    exit 1
fi


echo "Airports loaded successfully"


echo "===================================="
echo "Loading Flights table..."
echo "===================================="


bq load \
--replace \
--source_format=CSV \
--skip_leading_rows=1 \
--autodetect \
${PROJECT}:${DATASET}.flights \
${BUCKET}/flights


if [ $? -ne 0 ]; then
    echo "Flights table load failed"
    exit 1
fi


echo "Flights loaded successfully"


echo "===================================="
echo "Validating Airlines table"
echo "===================================="


bq query --use_legacy_sql=false \
"SELECT * FROM \`${PROJECT}.${DATASET}.airlines\` LIMIT 5"


echo "===================================="
echo "BigQuery load completed successfully"
echo "===================================="