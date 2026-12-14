# Optional Elastic Stack walkthrough

Use an Elasticsearch 8.x deployment with HTTPS and a compatible Logstash installation. Generate the synthetic CSV with `python demo/generate.py --output run/data` from the repository root.

## Create the index and prepare Logstash

1. In Kibana **Dev Tools**, run `PUT agriculture-yield-demo` with the contents of [mapping.json](../elk/mapping.json) as the request body. The mapping defines exact-match category fields, numeric measures, record ID, and the observation date.
2. Use a dedicated Elasticsearch API key with `monitor` cluster access and `write` access to `agriculture-yield-demo`. Create the index with an administrative account before using the ingestion key.
3. Export the following values in your shell. Point `ES_CA_CERT` at the trusted CA file and load `ES_API_KEY` from your local secret store in Logstash's `id:api_key` format.

```bash
mkdir -p run/elastic
export ES_URL=https://localhost:9200
export ES_CA_CERT="$PWD/run/elastic/http_ca.crt"
export AGRI_CSV="$PWD/run/data/observations.csv"
export AGRI_COMPLETED_LOG="$PWD/run/elastic/completed.log"
export AGRI_SINCEDB="$PWD/run/elastic/observations.sincedb"
```

Validate the pipeline and run the one-shot file input with one worker so CSV header skipping works reliably.

```bash
logstash --config.test_and_exit -w 1 -f elk/pipeline.conf
logstash -w 1 -f elk/pipeline.conf
```

Use a new run directory or a new sincedb path to deliberately replay the same CSV. The input logs completion without removing the file. Stable IDs mean that replaying the same records updates them instead of adding copies.

## Inspect the index in Kibana

Create an `agriculture-yield-demo` data view with `@timestamp` as its time field. Set the time picker to January–June 2024 for the seeded data. In Lens, add a date histogram of average `Yield_tons_per_hectare`, a crop breakdown, and a table grouped by region and soil. Set the date range before interpreting an empty chart.

References: [Elastic single-node setup](https://www.elastic.co/docs/deploy-manage/deploy/self-managed/install-elasticsearch-docker-basic), [Logstash CSV filter](https://www.elastic.co/docs/reference/logstash/plugins/plugins-filters-csv), [Logstash Elasticsearch output](https://www.elastic.co/docs/reference/logstash/plugins/plugins-outputs-elasticsearch).
