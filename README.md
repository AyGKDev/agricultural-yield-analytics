# Agricultural Yield Analytics with Spark and the Elastic Stack

A reproducible data engineering project for exploring agricultural yields. Generate fictional observations, run batch and event-time analytics in Apache Spark, and analyse relationships between region, crop and week with Scala GraphX. An optional Logstash pipeline indexes the same synthetic observations into Elasticsearch for Kibana exploration.

The project began as joint coursework. This portfolio edition uses an independent, seed-based data generator and runs Spark locally on two threads.

## Architecture

```mermaid
flowchart LR
    G[Seeded synthetic generator] --> C[Historical CSV]
    G --> E[JSON event files]
    G --> V[Graph vertices and edges]
    C --> B[Spark SQL quality and yield aggregates]
    E --> S[Structured Streaming validation and deduplication]
    S --> W[Window metrics and rejected-event sink]
    V --> X[GraphX connected components and PageRank]
    C --> L[Logstash validation and parsing]
    L --> I[Elasticsearch]
    I --> K[Kibana]
```

| Component | What it demonstrates |
| --- | --- |
| Spark SQL | Typed ingestion, mutually exclusive quality labels, and aggregate yield by crop, month and farming practices |
| Structured Streaming | File replay, a five-minute event-time watermark, duplicate suppression, and 10-minute windows sliding every five minutes |
| GraphX | Joined vertex and edge data, connected components and fixed-iteration PageRank |
| Elastic Stack | CSV normalization, timestamp parsing, deterministic Elasticsearch document IDs and dashboard-ready mappings |

## Run the local demo

Use Python 3.12, Java 11 and Bash. Ensure `JAVA_HOME` points to a Java 11 installation when several JDKs are installed.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
bash tests/smoke.sh run/quickstart
```

The smoke run generates 400 historical observations and 44 streaming events. It checks seeded regeneration, batch group totals, event validation and deduplication, the sliding windows, and the GraphX output. It prints the run directory and writes all data there. Pick a fresh output directory for a rerun. The Spark demo works without an Elastic cluster or any credentials.

To run just one component, generate the inputs once and pass their paths explicitly. Keep the local Spark driver on loopback.

```bash
export SPARK_LOCAL_IP=127.0.0.1
python demo/generate.py --output run/data --seed 42
spark-submit --master 'local[2]' spark/batch.py \
  --input run/data/observations.csv --output run/batch
spark-submit --master 'local[2]' spark/streaming.py \
  --input run/data/events --output run/stream
AGRI_DATA_DIR="$PWD/run/data" spark-shell --master 'local[2]' -i spark/graphx.scala </dev/null
```

For Elasticsearch indexing and Kibana setup, see the [Elastic walkthrough](docs/elastic.md). The [project analysis](docs/project-analysis.md) explains the original coursework, the portability changes, and the limits of the synthetic results.

## Output and interpretation

The demonstration checks whether the pipeline preserves record counts and computes the intended aggregates. Fertilizer and irrigation associations are built into the synthetic generator. They illustrate grouped comparisons and do not measure the real effect of a farming practice. Simulated dates describe event-time processing rather than real agricultural seasonality.

```text
demo/               Seeded historical, event and graph inputs
spark/              Batch, Structured Streaming and GraphX jobs
elk/                Logstash pipeline and Elasticsearch mapping
tests/              End-to-end smoke run and output checks
docs/               Project analysis and Elastic walkthrough
```

Portfolio edition maintained by [AyGKDev](https://github.com/AyGKDev).
