# Project analysis

The coursework built a three-VM pipeline with an Elasticsearch cluster, Kibana and Logstash, and a standalone Spark node. It joined three complementary analyses. Spark SQL summarized historical yields, Structured Streaming exercised duplicate and invalid event handling, and GraphX represented links between region, crop and week. The academic submission used a sample of a third-party synthetic crop-yield dataset and simulated dates.

## What the portfolio edition verifies

- **Portable execution.** Local paths, private hostnames and VM startup commands were replaced with explicit paths and ordinary Spark launch commands. Elastic ingestion is optional and uses HTTPS, a trusted CA and an API key supplied at runtime.
- **Aggregation grain.** The coursework indexed region–soil–crop groups by region alone and monthly rows by year alone. These IDs could cause document collisions. The portfolio edition writes each aggregate row to CSV at its full grain. Logstash assigns raw observation documents stable IDs from `record_id`.
- **Streaming state.** Deduplication uses Spark's watermark-aware operator and a dedicated checkpoint. Generated files receive strictly increasing modification times because Spark uses those times to order the replay. Accepted events are materialized before aggregation so the replay separates the two stateful operations. The bounded demo collects a complete result, including the final windows.
- **Graph construction.** Vertices are groups of valid observations by region, crop and ISO week. Edges link consecutive observed weeks within a region and crop, and link consecutive labels within a crop and week. The second relation describes a graph rule and carries no geographic interpretation. Endpoint validation uses Spark joins instead of collecting a vertex set on the driver.
- **Reproducibility.** A fixed seed generates new inputs without downloading a dataset. The smoke test checks counts at each stage. Two overlapping windows include each eligible event.

## Boundaries

The synthetic generator chooses its own schedules, labels and yield relationships. The original input sample, derived graph tables, VM configuration, coursework PDF and video stayed with the original submission. Their measurements and performance figures are outside this demonstration.

Practice-group means are descriptive. The generator gives fertilizer and irrigation small effects by construction. Dates are synthetic, graph rank depends on the selected edge rules, and the workload does not measure cluster throughput. The project focuses on ingestion, batch and event-time analysis, and reproducible graph processing rather than a predictive model.

The original work was a joint academic project. This repository contains the independently prepared portfolio edition.
