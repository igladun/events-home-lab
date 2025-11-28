# Track 2 – Lesson 1: Prometheus

## What is it?

Prometheus is an open-source monitoring and alerting toolkit designed for reliability and scalability. It collects metrics from configured targets by **scraping** HTTP endpoints at regular intervals, stores them in a time-series database, and provides a powerful query language (PromQL) for analysis.

Originally developed at SoundCloud, Prometheus has become the de facto standard for monitoring cloud-native applications, especially in Kubernetes environments.

## Why do we use it?

Prometheus solves the observability challenge for distributed systems:

- **Pull-Based Model**: Prometheus pulls metrics from services, making it easy to add/remove targets dynamically
- **Multi-Dimensional Data**: Labels allow flexible querying (filter by job, instance, status, etc.)
- **Powerful Queries**: PromQL enables aggregations, rates, histograms, and alerting rules
- **Service Discovery**: Auto-discovers targets in Kubernetes, Docker, and cloud providers
- **Alerting**: Built-in alerting rules with Alertmanager integration

## Key Concepts

### Metrics
Prometheus metrics are time-series data points with:
- **Name**: What's being measured (e.g., `http_requests_total`)
- **Labels**: Key-value pairs for dimensions (e.g., `method="GET"`, `status="200"`)
- **Value**: The numeric measurement
- **Timestamp**: When the measurement was taken

Example metric:
```
http_requests_total{method="POST", handler="/orders", status="200"} 1234
```

### Metric Types

| Type | Description | Example |
|------|-------------|---------|
| **Counter** | Cumulative, only increases | Total requests, errors |
| **Gauge** | Can go up or down | Temperature, queue size |
| **Histogram** | Samples in configurable buckets | Request latency distribution |
| **Summary** | Similar to histogram, pre-calculated quantiles | Request duration percentiles |

### Scraping
Prometheus **scrapes** metrics by making HTTP requests to `/metrics` endpoints on target services. Each scrape creates a sample for all exposed metrics.

```
┌────────────┐    GET /metrics    ┌─────────────┐
│ Prometheus │ ─────────────────▶ │   Service   │
│   Server   │ ◀───────────────── │  (metrics)  │
└────────────┘    metric data     └─────────────┘
```

### Jobs and Targets
- **Job**: A collection of similar targets (e.g., "flink-taskmanagers")
- **Target**: A single instance to scrape (e.g., "flink-taskmanager:9249")

### PromQL (Prometheus Query Language)
PromQL lets you query and aggregate metrics:

```promql
# Instant vector - current value
http_requests_total

# Range vector - values over time
http_requests_total[5m]

# Rate - per-second rate over 5 minutes
rate(http_requests_total[5m])

# Sum by label
sum by (method) (rate(http_requests_total[5m]))

# Filter by label
http_requests_total{status="500"}
```

### Alerting
Prometheus evaluates **alerting rules** and sends alerts to **Alertmanager**:

```yaml
groups:
  - name: example
    rules:
      - alert: HighErrorRate
        expr: rate(http_requests_total{status="500"}[5m]) > 0.1
        for: 10m
        labels:
          severity: critical
```

## In This Project

Our Prometheus setup (`docker-compose.yml`):

```yaml
prometheus:
  image: prom/prometheus:latest
  ports:
    - "9090:9090"
  volumes:
    - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
```

**Configuration** (`prometheus/prometheus.yml`):

```yaml
global:
  scrape_interval: 15s  # How often to scrape targets

scrape_configs:
  - job_name: "prometheus"
    static_configs:
      - targets: ["localhost:9090"]  # Prometheus monitors itself
```

**Extending the Configuration:**

To monitor Flink and Kafka, add scrape targets:

```yaml
scrape_configs:
  - job_name: "prometheus"
    static_configs:
      - targets: ["localhost:9090"]
  
  - job_name: "flink"
    static_configs:
      - targets: ["flink-jobmanager:9249"]
  
  - job_name: "kafka"
    static_configs:
      - targets: ["kafka:19092"]  # JMX metrics
```

**Typical Metrics in Streaming:**

| Source | Metric Examples |
|--------|-----------------|
| Flink | Records processed, checkpoint duration, backpressure |
| Kafka | Messages in/out, consumer lag, partition count |
| JVM | Heap usage, GC time, thread count |

## Explore It

### Prometheus UI
Open [http://localhost:9090](http://localhost:9090) to access:

- **Graph**: Execute PromQL queries and visualize results
- **Alerts**: View active alerts and alerting rules
- **Status > Targets**: See scrape target health
- **Status > Configuration**: View current config

### Example Queries

Try these in the Expression browser:

```promql
# See all metrics (careful, can be slow)
{__name__=~".+"}

# Prometheus self-monitoring
prometheus_http_requests_total

# Memory usage
process_resident_memory_bytes

# Scrape duration
prometheus_target_scrape_pool_sync_total
```

### Check Targets
```bash
curl http://localhost:9090/api/v1/targets | jq
```

### Query API
```bash
# Instant query
curl 'http://localhost:9090/api/v1/query?query=up'

# Range query
curl 'http://localhost:9090/api/v1/query_range?query=up&start=2024-01-01T00:00:00Z&end=2024-01-01T01:00:00Z&step=15s'
```

### Metrics Endpoint
Services expose metrics for Prometheus to scrape:
```bash
# Prometheus's own metrics
curl http://localhost:9090/metrics
```

## Learn More

- [Prometheus Documentation](https://prometheus.io/docs/introduction/overview/)
- [PromQL Basics](https://prometheus.io/docs/prometheus/latest/querying/basics/)
- [Prometheus Best Practices](https://prometheus.io/docs/practices/naming/)
- [Monitoring Flink with Prometheus](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/metric_reporters/#prometheus)
- [Monitoring Kafka](https://docs.confluent.io/platform/current/kafka/monitoring.html)

---

[← Putting It Together](1-10-putting-it-together.md) | [Index](../README.md) | [Grafana →](2-02-grafana.md)

