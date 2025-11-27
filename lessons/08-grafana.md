# Lesson 8: Grafana

## What is it?

Grafana is an open-source analytics and visualization platform that turns your metrics, logs, and traces into beautiful, actionable dashboards. It connects to various data sources (Prometheus, InfluxDB, Elasticsearch, PostgreSQL, and many more) and provides a rich set of visualization options.

Think of Grafana as the "glass pane" through which you observe your entire system's health and performance.

## Why do we use it?

Grafana provides the visualization layer for observability:

- **Unified View**: Single pane of glass for metrics from multiple sources
- **Rich Visualizations**: Time series graphs, gauges, heatmaps, tables, and more
- **Dashboards as Code**: Export/import dashboards as JSON for version control
- **Alerting**: Visual alert configuration with multiple notification channels
- **Exploration**: Ad-hoc queries to investigate issues in real-time

## Key Concepts

### Dashboards
A **dashboard** is a collection of panels organized in rows. Each dashboard focuses on a specific aspect of your system (e.g., "Kafka Overview", "Flink Jobs", "Order Pipeline").

### Panels
A **panel** is a single visualization within a dashboard. Panel types include:
- **Time Series**: Line/area/bar charts over time
- **Stat**: Single big number with optional sparkline
- **Gauge**: Visual representation of a value within a range
- **Table**: Tabular data display
- **Heatmap**: Density visualization for histograms
- **Logs**: Log lines from Loki or Elasticsearch

### Data Sources
A **data source** is a connection to a backend that stores metrics, logs, or other data. Common data sources:

| Type | Use Case |
|------|----------|
| Prometheus | Metrics (scrape-based) |
| InfluxDB | Time-series metrics |
| Elasticsearch | Logs and search |
| Loki | Log aggregation |
| PostgreSQL | Application data |
| CloudWatch | AWS metrics |

### Queries
Each panel executes **queries** against data sources. For Prometheus, queries use PromQL:

```promql
# Request rate by status code
sum by (status) (rate(http_requests_total[5m]))
```

### Variables
Dashboard **variables** enable dynamic filtering. Users can select values from dropdowns to filter all panels:

```
$job     → "flink", "kafka", "prometheus"
$instance → "flink-taskmanager:9249"
```

### Provisioning
Grafana supports **provisioning** — automatically loading data sources and dashboards from configuration files at startup. This enables infrastructure-as-code for observability.

## In This Project

Our Grafana setup (`docker-compose.yml`):

```yaml
grafana:
  image: grafana/grafana:latest
  ports:
    - "3000:3000"
  volumes:
    - ./grafana/provisioning:/etc/grafana/provisioning
    - grafana-data:/var/lib/grafana
```

**Default Credentials:**
- Username: `admin`
- Password: `admin` (you'll be prompted to change on first login)

**Pre-configured Data Source:**

The Prometheus data source is automatically provisioned (`grafana/provisioning/datasources/datasource.yml`):

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    url: http://prometheus:9090
    access: proxy
    isDefault: true
```

**Integration Architecture:**

```
┌─────────────────┐     ┌────────────────┐     ┌─────────────┐
│    Grafana      │────▶│   Prometheus   │────▶│   Services  │
│  (Dashboards)   │     │   (Metrics)    │     │ (Flink,etc) │
└─────────────────┘     └────────────────┘     └─────────────┘
```

## Explore It

### Grafana UI
Open [http://localhost:3000](http://localhost:3000) and log in with `admin` / `admin`.

### Key Areas

1. **Home**: Overview and quick access to dashboards
2. **Explore**: Ad-hoc queries without creating dashboards
3. **Dashboards**: Browse and create dashboards
4. **Alerting**: Configure alert rules and notifications
5. **Connections > Data Sources**: Manage data source connections

### Create Your First Dashboard

1. Click **Dashboards** → **New** → **New Dashboard**
2. Click **Add visualization**
3. Select **Prometheus** data source
4. Enter a query: `up`
5. Click **Run queries** to see results
6. Choose visualization type (Time series, Stat, etc.)
7. Click **Apply** to add the panel
8. Click **Save** to save the dashboard

### Useful Queries for This Lab

Try these in **Explore** (compass icon):

```promql
# Services that are up
up

# Prometheus scrape duration
prometheus_target_interval_length_seconds

# HTTP request rate (Prometheus self-monitoring)
rate(prometheus_http_requests_total[5m])

# Memory usage
process_resident_memory_bytes
```

### Import Community Dashboards

Grafana has a [dashboard library](https://grafana.com/grafana/dashboards/) with pre-built dashboards:

1. Go to **Dashboards** → **New** → **Import**
2. Enter a dashboard ID (e.g., `7589` for Kafka, `10902` for Flink)
3. Select your Prometheus data source
4. Click **Import**

### Export Dashboard as JSON

For version control:
1. Open a dashboard
2. Click the **Share** icon (or gear icon → JSON Model)
3. Copy the JSON
4. Save to `grafana/provisioning/dashboards/`

### Provisioning Dashboards

Create `grafana/provisioning/dashboards/dashboards.yml`:
```yaml
apiVersion: 1
providers:
  - name: 'default'
    folder: ''
    type: file
    options:
      path: /etc/grafana/provisioning/dashboards
```

Then add JSON dashboard files to the same directory.

## Learn More

- [Grafana Documentation](https://grafana.com/docs/grafana/latest/)
- [Getting Started with Grafana](https://grafana.com/docs/grafana/latest/getting-started/)
- [Grafana Dashboard Best Practices](https://grafana.com/docs/grafana/latest/dashboards/build-dashboards/best-practices/)
- [PromQL in Grafana](https://grafana.com/docs/grafana/latest/datasources/prometheus/)
- [Grafana Dashboard Library](https://grafana.com/grafana/dashboards/)

---

**Previous:** [Lesson 7 - Prometheus](07-prometheus.md) | **Next:** [Lesson 9 - Kafka UI](09-kafka-ui.md)

