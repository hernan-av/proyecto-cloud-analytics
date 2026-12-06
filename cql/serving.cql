-- Cloud Provider Analytics · Serving en Cassandra (AstraDB)
-- Keyspace: cloud_analytics (en AstraDB se crea desde el portal, no con CQL)
-- Modelo query-first: una tabla por consulta; cada consulta lee una sola partición.
-- P1 a P5 se particionan por org_id; el monitoreo de anomalías, por usage_date (D19, D20).

-- Las tablas se nombran completas (keyspace.tabla), como recomienda Astra.

-- P1. Costos y requests diarios por organización y servicio en un rango de fechas
-- Partición: org_id · Clustering: usage_date DESC, service
CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (
    org_id            text,
    usage_date        date,
    service           text,
    org_name          text,
    daily_cost_usd    double,
    requests          double,
    cpu_hours         double,
    storage_gb_hours  double,
    genai_tokens      bigint,
    carbon_kg         double,
    events            int,
    anomaly_events    int,
    anomaly_cost_usd  double,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- P2. Top-N servicios por costo acumulado en los últimos 14 días para una organización
-- El ranking se calcula en Spark (Cassandra no agrega ni ordena por una suma).
-- Partición: org_id · Clustering: rank
CREATE TABLE IF NOT EXISTS cloud_analytics.org_top_services_14d (
    org_id        text,
    rank          int,
    service       text,
    cost_usd_14d  double,
    requests_14d  double,
    window_start  date,
    window_end    date,
    PRIMARY KEY ((org_id), rank)
) WITH CLUSTERING ORDER BY (rank ASC);

-- P3. Tickets críticos y tasa de SLA breach por día, últimos 30 días, para una organización
-- La gravedad va antes que la fecha: igualdad en severity y rango en ticket_date, sin ALLOW FILTERING.
-- Partición: org_id · Clustering: severity, ticket_date DESC
CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_by_org_date (
    org_id           text,
    severity         text,
    ticket_date      date,
    org_name         text,
    tickets          int,
    open_tickets     int,
    sla_breached     int,
    sla_breach_rate  double,
    csat_avg         double,
    csat_responses   int,
    PRIMARY KEY ((org_id), severity, ticket_date)
) WITH CLUSTERING ORDER BY (severity ASC, ticket_date DESC);

-- P4. Revenue mensual con créditos e impuestos aplicados, en USD (D13, D14)
-- Partición: org_id · Clustering: billing_month DESC
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
    org_id                text,
    billing_month         date,
    org_name              text,
    invoices              int,
    currency              text,
    exchange_rate_to_usd  double,
    fx_applied            double,
    subtotal_usd          double,
    credits_usd           double,
    taxes_usd             double,
    net_revenue_usd       double,
    revenue_usd           double,
    flagged_sign          int,
    flagged_rate          int,
    PRIMARY KEY ((org_id), billing_month)
) WITH CLUSTERING ORDER BY (billing_month DESC);

-- P5. Tokens GenAI y costo estimado por día (solo eventos genai v2, desde el 18/07/2025)
-- Partición: org_id · Clustering: usage_date DESC
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_date (
    org_id              text,
    usage_date          date,
    org_name            text,
    genai_tokens        bigint,
    genai_cost_usd      double,
    cost_per_1k_tokens  double,
    requests            double,
    events              int,
    anomaly_events      int,
    PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Monitoreo de FinOps: anomalías de costo de un día, en todos los clientes (D20)
-- Se carga en cada micro-batch del stream; solo filas con anomalías.
-- Partición: usage_date · Clustering: org_id, service
CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomaly_mart (
    usage_date          date,
    org_id              text,
    service             text,
    org_name            text,
    events              int,
    daily_cost_usd      double,
    anomaly_events      int,
    anomaly_cost_usd    double,
    max_event_cost_usd  double,
    anomaly_score       double,
    updated_ts          timestamp,
    PRIMARY KEY ((usage_date), org_id, service)
);

-- Consulta P1 (ejemplo)
SELECT usage_date, service, daily_cost_usd, requests, anomaly_events
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-03';

-- Consulta P2 (ejemplo, top 5)
SELECT rank, service, cost_usd_14d, requests_14d, window_start, window_end
FROM cloud_analytics.org_top_services_14d
WHERE org_id = 'org_53lc58dr' LIMIT 5;

-- Consulta P3 (ejemplo: críticos de los últimos 30 días; el dataset termina el 31/08/2025)
SELECT ticket_date, tickets, open_tickets, sla_breached, sla_breach_rate, csat_avg
FROM cloud_analytics.tickets_by_org_date
WHERE org_id = 'org_w3zp08j3' AND severity = 'critical' AND ticket_date >= '2025-08-02';

-- Consulta P4 (ejemplo)
SELECT billing_month, currency, subtotal_usd, credits_usd, taxes_usd, revenue_usd, fx_applied
FROM cloud_analytics.revenue_by_org_month
WHERE org_id = 'org_53lc58dr';

-- Consulta P5 (ejemplo)
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens, anomaly_events
FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = 'org_pbhsahxt' AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-07';

-- Monitoreo (ejemplo: anomalías del último día)
SELECT org_id, service, org_name, anomaly_events, anomaly_cost_usd, anomaly_score, updated_ts
FROM cloud_analytics.cost_anomaly_mart
WHERE usage_date = '2025-08-31';
