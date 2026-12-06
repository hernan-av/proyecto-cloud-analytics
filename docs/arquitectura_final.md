# Arquitectura final · Cloud Provider Analytics

Cómo quedó implementada la arquitectura en la entrega final, cómo se llega desde cada fuente hasta cada consulta y qué cambió respecto del diseño de la primera entrega.

**Diagrama:** [`diagramas/arquitectura_v3_vertical.png`](diagramas/arquitectura_v3_vertical.png) (editable en [`.drawio`](diagramas/arquitectura_v3_vertical.drawio)).
**Implementación:** [`notebooks/03_pipeline.ipynb`](../notebooks/03_pipeline.ipynb). **Decisiones:** [`DECISIONS.md`](../DECISIONS.md).

---

## 1. Resumen

Patrón **Lambda** (D01): un camino batch para las siete fuentes que llegan por lotes y un camino streaming para los eventos de uso. Los dos se unen en Silver.

- **Camino batch:** las fuentes CSV pasan una vez por día de Landing a Bronze y a Silver. El proceso nocturno arma cuatro marts en Gold y los carga en Cassandra.
- **Camino streaming:** los eventos pasan de Landing a Bronze y a Silver con Structured Streaming, y siguen hasta Gold y Cassandra con `cost_anomaly_mart`, el monitoreo de FinOps (D02, D20).
- **Serving:** Cassandra (AstraDB), una tabla por consulta, cada una leída desde una sola partición (D19, D20).

## 2. Zonas

| Zona | Qué hay | Cómo se procesa | Controles |
|---|---|---|---|
| Landing | 7 CSV en `fecha_carga=…/` y los eventos JSONL, tal como llegan. La fuente simulada (D15) los entrega en orden de llegada, un archivo cada 10 minutos | No se modifica | Registro de llegadas |
| Bronze | Las mismas filas, tipadas, en Parquet, con `ingest_ts` y `source_file` | Fuentes batch: lectura con esquema explícito. Eventos: Structured Streaming con watermark de 1 día y deduplicación por `event_id` (D16) | Claves únicas; completitud: Landing = Bronze + tardíos (WM-01) |
| Silver | Ocho tablas limpias: eventos y siete maestros. Eventos unidos a clientes y recursos | Eventos en streaming; maestros en batch. Reglas del diccionario: se marca o va a cuarentena (D07, D08) | Bronze = Silver + cuarentena, en cada tabla |
| Gold | Cinco marts (sección 3) y el ranking de 14 días | Cuatro en batch nocturno; `cost_anomaly_mart` en streaming | Grano, totales contra Silver, MapReduce de referencia, streaming = batch |
| Cassandra | Seis tablas en el keyspace `cloud_analytics` | Carga diaria (batch) y continua (anomalías) | Filas en Cassandra = filas en Gold; consultas = Spark |

Particiones (D05): eventos por día; tickets y marketing por día; facturación y NPS por mes; maestros chicos sin partición. Parámetros del pipeline en [`config/pipeline.json`](../config/pipeline.json).

## 3. Trazabilidad: de la necesidad a la consulta

| Necesidad | Área | Fuente | Silver | Gold | Cassandra (clave) | Notebook |
|---|---|---|---|---|---|---|
| **P1.** Costos y requests diarios por cliente y servicio | FinOps | Eventos + clientes + recursos | `usage_events` | `org_daily_usage_by_service` | `((org_id), usage_date, service)` | 5.1, 6.7 |
| **P2.** Top N servicios por costo, últimos 14 días | FinOps | Eventos | `usage_events` | `org_top_services_14d` (ranking en Spark) | `((org_id), rank)` | 6.4, 6.7 |
| **P3.** Tickets críticos y tasa de SLA breach por día, 30 días | Soporte | Tickets + clientes | `support_tickets` | `tickets_by_org_date` | `((org_id), severity, ticket_date)` | 4.8, 5.4, 6.7 |
| **P4.** Revenue mensual en USD con créditos e impuestos | FinOps | Facturación + clientes | `billing_monthly` | `revenue_by_org_month` | `((org_id), billing_month)` | 4.9, 5.5, 6.7 |
| **P5.** Tokens GenAI y costo estimado por día | Producto | Eventos `genai` v2 | `usage_events` | `genai_tokens_by_org_date` | `((org_id), usage_date)` | 5.6, 6.7 |
| **Monitoreo.** Anomalías de costo del día, en minutos | FinOps | Eventos + umbrales (D17) | `usage_events` | `cost_anomaly_mart` (streaming) | `((usage_date), org_id, service)` | 6.8 a 6.10 |

`users`, `marketing_touches` y `nps_surveys` llegan limpias a Silver (4.10), aunque ninguna consulta de serving las usa.

## 4. Consigna 7.2: dónde se cumple cada punto

| Punto | Dónde |
|---|---|
| 1. Pipeline completo, batch y streaming | Notebook, secciones 1 a 6 |
| 2. Arquitectura consistente y trazable | Este documento y el diagrama v3 |
| 3. Data Lake en Parquet, particiones, promoción, calidad y evolución de esquema | Notebook 3 y 4; diccionario; eventos v1 y v2 en una sola tabla |
| 4. Spark evidenciado con logs, conteos y resultados | Registro de ejecución y [`evidence/`](../evidence/) |
| 5. Cassandra query-first, tablas y consultas | Notebook 6; [`cql/serving.cql`](../cql/serving.cql) |
| 6. Analítica o ML, con métricas y limitaciones | [`analitica_ml.md`](analitica_ml.md) |
| 7. Calidad, cuarentena, metadatos, linaje, responsables, seguridad y observabilidad | [`gobierno.md`](gobierno.md); diccionario, sección 5 |
| 8. Configuración externa, errores, idempotencia, pruebas y reinicio | `config/pipeline.json`; notebook 7; README |
| 9. Documentación técnica y presentación | `docs/` y la presentación ejecutiva |
| 10. Demostración y defensa | Video (link en el README) |

## 5. Qué cambió respecto del diseño v1

| Tema | Diseño v1 (primera entrega) | Implementado | Por qué |
|---|---|---|---|
| Llegada de los eventos | Archivos numerados por orden de llegada | Fuente simulada que los reenvía en orden, un archivo cada 10 minutos | El dataset está mezclado: cada archivo trae eventos de todo el período (D15) |
| Datos tardíos | Sin definir | Watermark de 1 día; lo que queda afuera va a cuarentena (WM-01) | D16 |
| Anomalías | "Picos extremos" | Más de 2 veces el p99 por servicio y métrica, o costo negativo | D17 |
| P2 | Sobre `org_daily_usage_by_service` | Tabla aparte `org_top_services_14d` con el ranking calculado en Spark | Cassandra no ordena por una suma (D19) |
| Monitoreo en Cassandra | Sin clave definida | Partición por día, solo filas con anomalías | La pregunta es "qué pasó hoy en todos los clientes" (D20) |
| Facturación | Moneda y signo abiertos | Montos en USD; signo solo marcado | D13, D14 |
| SLA | Umbrales por gravedad pendientes | `sla_breached` tal como llega | D21 |
| Tokens GenAI | Solo `genai` v2 | Igual; el mart empieza el 18/07/2025 | D22 |
| Datos personales | Anonimizar según gobierno | Email → hash en Silver | D23 |
| Corte del día | Abierto | UTC | D11 |

## 6. Limitaciones y próximos pasos

| Limitación | Consecuencia | Próximo paso |
|---|---|---|
| Corre en Colab, en una sola máquina | El paralelismo es el de 2 núcleos | El diseño ya está pensado para un cluster (diseño 11.3) |
| Los streams corren con `availableNow` y terminan | Se procesa lo pendiente cada vez que se corre el notebook | En producción, `processingTime` cada pocos minutos y un orquestador |
| Fuente de archivos, no una cola | Alcanza para el caso | Kafka si el volumen lo pide |
| Umbrales calculados con todo el histórico | En la muestra el p99 incluye los eventos que evalúa | Recalcularlos cada mes con el histórico anterior |
| Sin avisos automáticos | Los controles detienen el notebook, pero nadie recibe una alerta | Aviso si el monitoreo se atrasa más de 10 minutos |
| Muchos archivos chicos | Más archivos que datos en tablas como tickets | Compactar |
| Supuestos sobre los datos (moneda, SLA) | P3 y P4 dependen de supuestos sin confirmar | Confirmarlos con el negocio; se cambian en un solo lugar |
| Partición por día del monitoreo | Con muchos más clientes, partición caliente | Partir el día, por ejemplo por región |
| Todo en un notebook | Las pruebas son `assert` dentro del notebook | Separar en `src/` y `tests/` |

El detalle está en el [backlog](../BACKLOG.md).
