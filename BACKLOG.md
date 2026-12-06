# Backlog

Estado al cierre de la entrega final (09/12/2026). Lo obligatorio de la consigna (secciones 7.2 a 7.5) está hecho; queda lo deseable y lo que está fuera de alcance.

## Hecho para la entrega final

Lo que estaba como obligatorio después de la segunda entrega.

| Tarea | Dónde |
|---|---|
| `cost_anomaly_mart` en streaming (con su checkpoint) y carga continua en Cassandra | Notebook 6.8 a 6.10; D20 |
| Bronze y Silver de `support_tickets` con TK-01 a TK-03 | Notebook 3.2 y 4.8 |
| Silver de `billing_monthly` con BI-01 a BI-03; D13 y D14 resueltas | Notebook 4.9 |
| Gold y Cassandra de `tickets_by_org_date`, `revenue_by_org_month` y `genai_tokens_by_org_date` | Notebook 5.4 a 5.6 y 6.3 a 6.7 |
| Bronze y Silver de `users`, `marketing_touches` y `nps_surveys` | Notebook 3.2 y 4.10 |
| Componente analítico final | [`docs/analitica_ml.md`](docs/analitica_ml.md) |
| Configuración externa | [`config/pipeline.json`](config/pipeline.json) |
| Diagrama final y documentación técnica | [`docs/diagramas/arquitectura_v3_vertical.png`](docs/diagramas/arquitectura_v3_vertical.png), [`docs/arquitectura_final.md`](docs/arquitectura_final.md) |
| Comparar el costo del camino streaming con el del batch nocturno (era deseable) | Notebook 6.9: igual fila por fila |
| Anonimizar los emails de `users` (era deseable) | Notebook 4.10; D23 |

## Deseable

Mejoras que suman pero no ponen en riesgo el MVP. Ordenadas por prioridad.

| # | Tarea | Por qué |
|---|---|---|
| 1 | Aviso automático si el atraso del monitoreo supera 10 minutos | Criterio de éxito del diseño (1.4). Hoy se mide el tiempo por micro-batch, pero nadie recibe un aviso |
| 2 | Recalcular los umbrales de anomalía en forma periódica, solo con el histórico anterior | D17. Hoy se calculan con todo el histórico de Bronze, incluidos los eventos que después se evalúan |
| 3 | Compactar los archivos chicos de Bronze, Silver y Gold | D05. Por ejemplo, tickets queda en 115 carpetas de un archivo cada una |
| 4 | Separar el notebook en scripts (`src/`) y pruebas (`tests/`) | Consigna 8.1. Hoy todo vive en un notebook y las pruebas son `assert` dentro de él |
| 5 | Marcar en Gold lo que viene de recursos con `pii:true` | Gobierno. Silver ya tiene `has_pii`, pero Gold no lo informa |
| 6 | Streaming para P1 | D12. `cost_anomaly_mart` ya calcula ese costo diario en streaming |
| 7 | Modelo de anomalías por cliente | [`docs/analitica_ml.md`](docs/analitica_ml.md). Solo si aparece una etiqueta para medirlo |
| 8 | Agregar el mes a la clave de partición de P1 (bucket) y partir el día en `cost_anomaly_mart` | D19 y D20, por si las particiones crecen mucho |

## Fuera de alcance

Lo que no se va a hacer en el proyecto, con el motivo.

| Tarea | Motivo |
|---|---|
| Cluster real con almacenamiento distribuido y replicación (HDFS o nube) | El proyecto corre en Colab, en una sola máquina. El diseño ya está pensado para un cluster |
| Orquestador o programador de tareas (cron, Airflow) y streams prendidos todo el tiempo | El proceso nocturno se lanza a mano corriendo el notebook (diseño 11.3); los streams corren con `availableNow` |
| Kafka u otra cola de mensajes | La fuente de eventos son archivos; el streaming de archivos alcanza para el caso |
| Historial de cambios de los maestros (SCD) | D09 |
| Tipos de cambio reales de una fuente externa | Supuesto: los montos ya vienen en USD (D14) |
