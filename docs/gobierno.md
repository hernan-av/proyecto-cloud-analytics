# Gobierno de datos

Controles, metadatos, linaje, responsables, acceso y observabilidad del pipeline. Lo que se implementó está en el [notebook](../notebooks/03_pipeline.ipynb); lo que es regla de operación (y no aplica en Colab) se indica.

## 1. Responsables

Supuesto para un entorno real: cada tabla tiene un dueño de negocio (decide qué significa el dato y si una corrección es válida) y un responsable técnico (mantiene el proceso). En el proyecto, el responsable técnico de todo el pipeline es el equipo.

| Datos | Dueño de negocio | Responsable técnico |
|---|---|---|
| Eventos de uso, facturación y marts de costos (`org_daily_usage_by_service`, `org_top_services_14d`, `revenue_by_org_month`, `cost_anomaly_mart`) | FinOps | Equipo de datos |
| Tickets de soporte y `tickets_by_org_date` | Soporte | Equipo de datos |
| Tokens de GenAI, carbono y `genai_tokens_by_org_date` | Producto | Equipo de datos |
| Clientes, usuarios y recursos | Ventas / Operaciones | Equipo de datos |
| Contactos de marketing y encuestas NPS | Marketing | Equipo de datos |
| Cuarentena | Dueño de la tabla de origen (decide qué se corrige) | Equipo de datos (la revisa y la informa) |

Ejemplo: las 13 facturas con subtotal negativo se marcan y no se corrigen (D13). Las revisa FinOps, que es quien puede pedir la corrección en el sistema de facturación.

## 2. Controles

| Control | Dónde | Qué pasa si falla |
|---|---|---|
| Esquema explícito y `_corrupt_record` | Bronze | La fila sigue en Bronze; en Silver va a cuarentena (FMT-01) |
| Claves únicas en las siete fuentes batch y `event_id` único en eventos | Bronze | El notebook se detiene (`assert`) |
| Completitud Landing → Bronze | Bronze | Los eventos que el watermark descartó van a cuarentena (WM-01); si falta alguno, se detiene |
| Reglas de calidad del diccionario (sección 5) | Silver, en las ocho tablas | Marca (`flag_…`) o cuarentena con `regla` y `motivo` |
| Sin pérdidas Bronze → Silver | Silver, en cada tabla | Se detiene |
| Grano y totales contra Silver; MapReduce de referencia en `org_daily_usage_by_service` | Gold, en cada mart | Se detiene y no se carga Cassandra |
| Streaming = batch nocturno | `cost_anomaly_mart` | Se detiene |
| Filas en Cassandra = filas en Gold | Serving, en las seis tablas | Se detiene |
| Consultas de Cassandra = cálculo en Spark | Serving, P1 a P5 y monitoreo | Se detiene |
| Reejecución sin duplicados | Pruebas | Se detiene |

Las reglas de calidad están en el [diccionario de datos](diccionario_datos.md#5-reglas-de-calidad); la lista completa de pruebas, en la sección 7.6 del notebook.

## 3. Metadatos

| Columna o archivo | Zona | Para qué sirve |
|---|---|---|
| `registro_llegadas_landing.csv` | Landing | Qué archivo llegó, cuándo y de qué tamaño |
| `fecha_carga` | Bronze (fuentes batch) | De qué carga de Landing salió cada fila |
| `ingest_ts`, `source_file` | Bronze y Silver | Cuándo se cargó y de qué archivo vino |
| `value_raw`, `unit_raw`, `credits_raw` | Silver y cuarentena | El valor original antes de convertir o completar |
| `silver_ts`, `flag_…` | Silver | Cuándo se procesó y qué reglas marcaron el registro |
| `regla`, `motivo`, `quarantine_ts` | Cuarentena | Por qué y cuándo se separó |
| `gold_ts`, `events`, `anomaly_events`, `csat_responses`, `invoices` | Gold | Cuándo se calculó y cuántos registros hay detrás de cada fila |
| `fx_applied`, `exchange_rate_to_usd` | Gold (revenue) | Qué tasa se usó y cuál traía la factura (D14) |
| `batch_id`, `updated_ts` | Gold y Cassandra (`cost_anomaly_mart`) | En qué micro-batch y cuándo se actualizó la fila |
| `registro_ejecucion.csv` | Todas | Por etapa: filas leídas, escritas, marcadas, en cuarentena, tamaño y ruta |
| `_checkpoints/` | Streaming | Qué archivos procesó cada una de las cuatro consultas de streaming |
| `config/pipeline.json` | Configuración | Con qué parámetros corrió el pipeline (watermark, umbral, tandas, keyspace) |

## 4. Linaje

Un número de Cassandra se puede seguir hasta el archivo original. Para los eventos (P1, P2, P5 y el monitoreo):

```
Cassandra  org_daily_usage_by_service (org_id, usage_date, service)
   ↑ misma clave
Gold       org_daily_usage_by_service · gold_ts, events
   ↑ suma de los eventos con ese org_id, event_date y service
Silver     usage_events · event_id, source_file, ingest_ts, silver_ts
   ↑ mismo event_id
Bronze     usage_events · source_file (archivo de Landing), ingest_ts
   ↑ source_file
Landing    usage_events_stream/<archivo>.jsonl · registro de llegadas
```

Para las fuentes batch (P3 y P4) el camino es el mismo, por la clave de cada tabla:

```
Cassandra  tickets_by_org_date (org_id, severity, ticket_date)
   ↑ misma clave
Gold       tickets_by_org_date · gold_ts, tickets
   ↑ conteo de los tickets con ese org_id, día y gravedad
Silver     support_tickets · ticket_id, source_file, ingest_ts, silver_ts
   ↑ mismo ticket_id
Bronze     support_tickets · fecha_carga, source_file
   ↑ fecha_carga
Landing    support_tickets/fecha_carga=2025-09-01/support_tickets.csv
```

Los registros que no llegaron a Gold están en la cuarentena con su clave, su archivo de origen y el motivo.

## 5. Acceso y seguridad

- **Credenciales:** el token de AstraDB va en los Secretos de Colab y el Secure Connect Bundle se sube en cada sesión. Ninguno está en el código, en `config/pipeline.json` ni en el repositorio.
- **Datos personales:** el email de `users` no pasa a Silver: se reemplaza por `email_hash` (SHA-256) y el original queda solo en Bronze (D23). Los recursos con la etiqueta `pii:true` se identifican en Silver (`has_pii`). Ninguna tabla de Gold ni de Cassandra tiene datos personales.
- **Acceso por área (entorno real):** cada área consulta solo sus tablas de Cassandra (FinOps, Soporte, Producto). El lake completo, y Bronze en particular, solo el equipo de datos.
- **Ley 25.326:** los datos personales se eliminan o anonimizan al cumplirse el plazo legal o a pedido del titular (D06).

## 6. Observabilidad

- **Registro de ejecución:** cada etapa anota filas leídas, escritas, marcadas y en cuarentena, tamaño y ruta (`registro_ejecucion.csv`).
- **Progreso de los streams:** por micro-batch, filas procesadas y avance del watermark (notebook 3.7).
- **Atraso del monitoreo:** tiempo de proceso de cada micro-batch de `cost_anomaly_mart` (notebook 6.9; entre 1 y 5 segundos).
- **Conteos por zona:** antes y después de reejecutar (`idempotencia_conteos.csv`).

Lo que falta: un aviso automático cuando algo se atrasa o falla. Hoy los controles detienen el notebook, pero nadie recibe una alerta (backlog).

## 7. Retención

Definida en D06: nada se elimina por antigüedad; Landing y Bronze 12 meses en acceso rápido, Silver 24, Gold todo el historial y la cuarentena 90 días en revisión. Es una regla de operación: en Colab el lake se regenera en cada corrida.
