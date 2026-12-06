# Decisiones

Registro de las decisiones del proyecto. Cada una tiene estado, contexto, decisión y consecuencias (formato de registros de decisiones de Michael Nygard). Las de la primera entrega tienen el detalle en el [documento de diseño](docs/documento_diseno_v1.md); las de la segunda entrega y la final están explicadas en el paso del [notebook](notebooks/03_pipeline.ipynb) donde se aplican. Si una decisión cambia, no se borra: se marca como reemplazada y se agrega la nueva.

---

## D01 · Patrón Lambda

- **Estado:** aceptada
- **Contexto:** los eventos de uso llegan todo el tiempo y FinOps necesita ver anomalías de costo en minutos. Maestros y facturación llegan por lotes.
- **Decisión:** camino batch para maestros, facturación y tickets; camino streaming para los eventos. Se unen en Silver.
- **Consecuencias:** hay dos caminos para construir y mantener, y el gasto del día puede no coincidir entre ambos (vale el del proceso nocturno). Descartados: batch, Kappa e híbrido. Diseño, sección 5.
- **Implementación (2da entrega):** eventos en streaming de Landing a Bronze y de Bronze a Silver; maestros en batch; Gold diario en batch leyendo Silver. Notebook, secciones 3 a 5.
- **Implementación (final):** el camino streaming llega hasta Cassandra con `cost_anomaly_mart` (D20). El mismo cálculo hecho en streaming y en batch da igual fila por fila (notebook, 6.9), así que el riesgo de que los dos caminos den números distintos quedó controlado.

## D02 · Streaming hasta Gold solo para anomalías de costo

- **Estado:** aceptada
- **Contexto:** las consultas P1 a P5 piden datos por día o por mes.
- **Decisión:** `cost_anomaly_mart` se actualiza cada pocos minutos. Las otras cuatro tablas de Gold se calculan en un proceso nocturno y quedan disponibles antes de las 6:00.
- **Consecuencias:** el streaming tiene un consumidor concreto (monitoreo de FinOps). Extenderlo a P1 y P2 queda abierto (D12). Diseño, secciones 1.4 y 8.
- **Implementación (2da entrega):** `org_daily_usage_by_service` se construye en batch. `cost_anomaly_mart` queda para la entrega final (backlog).
- **Implementación (final):** `cost_anomaly_mart` en streaming (notebook 6.8). Las otras cuatro tablas de Gold (`org_daily_usage_by_service`, `tickets_by_org_date`, `revenue_by_org_month`, `genai_tokens_by_org_date`) en batch (sección 5).

## D03 · Ingesta diaria de la facturación

- **Estado:** aceptada
- **Contexto:** con muchos clientes, cada día cierra algún ciclo de facturación.
- **Decisión:** la facturación llega todos los días con las facturas de los ciclos cerrados. Se particiona por mes.
- **Consecuencias:** supuesto: en la muestra todos cierran a fin de mes calendario. Si hay ciclos distintos, cambia el grano de revenue (D14).

## D04 · Data Lake en cuatro zonas, Parquet desde Bronze

- **Estado:** aceptada
- **Contexto:** la consigna pide Landing, Bronze, Silver y Gold.
- **Decisión:** Landing guarda los originales sin tocar; desde Bronze todo en Parquet. Cada zona tiene su regla para pasar a la siguiente.
- **Consecuencias:** se puede reprocesar desde Landing ante cualquier error. Diseño, sección 7.

## D05 · Partición por fecha solo en tablas de hechos

- **Estado:** aceptada
- **Contexto:** particionar tablas chicas genera muchos archivos pequeños.
- **Decisión:** eventos por día, tickets y marketing por fecha, facturación y NPS por mes. Clientes, usuarios y recursos sin partición.
- **Consecuencias:** el criterio se pensó para el volumen de producción, no para la muestra. Diseño, sección 7.3.
- **Implementación (2da entrega):** `usage_events` (Bronze y Silver) por `event_date`, `billing_monthly` por `billing_month`, Gold por `usage_date`. Maestros sin partición.
- **Implementación (final):** `support_tickets` por `ticket_date` y `marketing_touches` por `touch_date` (día), `nps_surveys` por `survey_month`. En la muestra esto deja muchos archivos chicos (tickets: 115 carpetas de un archivo cada una); compactarlos queda en el backlog.

## D06 · Retención

- **Estado:** aceptada
- **Contexto:** las áreas necesitan información histórica y Landing es la única copia original.
- **Decisión:** nada se elimina por antigüedad. Landing y Bronze quedan 12 meses en acceso rápido y Silver 24; después pasan a almacenamiento de archivo. Gold conserva todo el historial. La cuarentena se revisa durante 90 días y después se archiva con su motivo.
- **Consecuencias:** el histórico siempre está disponible, aunque lo archivado es más lento de consultar. Excepción: los datos personales se eliminan o anonimizan al cumplirse el plazo legal o a pedido del titular. Diseño, sección 7.5.
- **Implementación (2da entrega):** es una regla de operación; no aplica en Colab, donde el lake se regenera en cada corrida.

## D07 · Nada se borra: se marca o va a cuarentena

- **Estado:** aceptada
- **Contexto:** la exploración encontró errores en casi todas las fuentes.
- **Decisión:** los registros con problemas se marcan y siguen; solo van a cuarentena los que no se pueden usar (por ejemplo, eventos sin `value` ni `unit`).
- **Consecuencias:** las áreas saben cuántos datos tenían problemas. Reglas en el diccionario, sección 5.
- **Implementación (2da entrega):** columnas `flag_…` en Silver y carpeta `silver/quarantine/` con `regla`, `motivo` y `quarantine_ts`. Solo se corrige lo que tiene una corrección segura (la unidad que falta, EV-03).
- **Implementación (final):** las ocho tablas de Silver tienen su cuarentena y su control Bronze = Silver + cuarentena. Se completa solo lo que tiene un valor seguro: la unidad (EV-03) y los créditos vacíos en 0 (BI-02).

## D08 · Fechas fuera de orden entre tablas: marcar, no descartar

- **Estado:** aceptada
- **Contexto:** hay inconsistencias en casi todos los cruces con el alta del cliente y la creación de recursos (hasta 31 % de los casos).
- **Decisión:** se marcan en Silver y no se usan para descartar registros.
- **Consecuencias:** los análisis por fecha deben tener en cuenta la marca. Diccionario, sección 4.
- **Implementación (2da entrega):** `flag_before_resource` en los eventos de Silver.
- **Implementación (final):** `flag_before_signup` en tickets, facturación, usuarios y NPS; `flag_login_before_created` en usuarios. Los contactos de marketing anteriores al alta no se marcan (marketing contacta prospects).

## D09 · Sin SCD

- **Estado:** aceptada
- **Contexto:** los maestros llegan como foto completa, sin historial de cambios.
- **Decisión:** no se guarda historial de cambios de los maestros.
- **Consecuencias:** si un cliente cambia de plan, se ve solo el plan actual.

## D10 · Nombres de tablas en inglés

- **Estado:** aceptada
- **Contexto:** las columnas del dataset y las tablas de referencia de la consigna están en inglés.
- **Decisión:** tablas en inglés con los nombres de la consigna; documentación en castellano.
- **Consecuencias:** no hace falta una tabla de equivalencias.

## D11 · Corte del día de los eventos

- **Estado:** aceptada (antes propuesta)
- **Contexto:** los eventos vienen en hora UTC.
- **Decisión:** el día se corta en UTC. La sesión de Spark trabaja en UTC (`spark.sql.session.timeZone`).
- **Consecuencias:** un evento de las 01:00 UTC es del mismo día aunque en Argentina sean las 22:00 del día anterior. Si el negocio pide hora local, se cambia en un solo lugar.

## D13 · Facturas con subtotal negativo

- **Estado:** aceptada (antes propuesta)
- **Contexto:** 13 facturas tienen subtotal negativo e impuesto positivo. Lo más probable es un error de signo.
- **Decisión:** se marcan (`flag_subtotal_sign`, regla BI-01) y no se corrige el signo. Entran en el revenue tal como llegan.
- **Consecuencias:** no se inventa un dato. FinOps, dueño del dato, ve las facturas marcadas (`flagged_sign` en Gold) y pide la corrección en el origen. Notebook, 4.9.

## D14 · Moneda de la facturación

- **Estado:** aceptada (antes propuesta). Supuesto, sin respuesta del docente.
- **Contexto:** no se sabe si los montos están en la moneda de la factura o ya en USD. El subtotal mediano de las facturas en ARS (816) es del mismo tamaño que el de las facturas en USD (658): si estuvieran en pesos, una factura en ARS valdría alrededor de 1 USD.
- **Decisión:** los montos ya vienen en USD. La tasa aplicada es 1 (`fx_applied`) y la tasa de la factura (`exchange_rate_to_usd`) se conserva como dato informado. Las facturas en USD con tasa distinta de 1 se marcan (BI-03; son las 160). Todos los ciclos cierran a fin de mes calendario (D03).
- **Consecuencias:** P4 se responde en USD sin conversión. Si el negocio confirma que los montos están en la moneda de la factura, se cambia `fx_applied` en un solo lugar. Notebook, 4.9 y 5.5.

## D15 · Simular la llegada de los eventos

- **Estado:** aceptada
- **Contexto:** el dataset no informa cuándo llegó cada archivo y los eventos están mezclados al azar entre los 120 archivos: cada archivo trae eventos de todo el período. Si el número del archivo fuera el orden de llegada, el watermark tendría que tolerar 60 días para no perder datos (medido en el notebook, sección 1.2).
- **Decisión:** una sección del notebook, **fuera del pipeline**, hace de sistema de origen: reenvía los eventos a Landing en archivos cada 10 minutos, en el orden en que habrían llegado (la mayoría a los pocos minutos de ocurrir, algunos con horas de atraso y unos pocos con días). Los CSV se copian a `landing/<tabla>/fecha_carga=2025-09-01/`. No se modifica ningún registro y el dataset provisto queda intacto. La regla usa una semilla fija.
- **Consecuencias:** el streaming se comporta como en un entorno real y se pueden mostrar los datos tardíos. En producción esta sección no existe. Notebook, sección 1.

## D16 · Watermark de 1 día

- **Estado:** aceptada
- **Contexto:** el watermark compara la fecha de cada evento con la más nueva que ya vio Spark; lo que queda más atrás que la tolerancia se descarta del stream. También define cuánto tiempo recuerda Spark los `event_id` para deduplicar.
- **Decisión:** tolerancia de 1 día, con deduplicación por `event_id` dentro del watermark (`dropDuplicatesWithinWatermark`). Los eventos que el watermark descarta no se pierden: un control de completitud los detecta y los manda a cuarentena con la regla WM-01.
- **Consecuencias:** entran los atrasos de horas; los de varios días van a cuarentena para revisión. Notebook, secciones 3.6 a 3.8.

## D17 · Umbrales de anomalía de costo

- **Estado:** aceptada
- **Contexto:** el costo normal depende mucho del servicio y de la métrica (un evento de `requests` de `genai` cuesta unos 14 USD; uno de `cpu_hours` de `networking`, 0,02). Un umbral único no sirve.
- **Decisión:** un evento es anomalía de costo (regla EV-05) si cuesta menos de −0,01 USD o si supera **2 veces el percentil 99** de su servicio y métrica. Los umbrales se calculan con el histórico de Bronze y se guardan en `silver/ref_cost_thresholds`.
- **Consecuencias:** por encima de 1,5 veces el p99 casi no cambia la cantidad de eventos marcados: los picos forman un grupo aparte, de 10 a 20 veces el costo normal. En producción los umbrales se recalcularían cada tanto (por ejemplo, una vez por mes). Notebook, sección 4.3.

## D18 · Las anomalías se suman al costo diario

- **Estado:** aceptada
- **Contexto:** hay que decidir si el costo diario de Gold incluye los eventos marcados como anomalía.
- **Decisión:** se incluyen en `daily_cost_usd`, porque el costo existió. Al lado se informa `anomaly_events` y `anomaly_cost_usd` para poder separarlos.
- **Consecuencias:** FinOps ve el gasto completo y sabe qué parte es anómala. Notebook, sección 5.

## D19 · Claves de Cassandra

- **Estado:** aceptada
- **Contexto:** modelo query-first: una tabla por consulta y cada consulta tiene que leer una sola partición (clase 14).
- **Decisión:** dos tablas, ambas con `org_id` como clave de partición:
  - `org_daily_usage_by_service` (P1): clustering `usage_date DESC, service`.
  - `org_top_services_14d` (P2): clustering `rank`. El ranking lo calcula Spark, porque Cassandra no agrupa ni ordena por una suma.
- **Consecuencias:** un cliente suma unas 2.200 filas por año en P1: particiones chicas y parejas. Si crece mucho, se agrega el mes a la clave de partición. La carga es un upsert: recargar no duplica. Notebook, sección 6; CQL en [`cql/serving.cql`](cql/serving.cql).
- **Implementación (final):** tres tablas más, también con `org_id` como clave de partición:
  - `tickets_by_org_date` (P3): clustering `severity, ticket_date DESC`. La gravedad va antes que la fecha para poder pedir "los críticos desde tal día" (igualdad y rango) sin `ALLOW FILTERING`.
  - `revenue_by_org_month` (P4): clustering `billing_month DESC`.
  - `genai_tokens_by_org_date` (P5): clustering `usage_date DESC`.

## D20 · `cost_anomaly_mart` en streaming

- **Estado:** aceptada
- **Contexto:** es el consumidor del camino streaming (D02): FinOps necesita ver las anomalías en minutos. La pregunta es "qué anomalías hubo hoy en todos los clientes", no "qué le pasó a este cliente".
- **Decisión:** agregación en streaming por cliente, día y servicio, con el watermark de D16, modo `update` y `foreachBatch` (clase 12). Cada micro-batch agrega las filas cambiadas a Gold y carga en Cassandra las que tienen anomalías. En Cassandra la partición es el día: `PRIMARY KEY ((usage_date), org_id, service)`.
- **Consecuencias:** la consulta de monitoreo lee una sola partición, de 480 filas como máximo (80 clientes por 6 servicios). Cada micro-batch tarda unos segundos, así que el atraso de detección en producción es el intervalo de la fuente (10 minutos) más ese tiempo. Con muchos más clientes, todo lo del día cae en una sola partición (partición caliente): se partiría el día, por ejemplo `((usage_date, region), org_id, service)`. Notebook, 6.8 a 6.10.

## D21 · SLA de soporte tal como llega

- **Estado:** aceptada
- **Contexto:** el dataset no trae plazos de SLA por gravedad y `sla_breached` no se relaciona con el tiempo de resolución (diccionario 3.5).
- **Decisión:** la tasa de SLA breach se calcula con `sla_breached` tal como llega, sin recalcularlo.
- **Consecuencias:** P3 informa lo que dice el origen. Llama la atención que solo 2 de los 56 tickets críticos incumplieron el SLA; se informa como limitación del dato. Notebook, 4.8 y 5.4.

## D22 · Tokens GenAI solo desde la versión 2

- **Estado:** aceptada
- **Contexto:** en la versión 1 de los eventos (hasta el 17/07/2025) los tokens no se medían. En Silver figuran como 0.
- **Decisión:** `genai_tokens_by_org_date` toma solo eventos `genai` de la versión 2.
- **Consecuencias:** P5 empieza el 18/07/2025. No aparecen días con "0 tokens" que en realidad no se midieron ("cuando existan", consigna 7.4). Notebook, 5.6.

## D23 · Email de usuarios anonimizado en Silver

- **Estado:** aceptada
- **Contexto:** el email de `users` es un dato personal (Ley 25.326).
- **Decisión:** el email no pasa a Silver; se reemplaza por `email_hash` (SHA-256). El original queda solo en Bronze, de acceso restringido al equipo de datos.
- **Consecuencias:** se puede unir o contar por usuario sin exponer la dirección. Ninguna tabla de Gold ni de Cassandra tiene datos personales. Notebook, 4.10.

---

## Abiertas

## D12 · Streaming para P1 y P2

- **Estado:** propuesta
- **Opciones:** mantener la actualización nocturna o actualizar `org_daily_usage_by_service` cada pocos minutos si el negocio lo pide. `cost_anomaly_mart` ya calcula en streaming el costo del día por cliente y servicio (el mismo grano que P1), así que el cambio sería cargar también esas filas en la tabla de P1.
