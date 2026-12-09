# Cloud Provider Analytics

Proyecto integrador de Minería de Datos II · ISTEA · 2C 2026

**Integrantes:** Alberto Hernán Avalos y Pedro Alves

Pipeline de datos para un proveedor de nube. Recibe los datos de clientes, uso, facturación, soporte, marketing y encuestas, los limpia y los deja listos para tres áreas: FinOps, Soporte y Producto. Usa una arquitectura Lambda (batch para maestros y facturación, streaming para los eventos de uso), un Data Lake por zonas (Landing, Bronze, Silver y Gold) procesado con Spark, y Cassandra (AstraDB) para las consultas.

**Estado:** entrega final. El pipeline corre de punta a punta para las ocho fuentes, con el camino batch y el camino streaming: Landing → Bronze → Silver → Gold → Cassandra, con las cinco consultas de la consigna (P1 a P5) y el monitoreo de anomalías de costo en streaming. Lo que queda como mejora está en el [backlog](BACKLOG.md).

**Presentación ejecutiva:** [`docs/presentacion_ejecutiva.pdf`](docs/presentacion_ejecutiva.pdf) · El video de la defensa se entregó por mail a la cátedra.

---

## Qué revisar y dónde

| | Qué es | Dónde está |
|:-:|---|---|
| 1 | **Pipeline**<br>Notebook con todas las zonas, las reglas de calidad, la cuarentena, Gold, Cassandra, el camino streaming de anomalías, las pruebas de idempotencia y las evidencias. Está guardado con los resultados a la vista | [`notebooks/03_pipeline.ipynb`](notebooks/03_pipeline.ipynb) |
| 2 | **Arquitectura final**<br>Recorrido por zona, trazabilidad de cada consulta desde la fuente, qué cambió respecto del diseño y limitaciones | [`docs/arquitectura_final.md`](docs/arquitectura_final.md) |
| 3 | **Diagrama de arquitectura v3**<br>Tal como está implementado. También está el original editable en draw.io | [`docs/diagramas/arquitectura_v3_vertical.png`](docs/diagramas/arquitectura_v3_vertical.png)<br>[`docs/diagramas/arquitectura_v3_vertical.drawio`](docs/diagramas/arquitectura_v3_vertical.drawio) |
| 4 | **Registro de decisiones**<br>Incluye las de la entrega final: facturación (D13, D14), `cost_anomaly_mart` en streaming (D20), SLA (D21), tokens GenAI (D22) y email anonimizado (D23) | [`DECISIONS.md`](DECISIONS.md) |
| 5 | **Diccionario de datos**<br>Fuentes, problemas y tratamiento, reglas de calidad y tablas de Gold y Cassandra | [`docs/diccionario_datos.md`](docs/diccionario_datos.md) |
| 6 | **Scripts CQL**<br>Las seis tablas de Cassandra y sus consultas | [`cql/serving.cql`](cql/serving.cql) |
| 7 | **Evidencias**<br>Registro de ejecución, inventario del lake, muestras de cuarentena, conteos de idempotencia, control del streaming, resultados de las cinco consultas y del monitoreo, y capturas de la CQL Console | [`evidence/`](evidence/) |
| 8 | **Gobierno**<br>Responsables, controles, metadatos, linaje, acceso y observabilidad | [`docs/gobierno.md`](docs/gobierno.md) |
| 9 | **Analítica o ML**<br>La regla de anomalías, sus métricas y limitaciones, y por qué no un modelo | [`docs/analitica_ml.md`](docs/analitica_ml.md) |
| 10 | **Configuración**<br>Parámetros del pipeline, sin credenciales | [`config/pipeline.json`](config/pipeline.json) |
| 11 | **Backlog**<br>Lo hecho para el final, lo deseable y lo que está fuera de alcance | [`BACKLOG.md`](BACKLOG.md) |
| 12 | **Primera entrega**<br>Documento de diseño y exploración | [`docs/documento_diseno_v1.md`](docs/documento_diseno_v1.md) y [`notebooks/`](notebooks/) |

---

## Quickstart

### Requisitos

- Una cuenta de Google (para Colab).
- Una base en AstraDB con un keyspace `cloud_analytics`, un token (rol Database Administrator) y su Secure Connect Bundle (`.zip`). Solo hacen falta para la sección 6 (Cassandra); sin ellos el resto del notebook corre igual.

Versiones con las que se probó: Python 3.13, PySpark 4.0.5, cassandra-driver 3.29 o superior (las instala el notebook), Cassandra 4.0 (AstraDB). Colab con 2 núcleos.

### Configuración

1. Abrir [`notebooks/03_pipeline.ipynb`](notebooks/03_pipeline.ipynb) en Colab (Archivo → Abrir notebook → GitHub).
2. Cargar el token: ícono de la llave a la izquierda → Agregar nuevo secreto → nombre `ASTRA_TOKEN`, valor `AstraCS:…` → activar "Acceso del notebook".
3. Subir el Secure Connect Bundle **antes de ejecutar**: ícono de la carpeta a la izquierda → arrastrar el `.zip` a `/content`. Si no está, el notebook lo pide en la sección 6, pero esa ventana a veces deja la ejecución en espera. No se descomprime y **no se sube al repositorio**.
4. Revisar en Astra que la base esté *Active*. Las bases gratuitas se duermen después de unos días sin uso: si dice *Hibernated*, tocar *Resume* y esperar.
5. Parámetros (opcional): watermark, factor del umbral de anomalías, archivos por tanda, keyspace y otros están en [`config/pipeline.json`](config/pipeline.json). Para cambiar uno se edita ese archivo, no el notebook. Si se cambia el keyspace, hay que cambiarlo también en el CQL de las tablas.

### Ejecución

Entorno de ejecución → **Ejecutar todo**. Tarda unos 5 minutos.

El notebook:
1. Clona este repositorio (los datos provistos están en `datalake/landing/`) y lee `config/pipeline.json`.
2. Simula la llegada de los archivos a Landing (sección 1, fuera del pipeline; ver D15).
3. Construye Bronze y Silver para las ocho fuentes y los cuatro marts batch de Gold en `/content/lake/` (Parquet).
4. Carga Gold en Cassandra y corre las consultas P1 a P5.
5. Arma `cost_anomaly_mart` en streaming, lo carga en Cassandra y corre la consulta de monitoreo.
6. Prueba la idempotencia y guarda las evidencias en `evidence/`; al final descarga un `evidence.zip`.

### Pruebas

Los controles corren solos en cada ejecución (`assert`): si alguno falla, el notebook se detiene en esa celda con el motivo. La lista completa está en la sección 7.6 del notebook: completitud, sin duplicados, sin pérdidas en cada tabla, grano y totales de cada mart, MapReduce de referencia, streaming = batch, Cassandra = Gold, consultas = Spark y reejecución sin duplicados (31 tablas del lake y de Cassandra contadas antes y después).

### Limpieza y reinicio

- **Data Lake:** se borra y se regenera al principio de cada corrida (celda 0.2). Los datos provistos del repositorio no se tocan.
- **Streaming:** los checkpoints viven dentro del lake (`/content/lake/_checkpoints/`), así que también se borran al empezar. Si se corre una celda de streaming dos veces en la misma sesión, la segunda no lee nada (es lo esperado).
- **Cassandra:** las tablas se crean con `IF NOT EXISTS` y la carga es un upsert, así que volver a correr no duplica. Para empezar de cero, en la CQL Console de Astra:
  ```sql
  TRUNCATE cloud_analytics.org_daily_usage_by_service;
  TRUNCATE cloud_analytics.org_top_services_14d;
  TRUNCATE cloud_analytics.tickets_by_org_date;
  TRUNCATE cloud_analytics.revenue_by_org_month;
  TRUNCATE cloud_analytics.genai_tokens_by_org_date;
  TRUNCATE cloud_analytics.cost_anomaly_mart;
  ```

### Problemas comunes

| Error | Causa | Solución |
|---|---|---|
| `SecretNotFoundError: ASTRA_TOKEN` | Falta el secreto en Colab | Cargarlo (paso 2 de Configuración) |
| "Sin conexión a Cassandra; se saltea la sección 6" | Falta el token, el zip o la conexión | Revisar los pasos 2 y 3; el resto del notebook no se afecta |
| `HTTP Error 401: Unauthorized` / `Unable to connect to the metadata service` | La base de Astra está dormida (*Hibernated*) | *Resume* en el portal de Astra, esperar *Active* y volver a correr desde 6.2 |
| La celda 6.2 queda esperando | La ventana para subir el zip no respondió | Interrumpir, subir el zip por el panel de archivos y volver a correr desde 6.2 |
| `Improper USE command` en la CQL Console | Se usó el nombre de la base en vez del keyspace, o faltó el `;` | No hace falta `USE`: las consultas ya nombran las tablas como `cloud_analytics.tabla` |
| `FILE_NOT_EXIST` al volver a correr una celda suelta | Una tabla se reescribió y un DataFrame viejo apuntaba a los archivos anteriores | Volver a correr desde la celda que lee esa tabla, o Ejecutar todo |

---

## Estructura del repositorio

```
proyecto-cloud-analytics/
├── README.md                          este archivo
├── DECISIONS.md                       registro de decisiones
├── BACKLOG.md                         hecho, deseable y fuera de alcance
├── config/
│   └── pipeline.json                  parámetros del pipeline (sin credenciales)
├── cql/
│   └── serving.cql                    tablas y consultas de Cassandra
├── datalake/
│   ├── README_dataset.txt             descripción del dataset (profesor)
│   └── landing/                       datos provistos del caso
├── docs/
│   ├── documento_diseno_v1.md         documento de diseño (primera entrega)
│   ├── arquitectura_final.md          arquitectura implementada y trazabilidad
│   ├── diccionario_datos.md           diccionario de datos, reglas de calidad y tablas finales
│   ├── gobierno.md                    gobierno de datos
│   ├── analitica_ml.md                analítica: regla de anomalías, métricas y limitaciones
│   └── diagramas/                     arquitectura v1, v2 y v3, MapReduce
├── evidence/                          evidencias de ejecución
└── notebooks/
    ├── 01_exploracion_csv.ipynb       exploración de los 7 CSV
    ├── 02_exploracion_json.ipynb      exploración de los eventos JSONL
    └── 03_pipeline.ipynb              pipeline completo (entrega final)
```

## Datos

Dataset sintético provisto por el profesor, en `datalake/landing/`: 7 archivos CSV y la carpeta `usage_events_stream/` con 120 archivos JSONL. Los archivos originales no se modifican.

## Uso de IA

Usamos IA como apoyo para entender algunos conceptos que no vimos en clase, consolidar el diccionario de datos con los hallazgos, documentar las decisiones, generar las imágenes de vista general y MapReduce, y corregir la redacción. También para estimar roles, esfuerzo y recursos, porque no teníamos experiencia en dimensionar un proyecto de este tipo. En la segunda entrega y en la final, además, para escribir y depurar el código del pipeline a partir de las decisiones de diseño, y para actualizar la documentación; cada paso lo revisamos y lo corrimos nosotros, y las decisiones las tomamos nosotros. La exploración de los datos, el análisis de los resultados, las decisiones de diseño y los diagramas de arquitectura los hicimos nosotros.

## Convenciones

- Un notebook por integrante y por tema, para no editar el mismo archivo a la vez.
- Nombres de tablas en inglés; documentación en castellano.
- Ningún secreto en el repositorio: el token va en los Secretos de Colab y el Secure Connect Bundle se sube en cada sesión. Los parámetros, en `config/pipeline.json`.
