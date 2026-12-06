# Analítica o Machine Learning

## Qué pregunta analítica tiene el caso

La necesidad analítica más clara del caso es la de FinOps: **detectar costos anómalos** (diseño, sección 1.3). Es lo que justifica el camino streaming y una de las tablas de referencia de la consigna (`cost_anomaly_mart`).

## Qué se implementó

Una capacidad analítica basada en reglas, no un modelo de ML (decisiones D17, D18 y D20):

- Se calcula el percentil 99 del costo de cada combinación de servicio y métrica con el histórico de Bronze (notebook, 4.3).
- Un evento es anomalía si cuesta más de 2 veces ese percentil (pico) o si su costo es menor a −0,01 USD (negativo). Cada evento de Silver lleva `is_cost_anomaly` (4.4).
- `cost_anomaly_mart` se arma **en streaming**: a medida que llegan los eventos, suma por cliente, día y servicio, y carga en Cassandra las filas con anomalías (6.8). Cada fila trae un `anomaly_score`: el costo del evento más caro dividido el umbral de su servicio y métrica. Más de 1 quiere decir que lo superó.
- FinOps consulta las anomalías de un día en todos los clientes leyendo una sola partición de Cassandra (6.10).

## Métricas

Con la corrida de la entrega final:

| Métrica | Valor |
|---|---|
| Eventos marcados como anomalía | 360 de 43.134 (0,8 %): 150 picos y 210 costos negativos |
| Costo de los picos | 10.982 USD, el 7,5 % del costo total (147.203 USD) |
| Costo de los negativos | −917 USD |
| Clientes con al menos una anomalía | 75 de 80 |
| Días con anomalías | 59 de 60; entre 2 y 13 por día (promedio 6) |
| Servicio con más anomalías | `compute`: 105 eventos y 5.285 USD |
| Combinaciones cliente · día · servicio con anomalías | 352 (las que ve el monitoreo) |
| Separación de los picos | Entre 1,5 y 3 veces el p99, la cantidad de eventos marcados casi no cambia (de 151 a 138): cuestan entre 10 y 20 veces lo normal de su grupo |
| Streaming = batch nocturno | 0 diferencias en 11.050 filas (notebook 6.9) |
| Tiempo de proceso | Entre 1 y 5 segundos por micro-batch; el atraso de detección en producción sería el intervalo de la fuente (10 minutos) más ese tiempo |

## Limitaciones

- **Umbral global por servicio y métrica.** La regla compara cada evento con lo normal de todos los clientes juntos, no con lo normal de ese cliente.
- **Sin etiqueta.** El dataset no dice qué evento es realmente una anomalía, así que no se puede medir la precisión de la regla (cuántas marca de más o de menos).
- **Umbrales calculados con todo el histórico.** En la muestra, el percentil 99 incluye los mismos eventos que después se evalúan. En producción se calcularía con el histórico anterior y se recalcularía cada tanto (backlog).
- **El score mide solo los picos.** Un costo negativo es anomalía por la otra condición, y su `anomaly_score` es bajo (por ejemplo, 0,11). Para leer el monitoreo hay que mirar también `anomaly_cost_usd`.

## Por qué no un modelo de ML

La Planificación dice que no hay que forzar ML cuando una regla responde mejor al problema. En la muestra:

- No hay una etiqueta que diga qué evento es realmente una anomalía, así que no se puede entrenar un modelo supervisado ni medir su precisión.
- Las anomalías están muy separadas del comportamiento normal: un umbral por servicio y métrica las encuentra sin ambigüedad.
- La regla corre igual en batch y en streaming, y es fácil de explicar a FinOps: "este evento costó tantas veces lo normal".

## Qué aportaría un modelo

Un modelo de detección de anomalías no predice un resultado: aprende qué es lo normal y marca lo que se aparta, sin que nadie le diga de antemano qué es anómalo. Lo que agregaría es el **contexto de cada cliente**.

Ejemplo: un cliente que siempre gasta 2 USD por día en `compute` y un día gasta 25 no supera el umbral global de `compute / requests` (28,7 USD), así que la regla no lo marca. Para ese cliente, sin embargo, es 12 veces lo habitual.

Para ver si eso pasa en los datos, se comparó el costo diario de cada cliente y servicio con su propia mediana:

| Días con costo mayor a… | Días | Sin anomalía marcada por la regla |
|---|---:|---:|
| 5 veces lo habitual del cliente | 76 | 0 |
| 3 veces lo habitual del cliente | 125 | 38 |

Todo lo que se aparta mucho de lo habitual de cada cliente ya lo detecta la regla. Los 38 días que no marca están entre 3 y 3,5 veces lo habitual; con pocos eventos por día y servicio, eso puede ser variación normal, y sin una etiqueta no hay forma de saber si son anomalías. Por eso un modelo hoy no agregaría casos que se puedan defender.

Si se quisiera probar, hay dos formas:
- **Pronóstico:** predecir cuánto debería gastar cada cliente por día según su historia; si el gasto real se aleja mucho del pronóstico, es anomalía.
- **Agrupamiento (clustering):** agrupar clientes o días con comportamiento parecido; lo que no encaja en ningún grupo es lo raro.

## Próximos pasos

1. Recalcular los umbrales cada mes con el histórico anterior.
2. Aviso automático cuando aparece una anomalía o cuando el monitoreo se atrasa más de 10 minutos.
3. Si FinOps empieza a confirmar o descartar las anomalías que ve, esa respuesta es la etiqueta que falta: con ella se puede medir la regla y probar un modelo por cliente.
