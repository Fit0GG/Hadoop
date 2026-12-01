# Evaluación Final – Apache Kafka y Spark Structured Streaming

## Datos del estudiante

- **Estudiante:** Cristopher San Martín
- **Asignatura:** Big Data
- **Carrera:** Ingeniería en Informática
- **Institución:** INACAP

## Descripción del proyecto

El proyecto consiste en el monitoreo y análisis de la disponibilidad de bicicletas del sistema Bicing de Barcelona, utilizando datos obtenidos mediante la API CityBikes.

Se utiliza Apache Kafka para la publicación y recepción de registros, Apache Spark Structured Streaming para el procesamiento de datos y Google Looker Studio para la visualización de los indicadores.

## Instrucciones de ejecución

1. Iniciar el entorno Docker con los servicios de Kafka y Spark.
2. Ejecutar el programa `productor_citybikes.py` mediante Python 3 para consultar la API y publicar los registros en el tópico `bicing_cristopher_san_martin`.
3. Ejecutar el programa `procesamiento_spark.py` mediante `spark-submit`, utilizando el parámetro `--modo capturar` para recibir y almacenar los registros.
4. Ejecutar nuevamente el programa Spark con el parámetro `--modo analizar` para calcular los indicadores.
5. Verificar los resultados generados y transferir los datos a Google Sheets para su visualización en Looker Studio.

## Resultados obtenidos

| Indicador | Resultado |
|---|---:|
| Estaciones analizadas | 547 |
| Bicicletas disponibles | 4.297 |
| Espacios libres | 9.256 |
| Capacidad observada | 13.553 |
| Porcentaje de ocupación | 31,7052 % |

**Fecha del corte analítico:** 01/12/2026 – 19:04:12 UTC.

## Dashboard público

El dashboard presenta los indicadores de disponibilidad, porcentaje de ocupación, estaciones analizadas y espacios libres, además de un gráfico comparativo.

**Enlace público de Looker Studio:**

https://datastudio.google.com/reporting/0e0a8770-c509-4cc6-98ad-bd2deab1cd84

## Tecnologías utilizadas

- Python 3
- Docker
- AWS EC2
- Apache Kafka
- Apache Spark Structured Streaming
- CityBikes API
- Google Sheets
- Google Looker Studio

## Evidencias

Las capturas de pantalla del funcionamiento de Kafka y Spark se encuentran en la carpeta `evidencias`.

Los indicadores calculados se encuentran en el archivo `resultados/indicadores.json`.