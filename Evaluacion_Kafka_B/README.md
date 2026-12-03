# Evaluacion Kafka - Forma B

## Estudiante
Luis Pinilla
Ingenieria en Informatica - INACAP

## Descripcion
Procesamiento Near Real-Time de las estaciones
Bicing de Barcelona mediante Apache Kafka y Spark.

## Fuente de datos
https://api.citybik.es/gbfs/2/bicing/station_status.json

## Configuracion Kafka
- Topico: bicing_abastecimiento_Cottonssj
- Particiones: 3
- Replicacion: 1
- Clave: station_id
- Intervalo de consulta: 30 segundos

## Tecnologias
- AWS EC2
- Docker
- Hadoop
- Kafka 4.3.1-L0
- Spark 2.4.0
- Python
- Google Sheets
- Looker Studio

## Ejecucion del productor

    pip install requests kafka-python
    python -u productor_citybikes.py

## Preparacion de Spark

    curl -fL https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/2.8.2/kafka-clients-2.8.2.jar -o /tmp/kafka-clients-2.8.2.jar

    docker cp /tmp/kafka-clients-2.8.2.jar spark-master:/tmp/kafka-clients-2.8.2.jar

    docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

El hostname anunciado por Kafka debe resolver
correctamente desde AWS y el contenedor Spark.

## Structured Streaming

    docker exec -it spark-master \
    /spark/bin/spark-submit \
    --master 'local[2]' \
    --conf spark.sql.parquet.compression.codec=uncompressed \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
    --exclude-packages org.apache.kafka:kafka-clients \
    --jars /tmp/kafka-clients-2.8.2.jar \
    /tmp/procesamiento_spark.py streaming

## Calculo de indicadores

    docker exec -it spark-master \
    /spark/bin/spark-submit \
    --master 'local[2]' \
    --conf spark.sql.parquet.compression.codec=uncompressed \
    /tmp/procesamiento_spark.py indicadores

El procesamiento utiliza un esquema explicito,
checkpoint propio y almacenamiento Parquet sin
compresion.

Se conserva la observacion mas reciente por
estacion utilizando last_reported. Los empates
se resuelven mediante particion y offset.

## Resultados

| Indicador | Resultado |
|---|---:|
| Total de estaciones | 547 |
| Estaciones sin bicicletas | 69 |
| Estaciones con bicicletas | 478 |
| Porcentaje sin bicicletas | 12.61% |

Fecha del calculo: 2026-12-03 19:02:42 UTC

## Dashboard Looker Studio

https://datastudio.google.com/reporting/3d196335-858b-4643-9793-bb673161ac47

## Archivos y evidencias

- productor_citybikes.py
- procesamiento_spark.py
- resultados/indicadores.json
- evidencias/kafka.png
- evidencias/spark.png
