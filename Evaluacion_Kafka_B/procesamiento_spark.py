import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql.window import Window

MODO = sys.argv[1]

TOPICO = "bicing_abastecimiento_Cottonssj"
BROKER = "172.27.1.16:9092"

BASE = "file:///tmp/bicing_Cottonssj"
DATOS = BASE + "/observaciones"
CHECKPOINT = BASE + "/checkpoint"
RESULTADOS = BASE + "/resultado_json"

spark = SparkSession.builder \
    .appName("BicingCottonssj") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

if MODO == "streaming":

    entrada = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BROKER) \
        .option("subscribe", TOPICO) \
        .option("startingOffsets", "earliest") \
        .load()

    datos = entrada.select(
        F.from_json(
            F.col("value").cast("string"),
            esquema
        ).alias("registro"),
        F.col("partition").alias("particion"),
        F.col("offset").alias("offset")
    ).select(
        "registro.*",
        "particion",
        "offset"
    )

    datos = datos.filter(
        F.col("station_id").isNotNull() &
        F.col("last_reported").isNotNull() &
        (F.col("num_bikes_available") >= 0)
    )

    consulta = datos.writeStream \
        .format("parquet") \
        .option("compression", "uncompressed") \
        .outputMode("append") \
        .option("path", DATOS) \
        .option("checkpointLocation", CHECKPOINT) \
        .trigger(processingTime="10 seconds") \
        .start()

    print("STRUCTURED STREAMING INICIADO")
    print("Topico:", TOPICO)
    print("Checkpoint:", CHECKPOINT)

    ultimo_batch = None

    try:
        while consulta.isActive:

            progreso = consulta.lastProgress

            if progreso:
                batch = progreso.get("batchId")

                if batch != ultimo_batch:

                    print("Batch:", batch)
                    print("Eventos:", progreso.get("numInputRows"))
                    print("Fecha:", progreso.get("timestamp"))

                    sys.stdout.flush()
                    ultimo_batch = batch

            time.sleep(3)

        consulta.awaitTermination()

    except KeyboardInterrupt:
        consulta.stop()
        print("STREAMING FINALIZADO")

elif MODO == "indicadores":

    print("CALCULO ANALITICO BICING")

    datos = spark.read.parquet(DATOS)

    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("particion").desc(),
        F.col("offset").desc()
    )

    ultimas = datos.withColumn(
        "fila",
        F.row_number().over(ventana)
    ).filter(
        F.col("fila") == 1
    )

    indicadores = ultimas.agg(
        F.count("*").alias("total_estaciones"),

        F.count(
            F.when(
                F.col("num_bikes_available") == 0, 1
            )
        ).alias("estaciones_sin_bicicletas"),

        F.count(
            F.when(
                F.col("num_bikes_available") > 0, 1
            )
        ).alias("estaciones_con_bicicletas")
    )

    indicadores = indicadores.withColumn(
        "porcentaje_estaciones_sin_bicicletas",
        F.when(
            F.col("total_estaciones") > 0,
            F.round(
                F.col("estaciones_sin_bicicletas") *
                100.0 / F.col("total_estaciones"), 2
            )
        ).otherwise(F.lit(None).cast("double"))
    )

    indicadores = indicadores.withColumn(
        "fecha_calculo",
        F.date_format(
            F.current_timestamp(),
            "yyyy-MM-dd HH:mm:ss"
        )
    )

    indicadores = indicadores.select(
        "fecha_calculo",
        "total_estaciones",
        "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas",
        "porcentaje_estaciones_sin_bicicletas"
    )

    indicadores = indicadores.cache()
    indicadores.count()

    print("INDICADORES FINALES")

    indicadores.show(truncate=False)

    for registro in indicadores.toJSON().collect():
        print(registro)

    indicadores.coalesce(1).write \
        .mode("overwrite") \
        .json(RESULTADOS)

    print("JSON GENERADO:", RESULTADOS)

else:
    raise ValueError("Modo incorrecto")

spark.stop()
