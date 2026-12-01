import argparse
import glob
import json
import os
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)
from pyspark.sql.window import Window


def esquema_evento():
    return StructType([
        StructField("station_id", StringType(), True),
        StructField("num_bikes_available", LongType(), True),
        StructField("num_docks_available", LongType(), True),
        StructField("last_reported", LongType(), True),
        StructField("consultado_en_ms", LongType(), True),
        StructField("consulta_id", StringType(), True),
    ])


def esquema_captura():
    return StructType(list(esquema_evento().fields) + [
        StructField("kafka_partition", LongType(), True),
        StructField("kafka_offset", LongType(), True),
    ])


def capturar(spark, args):
    entrada = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.broker)
        .option("subscribe", args.topico)
        .option("startingOffsets", "earliest")
        .load()
    )

    datos = entrada.select(
        F.from_json(
            F.col("value").cast("string"),
            esquema_evento()
        ).alias("estacion"),
        F.col("partition").cast("long").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    ).select("estacion.*", "kafka_partition", "kafka_offset")

    consulta = (
        datos.writeStream
        .format("json")
        .outputMode("append")
        .option("path", args.entrada)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("\n=== CAPTURA BICING INICIADA ===", flush=True)
    print("Topico:", args.topico, flush=True)
    print("Salida:", args.entrada, flush=True)
    print("Checkpoint:", args.checkpoint, flush=True)

    try:
        consulta.awaitTermination()
    finally:
        if consulta.isActive:
            consulta.stop()


def copiar_parte(carpeta, patron, destino):
    archivos = glob.glob(os.path.join(carpeta, patron))
    if len(archivos) != 1:
        raise RuntimeError(
            "Se esperaba un archivo part en: " + carpeta
        )
    shutil.copyfile(archivos[0], destino)


def analizar(spark, args):
    registros = (
        spark.read.schema(esquema_captura())
        .json(args.entrada)
        .cache()
    )

    cantidad_registros = registros.count()
    if cantidad_registros == 0:
        raise ValueError("No hay observaciones capturadas.")

    identificables = registros.filter(
        F.col("station_id").isNotNull()
        & (F.length(F.trim(F.col("station_id"))) > 0)
        & F.col("last_reported").isNotNull()
        & (F.col("last_reported") > 0)
        & F.col("consultado_en_ms").isNotNull()
        & (F.col("consultado_en_ms") > 0)
    ).cache()

    # Seleccionamos el reporte mas reciente de cada estacion.
    # La hora de consulta y el offset permiten desempatar.
    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("consultado_en_ms").desc(),
        F.col("kafka_offset").desc(),
        F.col("kafka_partition").desc(),
        F.col("consulta_id").desc(),
    )

    ultimas = (
        identificables
        .withColumn("_orden", F.row_number().over(ventana))
        .filter(F.col("_orden") == 1)
        .drop("_orden")
        .cache()
    )

    # Validamos despues de elegir el ultimo reporte:
    # no reemplazamos uno invalido por una observacion antigua.
    validas = ultimas.filter(
        F.col("num_bikes_available").isNotNull()
        & F.col("num_docks_available").isNotNull()
        & (F.col("num_bikes_available") >= 0)
        & (F.col("num_docks_available") >= 0)
    ).cache()

    cantidad_identificables = identificables.count()
    cantidad_ultimas = ultimas.count()
    cantidad_validas = validas.count()

    if cantidad_validas == 0:
        raise ValueError("No hay estaciones validas para analizar.")

    totales = validas.agg(
        F.count("*").alias("estaciones_analizadas"),
        F.sum("num_bikes_available").alias(
            "total_bicicletas_disponibles"
        ),
        F.sum("num_docks_available").alias(
            "total_espacios_libres"
        ),
    )

    indicadores = (
        totales
        .withColumn(
            "capacidad_observada",
            F.col("total_bicicletas_disponibles")
            + F.col("total_espacios_libres")
        )
        .withColumn(
            "porcentaje_ocupacion",
            F.when(
                F.col("capacidad_observada") > 0,
                F.round(
                    100.0 * F.col("total_bicicletas_disponibles")
                    / F.col("capacidad_observada"),
                    4
                )
            ).otherwise(F.lit(None).cast("double"))
        )
        .withColumn(
            "fecha_calculo_utc",
            F.date_format(
                F.current_timestamp(),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            )
        )
        .select(
            "fecha_calculo_utc",
            "estaciones_analizadas",
            "total_bicicletas_disponibles",
            "total_espacios_libres",
            "capacidad_observada",
            "porcentaje_ocupacion",
        )
        .cache()
    )

    resultado = indicadores.first().asDict()

    assert resultado["estaciones_analizadas"] == cantidad_validas
    assert validas.select("station_id").distinct().count() == cantidad_validas

    porcentaje = resultado["porcentaje_ocupacion"]
    assert porcentaje is None or 0 <= porcentaje <= 100

    comparacion = indicadores.select(
        F.lit("Bicicletas disponibles").alias("concepto"),
        F.col("total_bicicletas_disponibles").alias("cantidad")
    ).union(
        indicadores.select(
            F.lit("Espacios libres").alias("concepto"),
            F.col("total_espacios_libres").alias("cantidad")
        )
    )

    destino = args.destino
    if not os.path.isabs(destino) or "://" in destino:
        raise ValueError("El destino debe ser una ruta local absoluta.")

    entrega = os.path.join(destino, "entrega")
    os.makedirs(entrega, exist_ok=True)

    indicadores.coalesce(1).write.mode("overwrite").option(
        "ignoreNullFields", "false"
    ).json(destino + "/indicadores_json")

    indicadores.coalesce(1).write.mode("overwrite").option(
        "header", "true"
    ).csv(destino + "/indicadores_csv")

    comparacion.coalesce(1).write.mode("overwrite").option(
        "header", "true"
    ).csv(destino + "/comparacion_csv")

    copiar_parte(
        destino + "/indicadores_json",
        "part-*.json",
        entrega + "/indicadores.json"
    )
    copiar_parte(
        destino + "/indicadores_csv",
        "part-*.csv",
        entrega + "/indicadores.csv"
    )
    copiar_parte(
        destino + "/comparacion_csv",
        "part-*.csv",
        entrega + "/comparacion.csv"
    )

    # Si la capacidad es cero, el porcentaje es indefinido.
    # Conservamos null incluso si esta version de Spark lo omite.
    if porcentaje is None:
        with open(
            entrega + "/indicadores.json", "w", encoding="utf-8"
        ) as archivo:
            json.dump(
                resultado, archivo,
                ensure_ascii=False, allow_nan=False
            )
            archivo.write("\n")

    with open(
        entrega + "/indicadores.json", encoding="utf-8"
    ) as archivo:
        guardado = json.load(archivo)

    assert guardado == resultado, "El JSON no coincide con Spark"

    print("\n=== INDICADORES BICING CALCULADOS EN SPARK ===")
    indicadores.show(truncate=False, vertical=True)

    print("=== COMPARACION PARA EL DASHBOARD ===")
    comparacion.show(truncate=False)

    print("Registros capturados:", cantidad_registros)
    print(
        "Registros sin identificacion temporal valida:",
        cantidad_registros - cantidad_identificables
    )
    print(
        "Observaciones anteriores o repetidas excluidas:",
        cantidad_identificables - cantidad_ultimas
    )
    print(
        "Ultimos reportes con cantidades invalidas:",
        cantidad_ultimas - cantidad_validas
    )
    print("Estaciones analizadas:", cantidad_validas)
    print("VALIDACION OK: una observacion por estacion.")
    print("VALIDACION OK: JSON igual al resultado de Spark.")
    print("Archivos para recuperar:", entrega)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--modo", choices=["capturar", "analizar"], required=True
    )
    parser.add_argument("--broker", default="172.31.25.127:9092")
    parser.add_argument(
        "--topico", default="bicing_cristopher_san_martin"
    )
    parser.add_argument(
        "--entrada",
        default="file:///tmp/bicing_eventos_cristopher_san_martin"
    )
    parser.add_argument(
        "--checkpoint",
        default="file:///tmp/bicing_checkpoint_cristopher_san_martin"
    )
    parser.add_argument(
        "--destino",
        default="/tmp/bicing_analitica_cristopher_san_martin"
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("Evaluacion_Bicing_Cristopher_San_Martin")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        if args.modo == "capturar":
            capturar(spark, args)
        else:
            analizar(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
