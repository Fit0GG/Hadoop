import argparse
import json
import time
import uuid
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"


def entero_no_negativo(valor):
    if isinstance(valor, bool) or not isinstance(valor, (int, str)):
        raise ValueError("Se esperaba un entero")
    if isinstance(valor, str) and not valor.strip().isdigit():
        raise ValueError("Texto no entero")
    numero = int(valor)
    if numero < 0:
        raise ValueError("Valor negativo")
    return numero


def publicar_consulta(productor, topico):
    respuesta = requests.get(API_URL, timeout=30)
    respuesta.raise_for_status()

    estaciones = respuesta.json()["data"]["stations"]
    if not isinstance(estaciones, list) or not estaciones:
        raise ValueError("La API no entregó estaciones")

    consulta_id = str(uuid.uuid4())
    consultado_en_ms = int(time.time() * 1000)
    publicados = 0
    rechazados = 0
    por_particion = {}

    print("\n=== CONSULTA BICING ===", flush=True)
    print("Fecha UTC:", datetime.now(timezone.utc).isoformat())
    print("Estaciones recibidas:", len(estaciones))

    for estacion in estaciones:
        try:
            identificador = estacion.get("station_id")
            if identificador is None or not str(identificador).strip():
                raise ValueError("Falta station_id")

            registro = {
                "station_id": str(identificador).strip(),
                "num_bikes_available": entero_no_negativo(
                    estacion["num_bikes_available"]
                ),
                "num_docks_available": entero_no_negativo(
                    estacion["num_docks_available"]
                ),
                "last_reported": entero_no_negativo(
                    estacion["last_reported"]
                ),
                "consultado_en_ms": consultado_en_ms,
                "consulta_id": consulta_id,
            }

            if registro["last_reported"] == 0:
                raise ValueError("last_reported no válido")

        except (KeyError, ValueError, TypeError, AttributeError) as error:
            rechazados += 1
            print("Registro rechazado:", error, flush=True)
            continue

        confirmacion = productor.send(
            topico,
            key=registro["station_id"],
            value=registro,
        ).get(timeout=30)

        publicados += 1
        particion = confirmacion.partition
        por_particion[particion] = por_particion.get(particion, 0) + 1

        print(
            "Publicado:", registro["station_id"],
            "| bicicletas:", registro["num_bikes_available"],
            "| espacios:", registro["num_docks_available"],
            "| particion:", particion,
            "| offset:", confirmacion.offset,
            flush=True,
        )

    productor.flush(timeout=30)

    if publicados == 0:
        raise ValueError("No se publicaron estaciones válidas")

    print("Publicados:", publicados, "| Rechazados:", rechazados)
    print("Mensajes por partición:", por_particion, flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--topico", default="bicing_cristopher_san_martin")
    parser.add_argument("--intervalo", type=float, default=60)
    parser.add_argument("--consultas", type=int, default=0)
    args = parser.parse_args()

    if args.intervalo <= 0 or args.consultas < 0:
        parser.error("Intervalo positivo y consultas mayor o igual a cero")

    productor = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda registro: json.dumps(
            registro, ensure_ascii=False, allow_nan=False
        ).encode("utf-8"),
        acks="all",
        retries=3,
        max_block_ms=30000,
    )

    realizadas = 0
    try:
        while args.consultas == 0 or realizadas < args.consultas:
            publicar_consulta(productor, args.topico)
            realizadas += 1

            if args.consultas == 0 or realizadas < args.consultas:
                print(
                    "Próxima consulta en", args.intervalo, "segundos",
                    flush=True,
                )
                time.sleep(args.intervalo)

    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.", flush=True)
    finally:
        productor.close(timeout=30)


if __name__ == "__main__":
    main()
