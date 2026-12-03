import requests
import json
import time
from datetime import datetime
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_Cottonssj"
BROKER = "172.27.1.16:9092"

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3
)

try:
    while True:
        try:
            respuesta = requests.get(URL, timeout=30)
            respuesta.raise_for_status()
            estaciones = respuesta.json()["data"]["stations"]

            print("\nFecha:", datetime.now().isoformat())
            print("Estaciones recibidas:", len(estaciones))

            for estacion in estaciones:
                registro = {
                    "station_id": str(estacion["station_id"]),
                    "num_bikes_available": int(estacion["num_bikes_available"]),
                    "num_docks_available": int(estacion["num_docks_available"]),
                    "last_reported": int(estacion["last_reported"])
                }

                resultado = producer.send(
                    TOPICO,
                    key=registro["station_id"],
                    value=registro
                ).get(timeout=15)

                print(
                    "Topico:", resultado.topic,
                    "| Estacion:", registro["station_id"],
                    "| Particion:", resultado.partition,
                    "| Offset:", resultado.offset
                )

            producer.flush()
            print("PUBLICACION COMPLETADA")

        except Exception as error:
            print("Error:", error)

        time.sleep(30)

except KeyboardInterrupt:
    producer.close()
    print("Productor detenido")
