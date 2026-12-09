# WM_Central - Servidor Concurrente (sockets TLS + Kafka + panel + receptor interno)

import argparse
import threading

from WM_Central.central import config
from WM_Central.central import database
from WM_Central.central import internal_api
from WM_Central.central import kafka_consumer
from WM_Central.central import kafka_utils
from WM_Central.central import panel
from WM_Central.central import socket_server
from WM_Central.central import stations_feed
from WM_Central.central import weather_sync


# Lee los argumentos de consola y los valida
def parse_args():
    parser = argparse.ArgumentParser(
        description="WM_Central - Nucleo central del sistema Water Management"
    )
    parser.add_argument(
        "port",
        type=int,
        help="Puerto de escucha del servidor de sockets TLS que ofrece a WM_WS_M",
    )
    parser.add_argument(
        "broker",
        type=str,
        help="IP:puerto del broker/bootstrap-server de Kafka, p. ej. localhost:9092",
    )
    parser.add_argument(
        "--cert",
        type=str,
        default=config.TLS_CERT_FILE,
        help="Ruta al certificado TLS del servidor (por defecto TLS_CERT_FILE o certs/server.crt)",
    )
    parser.add_argument(
        "--key",
        type=str,
        default=config.TLS_KEY_FILE,
        help="Ruta a la clave privada TLS del servidor (por defecto TLS_KEY_FILE o certs/server.key)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    # Contexto TLS (falla al arrancar si faltan server.crt o server.key)
    tls_context = socket_server.build_tls_context(args.cert, args.key)

    # Socket de escucha TCP (cada conexion se envuelve con TLS en handle_client)
    server, addr = socket_server.create_server(args.port)

    # Crear tablas y dejar todas las estaciones como DESCONECTADAS
    database.init_db()
    database.reset_stations_on_startup()

    threading.Thread(target=panel.run_panel, daemon=True).start()
    threading.Thread(target=stations_feed.run_feed, daemon=True).start()
    threading.Thread(target=internal_api.run_internal_api, daemon=True).start()
    # Reconcilia alertas_clima con el estado de las estaciones (por si se pierde algun aviso de API_Central)
    threading.Thread(target=weather_sync.run_sync_loop, daemon=True).start()

    # Kafka: productor y hilo consumidor en segundo plano
    kafka_utils.init_producer(args.broker)
    threading.Thread(target=kafka_consumer.kafka_loop, args=(args.broker,), daemon=True).start()

    print(f"Server ON (TLS) - listening on {addr} | Kafka broker: {args.broker}")

    # Bucle principal: aceptar Monitores por TLS
    socket_server.run_server(server, addr, tls_context)
