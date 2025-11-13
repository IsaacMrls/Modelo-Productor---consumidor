import time
import uuid

import grpc

from Proto import consumidor_pb2
from Proto import consumidor_pb2_grpc


def procesar_tareas(client_id: str):
    """
    Cliente consumidor:
      - Se conecta al servidor
      - Pide tareas (GetTask)
      - Realiza la operación (suma de los 3 números)
      - Envía el resultado (SubmitResult)
      - Se detiene cuando el servidor indica finished = True
    """
    # Cambia "localhost" por la IP del servidor si está en otra máquina
    with grpc.insecure_channel("localhost:50051") as canal:
        stub = consumidor_pb2_grpc.ConsumidorServiceStub(canal)

        while True:
            # 1. Pedimos una tarea al servidor
            task_request = consumidor_pb2.ClientId(id=client_id)
            task = stub.GetTask(task_request)

            if task.finished:
                print(f"[{client_id}] El servidor indicó que ya no hay más trabajo. Saliendo...")
                break

            numeros = list(task.numbers)

            # 2. Operación matemática (ejemplo: suma de los 3 números)
            resultado = sum(numeros)

            # 3. Enviamos el resultado al servidor
            result_message = consumidor_pb2.Result(
                client_id=client_id,
                value=resultado
            )

            ack = stub.SubmitResult(result_message)

            # Mensaje opcional de seguimiento
            print(f"[{client_id}] Tarea {numeros} -> resultado {resultado} | Respuesta servidor: {ack.message}")

            # Pequeña pausa para no saturar
            time.sleep(0.001)


if __name__ == "__main__":
    # Generamos un ID único corto para cada cliente
    client_id = str(uuid.uuid4())[:8]
    print(f"Cliente iniciado con id {client_id}")
    procesar_tareas(client_id)
