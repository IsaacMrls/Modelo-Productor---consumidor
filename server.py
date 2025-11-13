import time
import random
import threading
import queue
from concurrent import futures

import grpc

from Proto import consumidor_pb2
from Proto import consumidor_pb2_grpc



# Número máximo de resultados que aceptará el servidor
MAX_RESULTS = 1_000_000

# Tamaño máximo de la cola de tareas pendientes
TASK_QUEUE_SIZE = 1000



class TaskGenerator(threading.Thread):
    """
    Hilo productor que genera vectores únicos de 3 números aleatorios (1..1000)
    y los coloca en una cola para que los clientes (consumidores) los procesen.
    """

    def __init__(self, task_queue, existing_vectors, stop_flag):
        super().__init__(daemon=True)
        self.task_queue = task_queue
        self.existing_vectors = existing_vectors  # set de vectores ya usados
        self.stop_flag = stop_flag

    def run(self):
        while not self.stop_flag.is_set():
            # Si la cola está llena, esperamos un poco
            if self.task_queue.full():
                time.sleep(0.01)
                continue

            # Generar un vector único
            while True:
                numeros = [random.randint(1, 1000) for _ in range(3)]
                # lo ordenamos para que (5,7,9) sea igual que (9,7,5)
                vec = tuple(sorted(numeros))
                if vec not in self.existing_vectors:
                    self.existing_vectors.add(vec)
                    break

            # Metemos la tarea a la cola
            self.task_queue.put(list(vec))




class ConsumidorServiceServicer(consumidor_pb2_grpc.ConsumidorServiceServicer):
    """
    Servidor gRPC que implementa el modelo productor–consumidor:
      - Produce tareas (vectores de números)
      - Las entrega a clientes
      - Recibe resultados
      - Lleva estadísticas por cliente
      - Se detiene al llegar a MAX_RESULTS resultados
    """

    def __init__(self):
        # Cola de tareas 
        self.task_queue = queue.Queue(maxsize=TASK_QUEUE_SIZE)

        # Conjunto para asegurar que cada vector generado sea único
        self.existing_vectors = set()

        # Contadores globales
        self.total_results = 0      # cuántos resultados han regresado los clientes
        self.global_sum = 0         # suma de todos los resultados recibidos

        # Historial: cuántas tareas resolvió cada cliente
        self.client_stats = {}      

        # Bandera para indicar al generador que se detenga
        self.stop_flag = threading.Event()

        # Lock para proteger secciones críticas
        self.lock = threading.Lock()

        # Lanzamos el hilo generador de tareas
        self.generator_thread = TaskGenerator(
            self.task_queue,
            self.existing_vectors,
            self.stop_flag
        )
        self.generator_thread.start()

    

    def GetTask(self, request, context):
        """
        El cliente envía su ClientId y pide una nueva tarea.
        El servidor responde con:
          - finished = True si ya no hay más trabajo
          - finished = False y numbers = [n1, n2, n3] si hay tarea
        """
        with self.lock:
            if self.total_results >= MAX_RESULTS:
                # Ya alcanzamos el límite de resultados, avisamos que terminamos
                return consumidor_pb2.Task(finished=True)

        try:
            numeros = self.task_queue.get(timeout=5)
        except queue.Empty:
            # Si no hay tareas disponibles en un tiempo razonable,
            # asumimos que ya no se generarán más.
            return consumidor_pb2.Task(finished=True)

        return consumidor_pb2.Task(
            finished=False,
            numbers=numeros
        )

    

    def SubmitResult(self, request, context):
        """
        El cliente envía:
          - client_id
          - value (resultado de la operación, por ejemplo suma de los 3 números)
        El servidor acumula la suma, cuenta el resultado y actualiza estadísticas.
        """
        client_id = request.client_id
        value = request.value

        with self.lock:
            if self.total_results >= MAX_RESULTS:
                # Ya no necesitamos más resultados, pero respondemos OK
                return consumidor_pb2.Ack(
                    ok=True,
                    message="El servidor ya alcanzó el límite de resultados."
                )

            # Actualizamos contadores
            self.total_results += 1
            self.global_sum += value

            # Historial por cliente
            self.client_stats[client_id] = self.client_stats.get(client_id, 0) + 1

            # Si llegamos al límite, detenemos el generador
            if self.total_results >= MAX_RESULTS:
                self.stop_flag.set()

        return consumidor_pb2.Ack(
            ok=True,
            message="Resultado recibido correctamente."
        )



def serve():
    servidor = grpc.server(futures.ThreadPoolExecutor(max_workers=10))

    servicer = ConsumidorServiceServicer()
    consumidor_pb2_grpc.add_ConsumidorServiceServicer_to_server(servicer, servidor)

    servidor.add_insecure_port("[::]:50051")
    print("Servidor gRPC productor-consumidor iniciado en 0.0.0.0:50051")
    servidor.start()

    try:
        while True:
            time.sleep(5)
            # Mostrar estadísticas cada 5 segundos
            with servicer.lock:
                print(
                    f"Resultados recibidos: {servicer.total_results} / {MAX_RESULTS} | "
                    f"Suma global: {servicer.global_sum}"
                )
                if servicer.client_stats:
                    top = sorted(
                        servicer.client_stats.items(),
                        key=lambda x: x[1],
                        reverse=True
                    )[:3]
                    print("Top clientes (client_id, tareas resueltas):", top)
    except KeyboardInterrupt:
        print("Deteniendo servidor...")
        servicer.stop_flag.set()
        servidor.stop(0)


if __name__ == "__main__":
    serve()
