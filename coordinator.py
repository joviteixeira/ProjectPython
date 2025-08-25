import grpc
import time
import logging
import heapq
from concurrent import futures
import threading

# Correção para a estrutura de pastas
import shared_resource_pb2
import shared_resource_pb2_grpc

# Configuração de Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - COORDINATOR - %(levelname)s - %(message)s')


class Request:
    """Classe para representar uma requisição na fila de prioridade."""

    def __init__(self, lamport_time, node_id):
        self.lamport_time = lamport_time
        self.node_id = node_id

    def __lt__(self, other):
        # Critério de ordenação: tempo de Lamport, com desempate pelo ID do nó
        if self.lamport_time == other.lamport_time:
            return self.node_id < other.node_id
        return self.lamport_time < other.lamport_time


class Coordinator(shared_resource_pb2_grpc.CoordinatorServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.registered_nodes = {}  # {node_id: address}
        self.request_queue = []  # Fila de prioridade (min-heap)
        self.lock_holder = None
        self.shared_resource_state = "Estado Inicial do Recurso."
        self.checkpoint_id_counter = 0
        logging.info("Coordenador iniciado.")

    def RegisterNode(self, request, context):
        with self.lock:
            node_id = request.node_id
            address = request.address
            if node_id not in self.registered_nodes:
                self.registered_nodes[node_id] = address
                logging.info(f"Nó '{node_id}' registrado com endereço '{address}'.")
                return shared_resource_pb2.Response(message=f"Nó '{node_id}' registrado com sucesso.", success=True)
            return shared_resource_pb2.Response(message="ID de nó já existe.", success=False)

    def RequestAccess(self, request, context):
        with self.lock:
            logging.info(
                f"Recebida requisição de acesso do nó '{request.node_id}' com tempo de Lamport {request.lamport_time}.")
            req = Request(request.lamport_time, request.node_id)
            heapq.heappush(self.request_queue, req)
            logging.info(f"Fila de requisições: {[(r.lamport_time, r.node_id) for r in sorted(self.request_queue)]}")

        # Inicia uma thread para processar a fila
        threading.Thread(target=self._process_queue).start()
        return shared_resource_pb2.Response(message="Requisição recebida e enfileirada.", success=True)

    def _process_queue(self):
        with self.lock:
            if self.lock_holder is None and self.request_queue:
                # Pega o próximo da fila (o de menor timestamp)
                next_request = heapq.heappop(self.request_queue)
                self.lock_holder = next_request.node_id
                logging.info(f"Concedendo lock para o nó '{self.lock_holder}'.")

                node_address = self.registered_nodes.get(self.lock_holder)
                if node_address:
                    try:
                        # Em um sistema real, aqui você chamaria um método no nó para notificá-lo
                        # que o lock foi concedido. Para simplificar, o nó vai esperar ativamente.
                        # Esta lógica é simplificada para a demonstração.
                        pass
                    except grpc.RpcError as e:
                        logging.error(f"Não foi possível notificar o nó '{self.lock_holder}': {e}")
                        # Lógica de falha: recoloca na fila ou descarta
                        self.lock_holder = None

    def ReleaseAccess(self, request, context):
        with self.lock:
            if request.node_id != self.lock_holder:
                logging.warning(f"Nó '{request.node_id}' tentou liberar o lock, mas o detentor é '{self.lock_holder}'.")
                return shared_resource_pb2.Response(message="Você não é o detentor do lock.", success=False)

            logging.info(f"Nó '{request.node_id}' liberou o lock. Novo estado do recurso: '{request.updated_data}'")
            self.shared_resource_state = request.updated_data
            self.lock_holder = None

            # Notificar todos os outros nós sobre a atualização (Replicação Assíncrona)
            update_message = shared_resource_pb2.UpdateRequest(
                node_id="coordinator",
                updated_data=self.shared_resource_state,
                lamport_time=request.lamport_time  # Propagando o tempo
            )
            for node_id, address in self.registered_nodes.items():
                if node_id != request.node_id:  # Não envia para quem atualizou
                    self._send_update_to_node(address, update_message)

        # Tenta processar o próximo da fila
        threading.Thread(target=self._process_queue).start()
        return shared_resource_pb2.Response(message="Lock liberado e dados replicados.", success=True)

    def _send_update_to_node(self, address, update_message):
        try:
            with grpc.insecure_channel(address) as channel:
                stub = shared_resource_pb2_grpc.NodeStub(channel)
                stub.ReplicateUpdate(update_message)
                logging.info(f"Replicação enviada para o nó em {address}.")
        except grpc.RpcError as e:
            logging.error(f"Falha ao replicar para o nó em {address}: {e}")

    def InitiateCheckpoint(self, request, context):
        with self.lock:
            self.checkpoint_id_counter += 1
            checkpoint_id = self.checkpoint_id_counter
            logging.info(f"Iniciando Checkpoint Coordenado #{checkpoint_id}...")

            req = shared_resource_pb2.CheckpointRequest(checkpoint_id=checkpoint_id)
            for node_id, address in self.registered_nodes.items():
                try:
                    with grpc.insecure_channel(address) as channel:
                        stub = shared_resource_pb2_grpc.NodeStub(channel)
                        stub.SaveState(req)
                        logging.info(f"Solicitação de checkpoint enviada para {node_id}.")
                except grpc.RpcError as e:
                    logging.error(f"Falha ao solicitar checkpoint para {node_id}: {e}")
        return shared_resource_pb2.Response(message=f"Checkpoint #{checkpoint_id} iniciado.", success=True)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    shared_resource_pb2_grpc.add_CoordinatorServicer_to_server(Coordinator(), server)
    server.add_insecure_port('[::]:50050')
    server.start()
    logging.info("Coordenador escutando na porta 50050.")

    # Adiciona um gancho para iniciar checkpoints periodicamente
    def checkpoint_scheduler():
        coordinator_service = Coordinator()  # Simula chamada ao serviço
        while True:
            time.sleep(30)  # Inicia um checkpoint a cada 30 segundos
            # Esta chamada não funcionará diretamente. Em um app real,
            # você faria uma chamada gRPC para o próprio serviço.
            # Para este exemplo, vamos simplificar e não implementar o scheduler.
            # O checkpoint pode ser iniciado via um cliente de admin.
            pass

    # threading.Thread(target=checkpoint_scheduler, daemon=True).start()

    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        logging.info("Desligando o coordenador.")
        server.stop(0)


if __name__ == '__main__':
    serve()