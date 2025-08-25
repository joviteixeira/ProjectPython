import grpc
import time
import logging
import threading
import sys
import random
import os
import json
from concurrent import futures

import shared_resource_pb2
import shared_resource_pb2_grpc

# Configuração de Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class LamportClock:
    def __init__(self):
        self.time = 0
        self.lock = threading.Lock()

    def increment(self):
        with self.lock:
            self.time += 1
            return self.time

    def update(self, received_time):
        with self.lock:
            self.time = max(self.time, received_time) + 1
            return self.time


class Node(shared_resource_pb2_grpc.NodeServicer):
    def __init__(self, node_id, node_port, coordinator_address='localhost:50050'):
        self.node_id = node_id
        self.node_address = f"localhost:{node_port}"
        self.coordinator_address = coordinator_address
        self.clock = LamportClock()
        self.shared_resource = "Estado Inicial do Recurso."
        self.has_lock = False
        self.checkpoint_file = f"checkpoint_{self.node_id}.json"
        self.logger = self._setup_logger()

        # Tenta recuperar de um checkpoint ao iniciar
        self._recover_from_checkpoint()

    def _setup_logger(self):
        logger = logging.getLogger(self.node_id)
        handler = logging.FileHandler(f'node_{self.node_id}.log')
        formatter = logging.Formatter(f'%(asctime)s - {self.node_id} - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        return logger

    def ReplicateUpdate(self, request, context):
        self.clock.update(request.lamport_time)
        self.shared_resource = request.updated_data
        self.logger.info(
            f"Replicação recebida. Novo estado: '{self.shared_resource}'. Tempo de Lamport: {self.clock.time}")
        return shared_resource_pb2.Response(success=True)

    def SaveState(self, request, context):
        state = {
            "node_id": self.node_id,
            "lamport_time": self.clock.time,
            "shared_resource": self.shared_resource,
            "checkpoint_id": request.checkpoint_id
        }
        with open(self.checkpoint_file, 'w') as f:
            json.dump(state, f)
        self.logger.info(f"Estado salvo no checkpoint #{request.checkpoint_id}.")
        return shared_resource_pb2.Response(success=True)

    def _recover_from_checkpoint(self):
        if os.path.exists(self.checkpoint_file):
            try:
                with open(self.checkpoint_file, 'r') as f:
                    state = json.load(f)
                    self.clock.time = state.get("lamport_time", 0)
                    self.shared_resource = state.get("shared_resource", "Estado Inicial do Recurso.")
                    self.logger.info(
                        f"Estado recuperado do checkpoint. Tempo de Lamport: {self.clock.time}, Recurso: '{self.shared_resource}'")
            except (json.JSONDecodeError, IOError) as e:
                self.logger.error(f"Falha ao ler o arquivo de checkpoint: {e}")

    def register_with_coordinator(self):
        with grpc.insecure_channel(self.coordinator_address) as channel:
            stub = shared_resource_pb2_grpc.CoordinatorStub(channel)
            try:
                response = stub.RegisterNode(
                    shared_resource_pb2.NodeInfo(node_id=self.node_id, address=self.node_address))
                if response.success:
                    self.logger.info("Registrado no coordenador com sucesso.")
                else:
                    self.logger.error(f"Falha ao registrar: {response.message}")
            except grpc.RpcError as e:
                self.logger.error(f"Não foi possível conectar ao coordenador: {e.status()}")
                sys.exit(1)

    def request_critical_section(self):
        self.logger.info("Tentando entrar na seção crítica...")
        with grpc.insecure_channel(self.coordinator_address) as channel:
            stub = shared_resource_pb2_grpc.CoordinatorStub(channel)
            request_time = self.clock.increment()

            # Simulação: Este é um ponto onde a falha pode ser simulada
            # if random.random() < 0.3: # 30% de chance de falhar antes de pedir
            #     self.logger.critical("FALHA SIMULADA antes de solicitar o lock.")
            #     os._exit(1) # Simula uma falha abrupta

            try:
                stub.RequestAccess(shared_resource_pb2.AccessRequest(node_id=self.node_id, lamport_time=request_time))
                self.logger.info(f"Requisição de acesso enviada com tempo de Lamport {request_time}.")
            except grpc.RpcError as e:
                self.logger.error(f"Erro ao requisitar acesso: {e}")
                return

        # Espera pela concessão do lock. Em um sistema real, o coordenador
        # chamaria de volta o nó. Aqui, simplificamos com polling para
        # demonstrar o conceito. A lógica correta estaria no coordenador.
        # Por isso, vamos apenas simular que o lock foi obtido após um tempo.
        self.logger.info("Aguardando concessão do lock...")
        # Lógica de espera... para este exemplo, vamos assumir que o nó sabe que tem o lock
        # quando o coordenador chama o `ReleaseAccess` com sucesso.

    def enter_critical_section(self):
        self.logger.info("Entrou na seção crítica. Modificando o recurso...")

        # Simulação de trabalho na seção crítica
        time.sleep(random.randint(2, 5))

        # Simulação: Falha durante a seção crítica
        if random.random() < 0.2:  # 20% de chance de falhar dentro da SC
            self.logger.critical("FALHA SIMULADA dentro da seção crítica!")
            os._exit(1)  # O nó "morre" sem liberar o lock

        new_data = f"Modificado por '{self.node_id}' às {time.ctime()}"
        self.shared_resource = new_data
        self.logger.info(f"Recurso modificado para: '{self.shared_resource}'. Saindo da seção crítica.")
        self.release_critical_section(new_data)

    def release_critical_section(self, updated_data):
        with grpc.insecure_channel(self.coordinator_address) as channel:
            stub = shared_resource_pb2_grpc.CoordinatorStub(channel)
            release_time = self.clock.increment()
            try:
                response = stub.ReleaseAccess(shared_resource_pb2.UpdateRequest(
                    node_id=self.node_id,
                    updated_data=updated_data,
                    lamport_time=release_time
                ))
                if response.success:
                    self.logger.info(f"Lock liberado com sucesso. Tempo de Lamport: {release_time}.")
                else:
                    self.logger.error(f"Falha ao liberar lock: {response.message}")
            except grpc.RpcError as e:
                self.logger.error(f"Erro ao liberar o lock: {e}")

    def run_simulation(self):
        """Ciclo de vida do nó."""
        self.register_with_coordinator()
        time.sleep(2)  # Espera para que outros nós possam se registrar

        # Loop de simulação
        for _ in range(3):  # Cada nó tentará acessar a SC 3 vezes
            time.sleep(random.uniform(3, 8))  # Espera um tempo aleatório
            self.request_critical_section()

            # Aqui, para este exemplo, vamos chamar a SC diretamente.
            # Em um sistema completo, haveria uma confirmação do coordenador.
            self.enter_critical_section()

        self.logger.info("Simulação do nó concluída.")


def serve_node(node_id, node_port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    node_service = Node(node_id, node_port)
    shared_resource_pb2_grpc.add_NodeServicer_to_server(node_service, server)
    server.add_insecure_port(f'[::]:{node_port}')
    server.start()

    # Inicia o ciclo de vida do nó em uma thread separada
    sim_thread = threading.Thread(target=node_service.run_simulation)
    sim_thread.start()

    node_service.logger.info(f"Nó escutando na porta {node_port}.")
    sim_thread.join()  # Espera a simulação terminar
    server.stop(0)
    node_service.logger.info("Servidor do nó desligado.")


if __name__ == '__main__':
    if len(sys.argv) != 3:
        print("Uso: python node.py <node_id> <node_port>")
        sys.exit(1)

    node_id_arg = sys.argv[1]
    node_port_arg = int(sys.argv[2])
    serve_node(node_id_arg, node_port_arg)