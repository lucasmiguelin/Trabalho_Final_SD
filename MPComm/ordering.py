"""Camada de ordenacao (coordenacao) do multicast - Parte 3.

Fica entre o transporte UDP confiavel/FIFO (Parte 1b) e a aplicacao (livro de ofertas,
Parte 2). Nao conhece sockets nem gRPC: recebe os pacotes ja entregues em ordem FIFO por
remetente e decide QUANDO cada comando pode ser aplicado a replica. Por isso pode ser
testada isoladamente com uma rede simulada (test_total_order.py).

Estrategias disponiveis (padrao Strategy, escolhidas por nome em cada rodada):

  - "fifo"  : FifoOrder - sem coordenacao. Aplica cada comando assim que ele chega na
              ordem FIFO do seu remetente. Serve de contraprova: replicas divergem.
  - "total" : LamportTotalOrder - multicast com ordem total baseado em relogios logicos
              de Lamport (van Steen & Tanenbaum, Cap. 5, "Totally ordered multicasting").

Interface usada pelo peer:
    stamp(ptype)                 -> timestamp a colocar em um pacote do fluxo que vou enviar
    on_fifo_deliver(pkt)         -> (comandos_prontos, precisa_multicast_de_TS_ACK)
    finished()                   -> True quando todos encerraram e nada ficou pendente
"""

import heapq
from collections import namedtuple

# Comando pronto para ser aplicado a replica, na ordem em que a lista e devolvida.
Delivery = namedtuple("Delivery", "sender msg_no ts cmd t_send")


class OrderingStrategy:
    """Base comum: relogio de Lamport, controle de DONE e registro das entregas."""

    name = "base"

    def __init__(self, my_id, n_peers):
        self.my_id = my_id
        self.n = n_peers
        self.clock = 0
        self.done_senders = set()
        self.local_done = False
        self.pending = 0  # comandos recebidos mas ainda nao aplicados

    def stamp(self, ptype):
        """Regra de envio do relogio de Lamport: incrementa antes de enviar."""
        self.clock += 1
        if ptype == "DONE":
            self.local_done = True
        return self.clock

    def _tick_receive(self, ts):
        """Regra de recepcao do relogio de Lamport."""
        self.clock = max(self.clock, ts) + 1

    def on_fifo_deliver(self, pkt):
        raise NotImplementedError

    def finished(self):
        return len(self.done_senders) == self.n and self.pending == 0


class FifoOrder(OrderingStrategy):
    """Sem coordenacao entre remetentes: so a ordem FIFO garantida pelo transporte."""

    name = "fifo"

    def on_fifo_deliver(self, pkt):
        self._tick_receive(pkt["ts"])
        sid = pkt["sender_id"]
        if pkt["type"] == "DONE":
            self.done_senders.add(sid)
            return [], False
        if pkt["type"] == "DATA":
            return [Delivery(sid, pkt["msg_no"], pkt["ts"], pkt["cmd"], pkt.get("t_send"))], False
        return [], False


class LamportTotalOrder(OrderingStrategy):
    """Multicast totalmente ordenado com relogios de Lamport (Cap. 5).

    Algoritmo (hipotese: canais confiaveis e FIFO, fornecidos pela Parte 1b):
      1. Todo pacote enviado recebe o timestamp de Lamport do remetente.
      2. Ao receber um DATA, o processo o coloca numa fila de prioridade ordenada por
         (ts, remetente) - o desempate pelo id torna a ordem TOTAL - e faz multicast de
         um TS_ACK (confirmacao com o seu relogio).
      3. A cabeca da fila so e entregue a aplicacao quando for ESTAVEL: de cada outro
         processo q ja chegou alguma mensagem com (ts, q) > (ts_cabeca, remetente_cabeca),
         ou q ja encerrou (DONE). Como o canal de q e FIFO e o relogio de q so cresce,
         q nunca mais enviara algo com timestamp menor - logo nenhuma mensagem pode ainda
         "furar" a cabeca, e todos os processos entregam na mesma ordem.

    Diferenca em relacao a versao do livro: em vez de exigir o ACK especifico de cada
    mensagem, qualquer mensagem posterior de q (DATA, TS_ACK ou DONE) conta como
    confirmacao, pois carrega timestamp maior. A garantia e a mesma; so evita esperar
    por um ACK quando q ja "falou" depois.
    """

    name = "total"

    def __init__(self, my_id, n_peers):
        super().__init__(my_id, n_peers)
        self.latest = [(-1, q) for q in range(n_peers)]  # maior (ts, q) recebido de cada q
        self.queue = []  # heap de (ts, remetente, msg_no, cmd, t_send)

    def on_fifo_deliver(self, pkt):
        sid, ts = pkt["sender_id"], pkt["ts"]
        self._tick_receive(ts)
        self.latest[sid] = (ts, sid)

        need_ack = False
        if pkt["type"] == "DONE":
            self.done_senders.add(sid)
        elif pkt["type"] == "DATA":
            heapq.heappush(self.queue, (ts, sid, pkt["msg_no"], pkt["cmd"], pkt.get("t_send")))
            self.pending += 1
            # Mensagens do proprio processo nao precisam de confirmacao dele mesmo; e quem
            # ja enviou DONE nao precisa confirmar (DONE ja garante que nada mais vira dele).
            need_ack = sid != self.my_id and not self.local_done

        return self._drain(), need_ack

    def _is_stable(self, ts, sid):
        head = (ts, sid)
        return all(
            q == sid or q in self.done_senders or self.latest[q] > head for q in range(self.n)
        )

    def _drain(self):
        ready = []
        while self.queue:
            ts, sid, msg_no, cmd, t_send = self.queue[0]
            if not self._is_stable(ts, sid):
                break
            heapq.heappop(self.queue)
            self.pending -= 1
            ready.append(Delivery(sid, msg_no, ts, cmd, t_send))
        return ready

    def finished(self):
        return len(self.done_senders) == self.n and not self.queue


STRATEGIES = {cls.name: cls for cls in (FifoOrder, LamportTotalOrder)}


def make_strategy(name, my_id, n_peers):
    try:
        return STRATEGIES[name](my_id, n_peers)
    except KeyError:
        raise ValueError(f"Ordenacao desconhecida: {name!r}. Opcoes: {sorted(STRATEGIES)}")
