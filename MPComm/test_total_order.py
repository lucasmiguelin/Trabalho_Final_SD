"""Verificacao da camada de ordenacao (Parte 3) com uma rede SIMULADA.

A camada de ordenacao (ordering.py) nao depende de sockets, entao pode ser exercitada
com uma rede em memoria que reproduz exatamente as garantias do transporte da Parte 1b:
canais confiaveis e FIFO entre cada par de processos, mas com atrasos arbitrarios - a
ordem relativa entre canais diferentes e escolhida aleatoriamente a cada passo.

Para cada semente, a simulacao produz uma intercalacao diferente de envios e entregas.
Verificamos em centenas de intercalacoes que, com a estrategia "total":
  - todas as replicas aplicam TODOS os comandos (vivacidade);
  - todas aplicam na MESMA sequencia (ordem total) e terminam com o mesmo livro;
  - a sequencia respeita a ordem FIFO de cada remetente e a causalidade
    (se um processo ja tinha recebido m1 quando enviou m2, m1 vem antes de m2);
  - a sequencia e exatamente a ordem crescente de (timestamp de Lamport, remetente).
E, como contraprova, que a estrategia "fifo" diverge na maioria das intercalacoes.

Executar com: python3 -m unittest test_total_order -v
"""

import random
import unittest
from collections import deque

from orderbook import OrderBook
from ordering import make_strategy


def gerar_comando(rng, pid, k):
    side = rng.choice(("COMPRA", "VENDA"))
    oid = f"p{pid}-{k}"
    if k > 0 and rng.random() < 0.2:
        return {"op": "CANCELA", "id": f"p{pid}-{rng.randrange(k)}", "user": f"u{pid}"}
    return {"op": side, "id": oid, "user": f"u{pid}", "qty": rng.randrange(10, 101, 10),
            "price": rng.randrange(2480, 2521, 10)}


class SimulatedRun:
    """Executa uma rodada completa com N processos e uma intercalacao aleatoria."""

    def __init__(self, strategy, n, msgs_per_peer, seed):
        self.rng = random.Random(seed)
        self.n = n
        self.order = [make_strategy(strategy, i, n) for i in range(n)]
        self.cmds = [[gerar_comando(self.rng, i, k) for k in range(m)]
                     for i, m in enumerate(msgs_per_peer)]
        self.next_k = [0] * n
        self.done_sent = [False] * n
        self.channels = {(a, b): deque() for a in range(n) for b in range(n)}
        self.applied = [[] for _ in range(n)]      # (remetente, msg_no, ts) por replica
        self.books = [OrderBook() for _ in range(n)]
        self.seen = [set() for _ in range(n)]       # DATA ja entregues (FIFO) a cada processo
        self.deps = {}                              # DATA -> DATA que o precederam causalmente
        self.packets = 0

    def _multicast(self, i, ptype, **fields):
        pkt = {"type": ptype, "sender_id": i, "ts": self.order[i].stamp(ptype), **fields}
        for j in range(self.n):
            self.channels[(i, j)].append(pkt)
            self.packets += 1

    def _send_data(self, i):
        k = self.next_k[i]
        self.next_k[i] += 1
        self.deps[(i, k)] = set(self.seen[i]) | {(i, x) for x in range(k)}
        self._multicast(i, "DATA", msg_no=k, cmd=self.cmds[i][k])

    def _deliver(self, src, dst):
        pkt = self.channels[(src, dst)].popleft()
        if pkt["type"] == "DATA":
            self.seen[dst].add((src, pkt["msg_no"]))
        ready, need_ack = self.order[dst].on_fifo_deliver(pkt)
        for d in ready:
            self.applied[dst].append((d.sender, d.msg_no, d.ts))
            self.books[dst].apply(d.cmd)
        if need_ack:
            self._multicast(dst, "TS_ACK")

    def run(self):
        while True:
            acoes = [("send", i) for i in range(self.n) if not self.done_sent[i]]
            acoes += [("recv", ch) for ch, q in self.channels.items() if q]
            if not acoes:
                break
            tipo, alvo = self.rng.choice(acoes)
            if tipo == "send":
                if self.next_k[alvo] < len(self.cmds[alvo]):
                    self._send_data(alvo)
                else:
                    self.done_sent[alvo] = True
                    self._multicast(alvo, "DONE")
            else:
                self._deliver(*alvo)
        return self


class TestLamportTotalOrder(unittest.TestCase):
    SEEDS = range(300)

    def test_mesma_sequencia_em_todas_as_replicas(self):
        for seed in self.SEEDS:
            n = 3 + seed % 3  # 3, 4 e 5 processos
            sim = SimulatedRun("total", n, [8] * n, seed).run()
            with self.subTest(seed=seed):
                ref = [(s, k) for s, k, _ in sim.applied[0]]
                self.assertEqual(len(ref), 8 * n, "nem todos os comandos foram aplicados")
                for i in range(1, n):
                    self.assertEqual([(s, k) for s, k, _ in sim.applied[i]], ref)
                hashes = {b.state_hash() for b in sim.books}
                self.assertEqual(len(hashes), 1, "livros finais diferentes")
                self.assertTrue(all(sim.order[i].finished() for i in range(n)))

    def test_ordem_e_crescente_em_timestamp_e_remetente(self):
        for seed in self.SEEDS:
            sim = SimulatedRun("total", 4, [6, 6, 6, 6], seed).run()
            chaves = [(ts, s) for s, _, ts in sim.applied[0]]
            with self.subTest(seed=seed):
                self.assertEqual(chaves, sorted(chaves))

    def test_respeita_fifo_e_causalidade(self):
        for seed in self.SEEDS:
            sim = SimulatedRun("total", 4, [6, 6, 6, 6], seed).run()
            pos = {(s, k): idx for idx, (s, k, _) in enumerate(sim.applied[0])}
            with self.subTest(seed=seed):
                for msg, antes in sim.deps.items():
                    for dep in antes:
                        self.assertLess(pos[dep], pos[msg], f"{dep} deveria preceder {msg}")

    def test_quantidades_desiguais_e_peer_sem_mensagens(self):
        for seed in range(100):
            sim = SimulatedRun("total", 4, [0, 3, 10, 1], seed).run()
            with self.subTest(seed=seed):
                ref = [(s, k) for s, k, _ in sim.applied[0]]
                self.assertEqual(len(ref), 14)
                for i in range(1, 4):
                    self.assertEqual([(s, k) for s, k, _ in sim.applied[i]], ref)


class TestContraprovaFifo(unittest.TestCase):
    def test_fifo_respeita_remetente_mas_diverge(self):
        divergentes = 0
        seeds = range(200)
        for seed in seeds:
            sim = SimulatedRun("fifo", 4, [8] * 4, seed).run()
            seqs = [[(s, k) for s, k, _ in sim.applied[i]] for i in range(4)]
            for seq in seqs:  # FIFO por remetente continua garantido
                for s in range(4):
                    self.assertEqual([k for x, k in seq if x == s], list(range(8)))
            if any(seq != seqs[0] for seq in seqs):
                divergentes += 1
        # Sem coordenacao, praticamente toda intercalacao produz ordens diferentes
        self.assertGreater(divergentes, 0.9 * len(seeds))


class TestCustoEmMensagens(unittest.TestCase):
    def test_ordem_total_custa_o_n_ao_quadrado(self):
        """Cada DATA gera ate (N-1) multicasts de TS_ACK para N destinos: O(N^2) pacotes
        extras por comando (menos quando o processo ja enviou DONE e deixa de confirmar)."""
        extra = {}
        for n in (3, 6, 12):
            custos = []
            for seed in range(20):
                fifo = SimulatedRun("fifo", n, [10] * n, seed).run().packets
                total = SimulatedRun("total", n, [10] * n, seed).run().packets
                custos.append((total - fifo) / (10 * n))
            extra[n] = sum(custos) / len(custos)
            self.assertLessEqual(extra[n], (n - 1) * n)
        # Quadruplicar N multiplica o custo por bem mais que 4 (crescimento superlinear)
        self.assertGreater(extra[12] / extra[3], 8)


if __name__ == "__main__":
    unittest.main()
