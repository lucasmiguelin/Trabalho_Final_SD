import argparse
import json
import random
import socket
import statistics
import threading
import time
from collections import Counter
from concurrent import futures

import grpc

import mpcomm_pb2 as pb
import mpcomm_pb2_grpc as rpc
from constMP import (
    GROUPMNGR_ADDR,
    GROUPMNGR_PORT,
    PEER_RPC_PORT,
    PEER_UDP_PORT,
    RETRANSMIT_TIMEOUT,
    SERVER_ADDR,
    SERVER_PORT,
    get_local_ip,
)
from orderbook import OrderBook, fmt_cmd
from ordering import STRATEGIES, make_strategy

# Tipos de pacote que trafegam no fluxo confiavel/FIFO de cada remetente (com seq, ACK e retransmissao)
STREAM_TYPES = ("DATA", "TS_ACK", "DONE")


class ReplicatedOrderBookPeer:
    """Corretora que mantem uma replica do livro de ofertas.

    Camadas:
      - Controle cliente-servidor via gRPC (Parte 1a).
      - Multicast UDP confiavel e FIFO por remetente (Parte 1b).
      - Camada de ordenacao/coordenacao plugavel (Parte 3, ordering.py): decide quando
        cada comando entregue em ordem FIFO pode ser aplicado a replica. A estrategia
        "total" (relogios de Lamport) garante a mesma sequencia em todas as replicas.
    """

    def __init__(self, args):
        self.gm_addr = args.gm_addr
        self.cs_addr = args.cs_addr
        gm_host = self.gm_addr.split(":")[0]
        self.host = args.host or get_local_ip(gm_host)
        self.rpc_port = args.rpc_port
        self.udp_port = args.udp_port
        self.drop_rate = args.drop_rate
        self.max_delay_ms = args.max_delay_ms
        self.extra_delay_ms = args.extra_delay_ms
        self.default_ordering = args.ordering
        self.seed = args.seed

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("0.0.0.0", self.udp_port))
        self.sock.settimeout(0.1)

        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.round = None
        self.past_rounds = {}  # round_id -> (my_id, peers) para responder ACKs atrasados
        self.stats_lock = threading.Lock()
        self.packets_sent = Counter()  # pacotes UDP enviados por tipo (inclui retransmissoes)

        threading.Thread(target=self._recv_loop, daemon=True).start()
        threading.Thread(target=self._retransmit_loop, daemon=True).start()

    # ------------------------------------------------------------------ transporte UDP
    def _send_udp(self, packet, addr):
        """Envia pacote UDP com perda e atraso simulados opcionais.

        --extra-delay-ms soma uma latencia FIXA a tudo que este peer envia para os outros,
        emulando um peer hospedado em outra regiao geografica (escalabilidade geografica).
        """
        with self.stats_lock:
            self.packets_sent[packet["type"]] += 1
        if self.drop_rate > 0 and random.random() < self.drop_rate:
            return
        raw = json.dumps(packet).encode("utf-8")
        delay_ms = random.uniform(0, self.max_delay_ms) if self.max_delay_ms > 0 else 0.0
        if self.extra_delay_ms > 0 and tuple(addr) != (self.host, self.udp_port):
            delay_ms += self.extra_delay_ms
        if delay_ms > 0:
            threading.Timer(delay_ms / 1000.0, self._raw_sendto, args=(raw, addr)).start()
        else:
            self._raw_sendto(raw, addr)

    def _raw_sendto(self, raw, addr):
        try:
            self.sock.sendto(raw, addr)
        except OSError:
            pass

    def _recv_loop(self):
        while not self.stop_event.is_set():
            try:
                raw, _ = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            self._handle_packet(json.loads(raw.decode("utf-8")))

    def _retransmit_loop(self):
        while not self.stop_event.wait(timeout=0.05):
            to_resend = []
            now = time.monotonic()
            with self.lock:
                r = self.round
                if not r:
                    continue
                for seq, pending in list(r["pending_acks"].items()):
                    pkt = r["sent_packets"][seq]
                    for pid, last_sent in list(pending.items()):
                        if now - last_sent >= RETRANSMIT_TIMEOUT:
                            pending[pid] = now
                            r["retransmissions"] += 1
                            to_resend.append((pkt, r["peers"][pid]))
            for pkt, addr in to_resend:
                self._send_udp(pkt, addr)

    # ------------------------------------------------------------------ recepcao
    def _handle_packet(self, pkt):
        to_send = []
        ptype = pkt["type"]
        rid = pkt["round_id"]

        with self.lock:
            r = self.round
            # Responde ACK para pacotes atrasados de rodadas anteriores (evita deadlock no DONE)
            if r is None or rid != r["round_id"]:
                if rid in self.past_rounds and ptype in STREAM_TYPES:
                    old_id, old_peers = self.past_rounds[rid]
                    sid = pkt["sender_id"]
                    ack = {
                        "type": "ACK",
                        "round_id": rid,
                        "ack_from": old_id,
                        "sender_id": sid,
                        "seq": pkt["seq"],
                    }
                    to_send.append((ack, old_peers[sid]))
            elif ptype == "READY":
                sid = pkt["sender_id"]
                to_send.append(
                    ({"type": "READY_ACK", "round_id": rid, "ack_from": r["my_id"]}, r["peers"][sid])
                )
            elif ptype == "READY_ACK":
                r["ready_acks"].add(pkt["ack_from"])
                if len(r["ready_acks"]) == len(r["peers"]):
                    r["handshake_done"].set()
            elif ptype == "ACK" and pkt["sender_id"] == r["my_id"]:
                seq = pkt["seq"]
                if seq in r["pending_acks"]:
                    r["pending_acks"][seq].pop(pkt["ack_from"], None)
                    if not r["pending_acks"][seq]:
                        del r["pending_acks"][seq]
                if r["done_sent"] and not r["pending_acks"]:
                    r["all_acked"].set()
            elif ptype in STREAM_TYPES:
                sid = pkt["sender_id"]
                seq = pkt["seq"]
                ack = {
                    "type": "ACK",
                    "round_id": rid,
                    "ack_from": r["my_id"],
                    "sender_id": sid,
                    "seq": seq,
                }
                to_send.append((ack, r["peers"][sid]))

                expected = r["expected_seq"][sid]
                if seq < expected:
                    r["duplicates_discarded"] += 1
                elif seq > expected:
                    if seq not in r["holdback"][sid]:
                        r["holdback"][sid][seq] = pkt
                        r["buffered_fifo"] += 1
                else:
                    # Entrega em ordem FIFO estrita, drenando o hold-back buffer
                    r["holdback"][sid][seq] = pkt
                    while r["expected_seq"][sid] in r["holdback"][sid]:
                        cur = r["holdback"][sid].pop(r["expected_seq"][sid])
                        r["expected_seq"][sid] += 1
                        self._on_fifo_deliver(r, cur, to_send)

        for pkt_out, addr in to_send:
            self._send_udp(pkt_out, addr)

    def _on_fifo_deliver(self, r, pkt, to_send):
        """Chamado (com self.lock) para cada pacote entregue em ordem FIFO de seu remetente.
        A estrategia de ordenacao decide o que ja pode ser aplicado a replica."""
        if pkt["type"] == "DATA":
            r["t_fifo"][(pkt["sender_id"], pkt["msg_no"])] = time.time()
        ready, need_ack = r["order"].on_fifo_deliver(pkt)
        for d in ready:
            self._apply(r, d)
        if need_ack:
            # Confirmacao com o meu relogio atual: permite aos demais concluirem que nao
            # recebera de mim nenhuma mensagem com timestamp menor (ordem total).
            to_send.extend(self._prepare_multicast(r, "TS_ACK"))
        if r["order"].finished():
            r["all_done"].set()

    def _apply(self, r, d):
        status = r["book"].apply(d.cmd)
        now = time.time()
        r["applied"].append((d.sender, d.msg_no))
        if d.t_send is not None:
            r["latencies"].append((now - d.t_send) * 1000.0)
        t_fifo = r["t_fifo"].pop((d.sender, d.msg_no), None)
        if t_fifo is not None:
            r["hold_times"].append((now - t_fifo) * 1000.0)
        print(
            f"[{r['ordering']} ts={d.ts:>3}] peer {d.sender} #{d.msg_no:<3} "
            f"{fmt_cmd(d.cmd):<40} -> {status}"
        )

    # ------------------------------------------------------------------ envio
    def _prepare_multicast(self, r, ptype, **fields):
        """Registra (com self.lock) um pacote no fluxo FIFO do remetente e devolve os envios."""
        seq = r["next_seq"]
        r["next_seq"] += 1
        pkt = {
            "type": ptype,
            "round_id": r["round_id"],
            "sender_id": r["my_id"],
            "seq": seq,
            "ts": r["order"].stamp(ptype),  # timestamp de Lamport definido pela estrategia
            **fields,
        }
        now = time.monotonic()
        r["sent_packets"][seq] = pkt
        r["pending_acks"][seq] = {pid: now for pid in range(len(r["peers"]))}
        if ptype == "DONE":
            r["done_sent"] = True
        return [(pkt, addr) for addr in r["peers"]]

    def _multicast(self, ptype, **fields):
        with self.lock:
            out = self._prepare_multicast(self.round, ptype, **fields)
        for pkt, addr in out:
            self._send_udp(pkt, addr)

    # ------------------------------------------------------------------ geracao de ordens
    @staticmethod
    def _gerar_comando(rng, peer_id, k, minhas_ordens):
        """Gera uma ordem aleatoria de um cliente desta corretora. Precos em faixa estreita
        (R$ 24,80 a R$ 25,20) para que compras e vendas de peers diferentes se cruzem."""
        oid = f"p{peer_id}-{k}"
        user = f"p{peer_id}_u{rng.randrange(3)}"
        x = rng.random()
        if minhas_ordens and x < 0.2:
            alvo = rng.choice(list(minhas_ordens))
            return {"op": "CANCELA", "id": alvo, "user": minhas_ordens[alvo]}
        qty = rng.randrange(10, 101, 10)
        side = rng.choice(("COMPRA", "VENDA"))
        minhas_ordens[oid] = user
        if x < 0.3:
            return {"op": f"{side}_MERCADO", "id": oid, "user": user, "qty": qty}
        return {"op": side, "id": oid, "user": user, "qty": qty, "price": rng.randrange(2480, 2521, 5)}

    # ------------------------------------------------------------------ rodada
    def run_round(self, round_id, peer_id, num_msgs, ordering):
        ordering = ordering or self.default_ordering

        # 1. Busca lista atual de peers no GroupManager via gRPC
        with grpc.insecure_channel(self.gm_addr) as ch:
            resp = rpc.GroupManagerStub(ch).ListPeers(pb.Empty(), timeout=5)
            peers = [(p.ip, p.udp_port) for p in resp.peers]

        n_peers = len(peers)
        with self.lock:
            self.round = {
                "round_id": round_id,
                "my_id": peer_id,
                "peers": peers,
                "ordering": ordering,
                "ready_acks": set(),
                "handshake_done": threading.Event(),
                "next_seq": 0,
                "sent_packets": {},
                "pending_acks": {},
                "done_sent": False,
                "all_acked": threading.Event(),
                "expected_seq": {i: 0 for i in range(n_peers)},
                "holdback": {i: {} for i in range(n_peers)},
                "all_done": threading.Event(),
                # Camada de ordenacao (Parte 3): "fifo" ou "total" (Lamport)
                "order": make_strategy(ordering, peer_id, n_peers),
                # Aplicacao: replica do livro de ofertas
                "book": OrderBook(),
                "applied": [],
                "latencies": [],  # ms entre o envio do DATA e sua aplicacao nesta replica
                "hold_times": [],  # ms entre a entrega FIFO e a aplicacao (espera da ordem total)
                "t_fifo": {},
                "retransmissions": 0,
                "buffered_fifo": 0,
                "duplicates_discarded": 0,
            }
            self.past_rounds[round_id] = (peer_id, peers)
            r = self.round
        with self.stats_lock:
            self.packets_sent.clear()
        t_start = time.time()

        # 2. Handshake confiavel (READY / READY_ACK)
        while not r["handshake_done"].is_set() and not self.stop_event.is_set():
            with self.lock:
                faltantes = [i for i in range(n_peers) if i not in r["ready_acks"]]
            for i in faltantes:
                self._send_udp({"type": "READY", "round_id": round_id, "sender_id": peer_id}, peers[i])
            r["handshake_done"].wait(timeout=0.15)

        print(f"Peer {peer_id}: handshake concluido com {n_peers} peers (ordenacao: {ordering}).")

        # 3. Multicast das ordens dos clientes desta corretora + marcador DONE
        rng = random.Random(None if self.seed is None else self.seed * 1000 + round_id * 100 + peer_id)
        minhas_ordens = {}
        for k in range(num_msgs):
            time.sleep(random.uniform(0.01, 0.08))
            cmd = self._gerar_comando(rng, peer_id, k, minhas_ordens)
            self._multicast("DATA", msg_no=k, cmd=cmd, t_send=time.time())
        self._multicast("DONE")

        # 4. Aguarda aplicar tudo (DONE de todos) e ACK de tudo que enviou
        r["all_done"].wait()
        r["all_acked"].wait()
        duration_ms = (time.time() - t_start) * 1000.0
        with self.stats_lock:
            packets_sent = dict(self.packets_sent)

        # 5. Salva log local e envia ao ComparisonServer via gRPC
        book = r["book"]
        state_hash = book.state_hash()
        with open(f"logfile{peer_id}.log", "w", encoding="utf-8") as f:
            f.write(f"ordenacao={ordering} hash={state_hash}\n")
            f.write(f"aplicadas={r['applied']}\n")
            f.write(f"negocios={book.trades}\n")
            f.write(f"livro_final={book.snapshot()}\n")
            f.write(f"pacotes_enviados={packets_sent}\n")

        log_msg = pb.PeerLog(
            round_id=round_id,
            peer_id=peer_id,
            messages=[pb.MessageRecord(sender_id=s, seq=seq) for s, seq in r["applied"]],
            retransmissions=r["retransmissions"],
            buffered_fifo=r["buffered_fifo"],
            duplicates_discarded=r["duplicates_discarded"],
            ordering=ordering,
            state_hash=state_hash,
            trades=[
                pb.Trade(buyer=b, seller=s, qty=q, price=p, buy_id=bid, sell_id=sid)
                for b, s, q, p, bid, sid in book.trades
            ],
            resting_orders=len(book.resting),
            packets_sent=packets_sent,
            latency_avg_ms=_mean(r["latencies"]),
            latency_p95_ms=_p95(r["latencies"]),
            latency_max_ms=max(r["latencies"], default=0.0),
            hold_avg_ms=_mean(r["hold_times"]),
            round_duration_ms=duration_ms,
            book_ok=book.check_invariants(),
        )
        with grpc.insecure_channel(self.cs_addr) as ch:
            rpc.ComparisonStub(ch).SubmitLog(log_msg, timeout=10)
        print(
            f"Peer {peer_id}: rodada {round_id} concluida - {len(book.trades)} negocios, "
            f"hash {state_hash[:12]}. Log enviado."
        )

    def register(self):
        with grpc.insecure_channel(self.gm_addr) as ch:
            resp = rpc.GroupManagerStub(ch).Register(
                pb.PeerInfo(ip=self.host, rpc_port=self.rpc_port, udp_port=self.udp_port),
                timeout=5,
            )
            print(f"Registrado no GroupManager: {resp.message}")

    def unregister(self):
        try:
            with grpc.insecure_channel(self.gm_addr) as ch:
                rpc.GroupManagerStub(ch).Unregister(
                    pb.PeerInfo(ip=self.host, rpc_port=self.rpc_port, udp_port=self.udp_port),
                    timeout=3,
                )
        except grpc.RpcError:
            pass

    def close(self):
        self.stop_event.set()
        self.unregister()
        self.sock.close()


def _mean(xs):
    return statistics.fmean(xs) if xs else 0.0


def _p95(xs):
    if not xs:
        return 0.0
    ys = sorted(xs)
    return ys[min(len(ys) - 1, int(round(0.95 * (len(ys) - 1))))]


class PeerControlServicer(rpc.PeerControlServicer):
    def __init__(self, peer):
        self.peer = peer

    def StartRound(self, request, context):
        threading.Thread(
            target=self.peer.run_round,
            args=(request.round_id, request.peer_id, request.num_msgs, request.ordering),
            daemon=True,
        ).start()
        return pb.Ack(ok=True, message=f"Rodada {request.round_id} iniciada")

    def Shutdown(self, request, context):
        print("Shutdown recebido.")
        self.peer.stop_event.set()
        return pb.Ack(ok=True, message="Encerrando peer")


def main():
    parser = argparse.ArgumentParser(description="Peer MPComm - Livro de ofertas replicado")
    parser.add_argument("--gm-addr", default=f"{GROUPMNGR_ADDR}:{GROUPMNGR_PORT}")
    parser.add_argument("--cs-addr", default=f"{SERVER_ADDR}:{SERVER_PORT}")
    parser.add_argument("--host", default=None, help="IP anunciado ao GroupManager")
    parser.add_argument("--rpc-port", type=int, default=PEER_RPC_PORT)
    parser.add_argument("--udp-port", type=int, default=PEER_UDP_PORT)
    parser.add_argument("--drop-rate", type=float, default=0.0, help="Taxa simulada de perda [0..1)")
    parser.add_argument("--max-delay-ms", type=int, default=0, help="Atraso maximo simulado em ms")
    parser.add_argument(
        "--extra-delay-ms",
        type=int,
        default=0,
        help="Latencia fixa somada aos envios para outros peers (emula outra regiao)",
    )
    parser.add_argument(
        "--ordering",
        choices=sorted(STRATEGIES),
        default="total",
        help="Ordenacao usada se o ComparisonServer nao especificar uma na rodada",
    )
    parser.add_argument("--seed", type=int, default=None, help="Semente para gerar as ordens")
    args = parser.parse_args()

    peer = ReplicatedOrderBookPeer(args)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    rpc.add_PeerControlServicer_to_server(PeerControlServicer(peer), server)
    server.add_insecure_port(f"0.0.0.0:{args.rpc_port}")
    server.start()

    peer.register()
    print(f"Peer ativo em {peer.host} (gRPC:{peer.rpc_port}, UDP:{peer.udp_port})")

    try:
        while not peer.stop_event.wait(timeout=0.5):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        peer.close()
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
