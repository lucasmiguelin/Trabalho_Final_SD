import argparse
import json
import statistics
import threading
import time
from collections import Counter
from concurrent import futures

import grpc

import mpcomm_pb2 as pb
import mpcomm_pb2_grpc as rpc
from constMP import GROUPMNGR_ADDR, GROUPMNGR_PORT, SERVER_PORT
from orderbook import fmt_price
from ordering import STRATEGIES

# Tipos de pacote que existem so para coordenar/garantir entrega (nao carregam comandos)
CONTROL_TYPES = ("TS_ACK", "ACK", "READY", "READY_ACK", "DONE")


class ComparisonServicer(rpc.ComparisonServicer):
    def __init__(self):
        self.cond = threading.Condition()
        self.logs = {}  # round_id -> {peer_id: PeerLog}

    def prepare_round(self, round_id):
        with self.cond:
            self.logs[round_id] = {}

    def SubmitLog(self, request, context):
        with self.cond:
            self.logs.setdefault(request.round_id, {})[request.peer_id] = request
            self.cond.notify_all()
        print(f"Log recebido do peer {request.peer_id} ({len(request.messages)} msgs)")
        return pb.Ack(ok=True, message="Log recebido")

    def wait_logs(self, round_id, total_peers, timeout=None):
        with self.cond:
            self.cond.wait_for(
                lambda: len(self.logs.get(round_id, {})) >= total_peers, timeout=timeout
            )
            return dict(self.logs.get(round_id, {}))


def verificar_resultados(logs, n_msgs):
    peer_ids = sorted(logs.keys())
    n_peers = len(peer_ids)
    esperadas = {(s, seq) for s in range(n_peers) for seq in range(n_msgs)}

    perdidas = 0
    duplicatas = 0
    erros_fifo = 0
    retx = 0
    buf_fifo = 0
    dup_desc = 0

    for pid in peer_ids:
        log = logs[pid]
        entregues = [(m.sender_id, m.seq) for m in log.messages]
        perdidas += len(esperadas - set(entregues))
        duplicatas += len(entregues) - len(set(entregues))

        # Checa ordem FIFO por remetente: 0, 1, 2, ..., n_msgs - 1
        ultimo_seq = {}
        for sender_id, seq in entregues:
            if seq != ultimo_seq.get(sender_id, -1) + 1:
                erros_fifo += 1
            ultimo_seq[sender_id] = seq

        retx += log.retransmissions
        buf_fifo += log.buffered_fifo
        dup_desc += log.duplicates_discarded

    # Comparacao de ordem global entre todos os peers (metrica original corrigida)
    fora_ordem_global = 0
    if n_peers >= 2:
        seqs = [[(m.sender_id, m.seq) for m in logs[pid].messages] for pid in peer_ids]
        for j in range(min(len(s) for s in seqs)):
            if any(seqs[i][j] != seqs[0][j] for i in range(1, n_peers)):
                fora_ordem_global += 1

    seqs = {pid: [(m.sender_id, m.seq) for m in logs[pid].messages] for pid in peer_ids}
    mesma_sequencia = all(seqs[pid] == seqs[peer_ids[0]] for pid in peer_ids)

    print("\n--- Resultado da Rodada ---")
    print(f"Peers: {n_peers} | Msgs/peer: {n_msgs} | Esperado/peer: {n_peers * n_msgs}")
    print(f"Mensagens perdidas         : {perdidas}")
    print(f"Duplicatas entregues       : {duplicatas}")
    print(f"Violacoes de ordem FIFO    : {erros_fifo}")
    print(f"Divergencias ordem global  : {fora_ordem_global} / {n_peers * n_msgs}")
    print(f"Sequencia aplicada identica: {'SIM' if mesma_sequencia else 'NAO'}")
    print(
        f"Stats UDP -> retransmissoes={retx}, retidas_fifo={buf_fifo}, "
        f"duplicatas_descartadas={dup_desc}"
    )
    consistente = verificar_replicas(logs, peer_ids)
    custo = relatorio_custo(logs, peer_ids, n_msgs)
    return {
        "ordering": logs[peer_ids[0]].ordering,
        "peers": n_peers,
        "msgs_por_peer": n_msgs,
        "perdidas": perdidas,
        "duplicatas": duplicatas,
        "violacoes_fifo": erros_fifo,
        "divergencias_ordem_global": fora_ordem_global,
        "sequencia_identica": mesma_sequencia,
        "consistente": consistente,
        "livro_ok": all(logs[pid].book_ok for pid in peer_ids),
        "negocios": [len(logs[pid].trades) for pid in peer_ids],
        **custo,
    }


def relatorio_custo(logs, peer_ids, n_msgs):
    """Custo da coordenacao: quantos pacotes cada comando custou e quanto ele esperou."""
    total = Counter()
    for pid in peer_ids:
        total.update(dict(logs[pid].packets_sent))
    n_cmds = max(1, len(peer_ids) * n_msgs)
    controle = sum(total[t] for t in CONTROL_TYPES)
    lat_avg = statistics.fmean(logs[pid].latency_avg_ms for pid in peer_ids)
    lat_p95 = max(logs[pid].latency_p95_ms for pid in peer_ids)
    hold = statistics.fmean(logs[pid].hold_avg_ms for pid in peer_ids)
    dur = max(logs[pid].round_duration_ms for pid in peer_ids)

    print("\n--- Custo da coordenacao ---")
    print("Pacotes UDP enviados : " + ", ".join(f"{t}={total[t]}" for t in sorted(total)))
    print(
        f"Por comando          : {sum(total.values()) / n_cmds:.1f} pacotes no total, "
        f"{total['TS_ACK'] / n_cmds:.1f} TS_ACK"
    )
    print(
        f"Latencia envio->aplic: media {lat_avg:.0f} ms | p95 {lat_p95:.0f} ms | "
        f"espera na fila apos FIFO {hold:.0f} ms | rodada {dur / 1000:.1f} s\n"
    )
    return {
        "pacotes": dict(total),
        "pacotes_por_comando": sum(total.values()) / n_cmds,
        "controle_por_comando": controle / n_cmds,
        "ts_ack_por_comando": total["TS_ACK"] / n_cmds,
        "latencia_media_ms": lat_avg,
        "latencia_p95_ms": lat_p95,
        "espera_fila_ms": hold,
        "duracao_rodada_s": dur / 1000,
    }


def fmt_trade(t):
    return f"{t.buyer} compra {t.qty} de {t.seller} @ {fmt_price(t.price)} ({t.buy_id}/{t.sell_id})"


def verificar_replicas(logs, peer_ids):
    """Consistencia da aplicacao: todas as replicas do livro de ofertas devem ter
    fechado exatamente os mesmos negocios e terminado com o mesmo livro."""
    ref = logs[peer_ids[0]]
    print(f"\n--- Livro de ofertas replicado (ordenacao: {ref.ordering}) ---")
    for pid in peer_ids:
        log = logs[pid]
        print(
            f"Peer {pid}: {len(log.trades):>3} negocios | {log.resting_orders:>3} ordens no livro | "
            f"hash {log.state_hash[:16]}"
        )

    for pid in peer_ids:
        if not logs[pid].book_ok:
            print(f"ATENCAO: invariantes do livro violados na replica do peer {pid}")

    divergentes = [pid for pid in peer_ids if logs[pid].state_hash != ref.state_hash]
    if not divergentes:
        print("Replicas CONSISTENTES: mesmo estado em todas.")
        for t in list(ref.trades)[:5]:
            print(f"  {fmt_trade(t)}")
        if len(ref.trades) > 5:
            print(f"  ... (+{len(ref.trades) - 5} negocios)")
        return True

    print(f"Replicas DIVERGENTES: peers {divergentes} diferem do peer {peer_ids[0]}.")
    for pid in divergentes:
        a, b = list(ref.trades), list(logs[pid].trades)
        i = next((k for k in range(min(len(a), len(b))) if a[k] != b[k]), min(len(a), len(b)))
        print(f"  Primeiro negocio divergente (indice {i}):")
        print(f"    peer {peer_ids[0]}: {fmt_trade(a[i]) if i < len(a) else '(nenhum)'}")
        print(f"    peer {pid}: {fmt_trade(b[i]) if i < len(b) else '(nenhum)'}")
    return False


def listar_peers(gm_addr):
    with grpc.insecure_channel(gm_addr) as ch:
        return list(rpc.GroupManagerStub(ch).ListPeers(pb.Empty(), timeout=5).peers)


def encerrar_sistema(gm_addr, peers):
    for peer in peers:
        try:
            with grpc.insecure_channel(f"{peer.ip}:{peer.rpc_port}") as ch:
                rpc.PeerControlStub(ch).Shutdown(pb.Empty(), timeout=5)
        except grpc.RpcError:
            pass
    try:
        with grpc.insecure_channel(gm_addr) as ch:
            rpc.GroupManagerStub(ch).Stop(pb.Empty(), timeout=5)
    except grpc.RpcError:
        pass


def executar_rodada(servicer, gm_addr, round_id, n_msgs, ordering, timeout=None):
    peers = listar_peers(gm_addr)
    if not peers:
        print("Nenhum peer registrado no GroupManager.")
        return None
    servicer.prepare_round(round_id)
    for peer_id, peer in enumerate(peers):
        with grpc.insecure_channel(f"{peer.ip}:{peer.rpc_port}") as ch:
            resp = rpc.PeerControlStub(ch).StartRound(
                pb.StartRequest(round_id=round_id, peer_id=peer_id, num_msgs=n_msgs, ordering=ordering),
                timeout=5,
            )
            print(f"Peer {peer_id} ({peer.ip}:{peer.rpc_port}): {resp.message}")

    print("Aguardando logs dos peers...")
    logs = servicer.wait_logs(round_id, len(peers), timeout=timeout)
    if len(logs) < len(peers):
        print(f"Tempo esgotado: so {len(logs)} de {len(peers)} logs recebidos.")
        return None
    return verificar_resultados(logs, n_msgs)


def aguardar_peers(gm_addr, n, timeout=30):
    limite = time.time() + timeout
    while time.time() < limite:
        try:
            if len(listar_peers(gm_addr)) >= n:
                return True
        except grpc.RpcError:
            pass
        time.sleep(0.3)
    return False


def modo_lote(servicer, args):
    """Executa uma lista fixa de rodadas sem interacao (usado por experimento.py)."""
    if args.wait_peers and not aguardar_peers(args.gm_addr, args.wait_peers):
        raise SystemExit(f"Menos de {args.wait_peers} peers registrados.")
    resultados = []
    for round_id, item in enumerate(args.rounds.split(","), start=1):
        n_txt, *modo = item.split()
        ordering = modo[0] if modo else args.ordering
        res = executar_rodada(servicer, args.gm_addr, round_id, int(n_txt), ordering, timeout=180)
        resultados.append(res)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(resultados, f, indent=2)
    encerrar_sistema(args.gm_addr, listar_peers(args.gm_addr))


def main():
    parser = argparse.ArgumentParser(description="ComparisonServer (gRPC)")
    parser.add_argument("--port", type=int, default=SERVER_PORT)
    parser.add_argument("--gm-addr", default=f"{GROUPMNGR_ADDR}:{GROUPMNGR_PORT}")
    parser.add_argument(
        "--ordering", choices=sorted(STRATEGIES), default="total", help="Ordenacao padrao das rodadas"
    )
    parser.add_argument(
        "--rounds",
        default=None,
        help="Modo lote: rodadas separadas por virgula, ex.: '20 fifo,20 total'. Encerra tudo ao final",
    )
    parser.add_argument("--json", default=None, help="Modo lote: grava os resultados neste arquivo")
    parser.add_argument("--wait-peers", type=int, default=0, help="Modo lote: espera N peers registrados")
    args = parser.parse_args()

    servicer = ComparisonServicer()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    rpc.add_ComparisonServicer_to_server(servicer, server)
    server.add_insecure_port(f"0.0.0.0:{args.port}")
    server.start()
    print(f"ComparisonServer ativo na porta {args.port}")

    if args.rounds:
        try:
            modo_lote(servicer, args)
        finally:
            server.stop(grace=1).wait()
        return

    opcoes = "|".join(sorted(STRATEGIES))
    round_id = 0
    try:
        while True:
            entrada = input(f"Ordens por peer [{opcoes}] (ex.: '20' ou '20 fifo'; 0 encerra): ").split()
            if not entrada:
                continue
            n_msgs = int(entrada[0])
            ordering = entrada[1].lower() if len(entrada) > 1 else args.ordering
            if ordering not in STRATEGIES:
                print(f"Ordenacao invalida: use uma de {sorted(STRATEGIES)}.")
                continue

            if n_msgs == 0:
                encerrar_sistema(args.gm_addr, listar_peers(args.gm_addr))
                break

            round_id += 1
            executar_rodada(servicer, args.gm_addr, round_id, n_msgs, ordering)
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
