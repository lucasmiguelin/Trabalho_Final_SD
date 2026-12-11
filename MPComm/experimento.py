"""Experimento automatizado da Parte 3: eficacia e custo da ordem total.

Sobe o sistema distribuido completo na maquina local (GroupManager, N peers e o
ComparisonServer em modo lote), executa rodadas alternando as estrategias "fifo" e
"total" em varios cenarios de rede e consolida os resultados em
resultados/resultados.md e resultados/resultados.csv.

Uso:
    python3 experimento.py                 # todos os cenarios, 3 repeticoes, 20 ordens/peer
    python3 experimento.py --reps 5 --msgs 30
    python3 experimento.py --cenarios lan,regioes
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import time

AQUI = os.path.dirname(os.path.abspath(__file__))

# nome: (descricao, n_peers, drop_rate, max_delay_ms, {indice_peer: extra_delay_ms})
CENARIOS = {
    "lan": ("LAN sem falhas", 3, 0.0, 0, {}),
    "perda10": ("10% de perda, atraso ate 100 ms", 3, 0.10, 100, {}),
    "perda20": ("20% de perda, atraso ate 200 ms, 5 peers", 5, 0.20, 200, {}),
    "regioes": ("2 regioes: 2 de 4 peers com +150 ms", 4, 0.05, 20, {2: 150, 3: 150}),
}


def rodar_cenario(nome, cfg, reps, msgs, porta_base, saida_dir):
    desc, n, drop, delay, extras = cfg
    gm_port, cs_port = porta_base, porta_base + 1
    py = sys.executable
    procs = []
    logs = open(os.path.join(saida_dir, f"{nome}.log"), "w")
    try:
        procs.append(subprocess.Popen([py, "GroupMngr.py", "--port", str(gm_port)],
                                      cwd=AQUI, stdout=logs, stderr=subprocess.STDOUT))
        time.sleep(1.0)
        for i in range(n):
            cmd = [py, "peerCommunicatorUDP.py",
                   "--gm-addr", f"127.0.0.1:{gm_port}", "--cs-addr", f"127.0.0.1:{cs_port}",
                   "--host", "127.0.0.1",
                   "--rpc-port", str(porta_base + 10 + i), "--udp-port", str(porta_base + 50 + i),
                   "--drop-rate", str(drop), "--max-delay-ms", str(delay),
                   "--extra-delay-ms", str(extras.get(i, 0)), "--seed", str(porta_base + i)]
            procs.append(subprocess.Popen(cmd, cwd=AQUI, stdout=subprocess.DEVNULL,
                                          stderr=logs))
        rodadas = ",".join(f"{msgs} {modo}" for _ in range(reps) for modo in ("fifo", "total"))
        json_path = os.path.join(saida_dir, f"{nome}.json")
        subprocess.run([py, "comparisonServer.py", "--port", str(cs_port),
                        "--gm-addr", f"127.0.0.1:{gm_port}", "--rounds", rodadas,
                        "--wait-peers", str(n), "--json", json_path],
                       cwd=AQUI, stdout=logs, stderr=subprocess.STDOUT, timeout=900, check=True)
        with open(json_path, encoding="utf-8") as f:
            return json.load(f)
    finally:
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        logs.close()


def resumir(nome, cfg, resultados):
    linhas = []
    for modo in ("fifo", "total"):
        rs = [r for r in resultados if r and r["ordering"] == modo]
        if not rs:
            continue
        media = lambda k: statistics.fmean(r[k] for r in rs)
        linhas.append({
            "cenario": nome,
            "descricao": cfg[0],
            "peers": cfg[1],
            "ordenacao": modo,
            "rodadas": len(rs),
            "replicas_consistentes": f"{sum(r['consistente'] for r in rs)}/{len(rs)}",
            "divergencias_ordem_global": round(media("divergencias_ordem_global"), 1),
            "comandos_por_rodada": rs[0]["peers"] * rs[0]["msgs_por_peer"],
            "perdas_ou_violacoes_fifo": sum(r["perdidas"] + r["violacoes_fifo"] for r in rs),
            "livro_ok": all(r["livro_ok"] for r in rs),
            "pacotes_por_comando": round(media("pacotes_por_comando"), 1),
            "ts_ack_por_comando": round(media("ts_ack_por_comando"), 1),
            "latencia_media_ms": round(media("latencia_media_ms"), 1),
            "latencia_p95_ms": round(media("latencia_p95_ms"), 1),
            "espera_fila_ms": round(media("espera_fila_ms"), 1),
        })
    return linhas


def escrever_tabela(linhas, path, reps, msgs):
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"# Resultados do experimento (Parte 3)\n\n")
        f.write(f"{reps} repeticoes por estrategia e cenario, {msgs} ordens por peer em cada rodada.\n\n")
        f.write("| Cenario | Ordenacao | Replicas consistentes | Divergencias na ordem global "
                "| Pacotes/comando | TS_ACK/comando | Latencia media | Latencia p95 "
                "| Espera na fila |\n")
        f.write("|---|---|---|---|---|---|---|---|---|\n")
        for l in linhas:
            f.write(
                f"| {l['descricao']} | `{l['ordenacao']}` | {l['replicas_consistentes']} "
                f"| {l['divergencias_ordem_global']} / {l['comandos_por_rodada']} "
                f"| {l['pacotes_por_comando']} | {l['ts_ack_por_comando']} "
                f"| {l['latencia_media_ms']} ms | {l['latencia_p95_ms']} ms "
                f"| {l['espera_fila_ms']} ms |\n"
            )
        f.write("\nEm todas as rodadas: perdas ou violacoes FIFO = "
                f"{sum(l['perdas_ou_violacoes_fifo'] for l in linhas)}; invariantes do livro "
                f"respeitados = {'sim' if all(l['livro_ok'] for l in linhas) else 'NAO'}.\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--msgs", type=int, default=20)
    parser.add_argument("--cenarios", default=",".join(CENARIOS))
    args = parser.parse_args()

    saida_dir = os.path.join(AQUI, "resultados")
    os.makedirs(saida_dir, exist_ok=True)
    linhas = []
    for idx, nome in enumerate(args.cenarios.split(",")):
        cfg = CENARIOS[nome]
        print(f"[{nome}] {cfg[0]} ...", flush=True)
        t0 = time.time()
        res = rodar_cenario(nome, cfg, args.reps, args.msgs, 7000 + 100 * idx, saida_dir)
        linhas += resumir(nome, cfg, res)
        print(f"[{nome}] concluido em {time.time() - t0:.0f} s", flush=True)

    with open(os.path.join(saida_dir, "resultados.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas[0]))
        w.writeheader()
        w.writerows(linhas)
    escrever_tabela(linhas, os.path.join(saida_dir, "resultados.md"), args.reps, args.msgs)
    with open(os.path.join(saida_dir, "resultados.md"), encoding="utf-8") as f:
        print(f.read())


if __name__ == "__main__":
    main()
