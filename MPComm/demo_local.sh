#!/usr/bin/env bash
# Sobe GroupManager + N peers na maquina local para a demonstracao (Parte 3).
# Depois, em outro terminal:  python3 comparisonServer.py
#   e digite, por exemplo:  20 fifo   (replicas divergem)
#                           20 total  (replicas consistentes)
#                           0         (encerra tudo)
#
# Uso: ./demo_local.sh [N_PEERS] [DROP_RATE] [MAX_DELAY_MS] [EXTRA_DELAY_MS_DA_REGIAO_REMOTA]
#   Exemplo: ./demo_local.sh 4 0.1 100 150
#   (com 4 peers, os dois ultimos ficam na "regiao remota" com +150 ms)
set -euo pipefail
cd "$(dirname "$0")"

N=${1:-3}
DROP=${2:-0.2}
DELAY=${3:-200}
REMOTA=${4:-0}

[ -f mpcomm_pb2.py ] || python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mpcomm.proto

python3 GroupMngr.py > groupmngr.log 2>&1 &
PIDS=($!)
sleep 1
for ((i = 0; i < N; i++)); do
  EXTRA=0
  if [ "$REMOTA" -gt 0 ] && [ $i -ge $((N / 2)) ]; then EXTRA=$REMOTA; fi
  python3 peerCommunicatorUDP.py --rpc-port $((5700 + i)) --udp-port $((6790 + i)) \
    --drop-rate "$DROP" --max-delay-ms "$DELAY" --extra-delay-ms "$EXTRA" > "peer$i.log" 2>&1 &
  PIDS+=($!)
  echo "peer $i: gRPC $((5700 + i)), UDP $((6790 + i)), latencia extra ${EXTRA} ms -> peer$i.log"
done
trap 'kill "${PIDS[@]}" 2>/dev/null' INT TERM
echo "Sistema no ar. Rode 'python3 comparisonServer.py' em outro terminal (Ctrl+C aqui encerra)."
wait
