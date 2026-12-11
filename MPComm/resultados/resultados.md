# Resultados do experimento (Parte 3)

5 repeticoes por estrategia e cenario, 20 ordens por peer em cada rodada.

| Cenario | Ordenacao | Replicas consistentes | Divergencias na ordem global | Pacotes/comando | TS_ACK/comando | Latencia media | Latencia p95 | Espera na fila |
|---|---|---|---|---|---|---|---|---|
| LAN sem falhas | `fifo` | 5/5 | 0.4 / 60 | 6.6 | 0.0 | 0.2 ms | 0.4 ms | 0.0 ms |
| LAN sem falhas | `total` | 5/5 | 0.0 / 60 | 17.0 | 5.2 | 0.4 ms | 0.6 ms | 0.2 ms |
| 10% de perda, atraso ate 100 ms | `fifo` | 0/5 | 55.0 / 60 | 7.7 | 0.0 | 141.7 ms | 461.0 ms | 0.0 ms |
| 10% de perda, atraso ate 100 ms | `total` | 5/5 | 0.0 / 60 | 17.3 | 5.1 | 314.8 ms | 597.6 ms | 120.1 ms |
| 20% de perda, atraso ate 200 ms, 5 peers | `fifo` | 0/5 | 99.2 / 100 | 17.9 | 0.0 | 322.0 ms | 950.4 ms | 0.0 ms |
| 20% de perda, atraso ate 200 ms, 5 peers | `total` | 5/5 | 0.0 / 100 | 50.4 | 18.0 | 679.2 ms | 1167.1 ms | 239.3 ms |
| 2 regioes: 2 de 4 peers com +150 ms | `fifo` | 0/5 | 78.0 / 80 | 10.8 | 0.0 | 119.6 ms | 424.6 ms | 0.0 ms |
| 2 regioes: 2 de 4 peers com +150 ms | `total` | 5/5 | 0.0 / 80 | 31.8 | 10.8 | 347.6 ms | 676.9 ms | 164.5 ms |

Em todas as rodadas: perdas ou violacoes FIFO = 0; invariantes do livro respeitados = sim.
