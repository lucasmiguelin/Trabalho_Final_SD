# Trabalho Final de Sistemas Distribuídos — MPComm (Partes 1, 2 e 3)

Disciplina de Sistemas Distribuídos — Instituto de Informática (INF/UFG), Prof. Fábio Moreira Costa.

**Integrantes:** Júlio César Araújo Silva · Lucas Miguel Jacobina Teixeira · Pedro Santana Naves

Evolução do sistema de comunicação multicast [`MPComm`](https://github.com/professorfabio/MPComm). O sistema original mostra como a falta de ordenação de mensagens quebra um sistema que escala geograficamente. Aqui ele vira um **livro de ofertas replicado** (o motor de casamento de uma bolsa de valores), cujas réplicas ficam consistentes graças a um **multicast totalmente ordenado**.

> 📄 A documentação completa (funcionalidades, arquitetura, detalhes de implementação, verificação e como executar) está em **[`MPComm/README.md`](MPComm/README.md)**.
>
> 🎥 **Vídeo de demonstração:** _(adicionar o link aqui)_ · 🖥️ [Saída real de uma execução](MPComm/README.md#5-saída-real-de-uma-execução) · 🔀 [Fluxo de uma rodada](MPComm/README.md#fluxo-de-uma-rodada-caso-de-uso)

## Partes do trabalho

O histórico preserva os commits originais de cada integrante, e o link de cada parte abre o código exatamente como estava na entrega dela.

| Parte | O que foi feito | Código da parte | Repositório original |
| :--- | :--- | :--- | :--- |
| 1a | Sockets TCP do plano de controle trocados por **RPC (gRPC)**, com comparação de vantagens e desvantagens | [`a75b66e`](../../tree/a75b66e) | [pedrosnaves/Trabalho_Final_SD](https://github.com/pedrosnaves/Trabalho_Final_SD) |
| 1b | Multicast **UDP confiável** (ACK + retransmissão) com **ordem FIFO** por remetente | [`a75b66e`](../../tree/a75b66e) | idem |
| 2 | Aplicação: **livro de ofertas replicado**, em que a ordem das mensagens decide quem fecha cada negócio | [`4943ca4`](../../tree/4943ca4) | [JulioCesarAraujo/Trabalho_Final_SD](https://github.com/JulioCesarAraujo/Trabalho_Final_SD) |
| **3** | **Coordenação por ordem total** (relógios de Lamport, Cap. 5) como camada própria, com **verificação da consistência das réplicas**: testes com rede simulada, verificação em execução e experimento em 4 cenários | [`main`](../../tree/main) | este repositório |

## Arquitetura em uma figura

```text
 GroupManager (gRPC) ◀── registro/lista ──▶ Peers ◀── StartRound / SubmitLog ──▶ ComparisonServer (gRPC)
                                              │
              cada peer:  Aplicação     orderbook.py   réplica do livro de ofertas
                          Coordenação   ordering.py    fifo | total (Lamport)        ◀ Parte 3
                          Transporte    UDP confiável + FIFO (ACK, retransmissão)    ◀ Parte 1b
                                              │
                                multicast UDP entre todos os peers
```

## Resultado principal (Parte 3)

Experimento com 5 rodadas por cenário (`MPComm/experimento.py`):

| Cenário | `fifo` (sem coordenação) | `total` (Lamport) |
| :--- | :--- | :--- |
| LAN sem falhas, 3 peers | 5/5 réplicas consistentes | 5/5 consistentes |
| 10% de perda, atraso ≤ 100 ms, 3 peers | **0/5** | **5/5** |
| 20% de perda, atraso ≤ 200 ms, 5 peers | **0/5** | **5/5** |
| 2 regiões (2 de 4 peers com +150 ms) | **0/5** | **5/5** |

O custo da consistência é de aproximadamente **2N² pacotes por comando** (contra 2N sem coordenação) e de **2 a 3 vezes mais latência**. Esses números são a linha de base para o mecanismo mais leve da Parte 4.

## Execução rápida

```bash
cd MPComm
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mpcomm.proto

bash demo_local.sh 4 0.1 100 150       # terminal 1: GroupManager + 4 peers (2 "remotos")
python3 comparisonServer.py            # terminal 2: digite "20 fifo", depois "20 total", e "0" para sair

python3 -m unittest test_total_order test_orderbook -v   # testes (também rodam no GitHub Actions)
python3 experimento.py --reps 5 --msgs 20                # regenera MPComm/resultados/
```
