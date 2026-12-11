# MPComm — Trabalho Final de Sistemas Distribuídos — Parte 3

**Coordenação baseada em ordenação total de mensagens** para manter consistentes as réplicas de um livro de ofertas.

Este repositório reúne as Partes 1, 2 e 3 (com o histórico original de cada uma) e evolui o código-base [`MPComm`](https://github.com/professorfabio/MPComm) ao longo das partes do trabalho:

| Parte | Conteúdo | Entrega |
| :--- | :--- | :--- |
| 1a | Sockets TCP do plano de controle trocados por **RPC (gRPC)** | [Parte 1](https://github.com/pedrosnaves/Trabalho_Final_SD) |
| 1b | Multicast **UDP confiável** (ACK + retransmissão) com **ordem FIFO** | [Parte 1](https://github.com/pedrosnaves/Trabalho_Final_SD) |
| 2 | Aplicação: **livro de ofertas replicado** (bolsa de valores) | [Parte 2](https://github.com/JulioCesarAraujo/Trabalho_Final_SD) |
| **3** | **Mecanismo de coordenação por ordem total (relógios de Lamport, Cap. 5)** e **verificação da consistência das réplicas** | este repositório |

O que a Parte 3 acrescenta:

1. Uma **camada de coordenação separada** (`ordering.py`), independente de rede. Ela implementa o multicast totalmente ordenado com relógios de Lamport e mantém a estratégia `fifo` como contraprova.
2. **Verificação por simulação** (`test_total_order.py`). Em 1.000+ intercalações aleatórias da rede, as réplicas aplicam a mesma sequência, que respeita a ordem FIFO e a causalidade.
3. **Verificação em execução** no `ComparisonServer`. Ele compara a sequência aplicada, o hash do estado e os invariantes do livro, e mede o custo da coordenação: pacotes por tipo, latência e tempo de espera na fila.
4. **Experimento automatizado** (`experimento.py`) com quatro cenários de rede, incluindo uma emulação de **duas regiões geográficas**, o problema original do MPComm.

🎥 **Vídeo de demonstração:** _(adicionar o link aqui)_

### Parte 2 × Parte 3: o que mudou

A Parte 2 já trazia um protótipo de ordem total embutido no peer, só para demonstrar a aplicação. A Parte 3 transforma esse protótipo num mecanismo de coordenação próprio, mostra que ele funciona e mede o seu custo:

| Aspecto | Parte 2 | Parte 3 |
| :--- | :--- | :--- |
| Onde está a ordem total | Misturada ao transporte UDP dentro de `peerCommunicatorUDP.py` | Camada própria em `ordering.py` (padrão *Strategy*), sem sockets nem gRPC |
| Como trocar de mecanismo | `if ordering == "fifo"` espalhado pelo peer | Registrar uma classe em `STRATEGIES` (é assim que a Parte 4 vai entrar) |
| Verificação da consistência | Hash do estado ao fim da rodada | Hash + **sequência aplicada idêntica** + **invariantes do livro**, em toda rodada |
| Testes do mecanismo | Nenhum (só o exemplo do livro em `test_orderbook.py`) | Rede simulada com 1.000+ intercalações, testes de FIFO e causalidade e contraprova `fifo` |
| Custo da coordenação | Não medido | Pacotes por tipo, latência, espera na fila e análise O(N²) |
| Cenários de rede | Perda e atraso aleatórios | + latência fixa por peer (**duas regiões**) e experimento automatizado em 4 cenários |

---

## 1. A aplicação: livro de ofertas replicado

Cada peer é uma **corretora** com uma réplica do **livro de ofertas** de um ativo, o motor de casamento de uma bolsa. Cada mensagem multicast carrega uma **ordem** enviada por um cliente da corretora:

| Comando | Efeito |
| :--- | :--- |
| `COMPRA id usuario qtd preco` / `VENDA ...` | Ordem limitada. Casa com o lado oposto se o preço cruzar; o restante fica no livro. |
| `COMPRA_MERCADO id usuario qtd` / `VENDA_MERCADO ...` | Executa contra os melhores preços disponíveis; o restante é descartado. |
| `CANCELA id` | Retira do livro uma ordem do próprio usuário. Falha se ela já tiver sido executada. |

O casamento segue a prioridade **preço-tempo**: primeiro vence o melhor preço e, no empate, a ordem que chegou antes. Por isso **o resultado depende da ordem em que os comandos são aplicados**. Se a ordem for diferente, uma réplica pode registrar a venda para a Ana e outra para a Bia, ou executar uma ordem que em outra réplica já tinha sido cancelada (exemplos em `test_orderbook.py`). Em uma bolsa real, isso significaria dinheiro e ações mudando de dono de forma diferente em cada corretora.

Os comandos vêm de **remetentes diferentes**, então a ordem FIFO da Parte 1b não basta. É preciso um **mecanismo de coordenação que imponha a mesma ordem global a todas as réplicas**.

---

## 2. Arquitetura

```text
                  ┌───────────────────────── plano de controle (gRPC) ─────────────────────────┐
                  │                                                                            │
          GroupManager  ◀── Register / ListPeers ──  Peer (corretora)  ── SubmitLog ──▶  ComparisonServer
                                                         │       ▲      ◀── StartRound ──   (dispara rodadas,
                                                         │       │                           verifica réplicas)
   ┌──────────────────────────── dentro de cada peer ─────┼───────┼──────────────────────────┐
   │  Aplicação        orderbook.py      OrderBook.apply(cmd) – réplica do livro de ofertas   │
   │                                           ▲  comandos na ordem decidida                  │
   │  Coordenação      ordering.py       FifoOrder | LamportTotalOrder   ◀── Parte 3          │
   │                                           ▲  pacotes entregues em ordem FIFO             │
   │  Transporte       peerCommunicatorUDP.py   UDP + seq + ACK + retransmissão + hold-back   │
   └──────────────────────────────────────────────────────────────────────────────────────────┘
                                         ▲  multicast UDP entre todos os peers  ▼
```

| Arquivo | Papel |
| :--- | :--- |
| `GroupMngr.py` | Serviço de membros (gRPC): registro, remoção e listagem de peers. |
| `peerCommunicatorUDP.py` | Processo peer: servidor gRPC de controle, transporte UDP confiável/FIFO e integração com a camada de ordenação e a aplicação. |
| `ordering.py` | **Parte 3.** Estratégias de ordenação (padrão *Strategy*). Não usa sockets. |
| `orderbook.py` | Aplicação: motor de casamento determinístico, hash do estado e invariantes. |
| `comparisonServer.py` | Coordena as rodadas e verifica perdas, ordem FIFO, ordem global, consistência das réplicas e custo. Modo interativo ou em lote. |
| `test_total_order.py` | **Parte 3.** Verificação da ordem total com rede simulada. |
| `test_orderbook.py` | Mostra que comandos em ordens diferentes produzem negócios diferentes. |
| `experimento.py` | **Parte 3.** Sobe o sistema completo em vários cenários e gera `resultados/`. |
| `demo_local.sh` | Sobe GroupManager + N peers localmente (para a demonstração). |

As camadas são independentes. O transporte não sabe o que é ordem total, e a coordenação não sabe o que é socket nem livro de ofertas. Assim, a estratégia de ordenação é escolhida **por rodada** (`StartRequest.ordering`), e a Parte 4 só precisa registrar mais uma estratégia em `ordering.STRATEGIES`.

---

## 3. O mecanismo de coordenação: multicast totalmente ordenado (Lamport)

Baseado no exemplo *Totally ordered multicasting* do Cap. 5 (Coordenação, relógios lógicos) de van Steen & Tanenbaum. Um primeiro protótipo dessa ordenação foi embutido no peer durante a Parte 2, para demonstrar a aplicação. Na Parte 3 ele virou um mecanismo de coordenação próprio, isolado da rede, documentado e verificado.

**Hipótese:** os canais entre cada par de processos são **confiáveis e FIFO**. É exatamente o que a camada de transporte da Parte 1b garante sobre UDP, com números de sequência, ACK, retransmissão e *hold-back buffer*.

**Algoritmo** (`LamportTotalOrder` em `ordering.py`):

1. **Relógio de Lamport.** Antes de enviar qualquer pacote do fluxo (`DATA`, `TS_ACK`, `DONE`), o processo faz `clock += 1` e carimba o pacote com `ts = clock`. Ao receber um pacote (na entrega FIFO), faz `clock = max(clock, ts) + 1`.
2. **Fila de espera.** Cada `DATA` recebido (inclusive o próprio, que volta pelo multicast) entra numa fila de prioridade ordenada por **`(ts, remetente)`**. O desempate pelo identificador do remetente torna a ordem **total**.
3. **Confirmação.** Ao receber um `DATA` de outro processo, o receptor faz multicast de um `TS_ACK` carimbado com seu relógio, que é necessariamente maior que o `ts` da mensagem. O `TS_ACK` viaja no mesmo fluxo confiável/FIFO.
4. **Entrega estável.** A cabeça da fila `(ts, s)` só é aplicada ao livro quando, para **todo** outro processo `q`:
   - já chegou de `q` alguma mensagem com `(ts_q, q) > (ts, s)`, **ou**
   - `q` já encerrou a rodada (`DONE`).

**Por que todas as réplicas aplicam na mesma ordem:** o relógio de `q` só cresce e o canal de `q` é FIFO. Depois que chegou de `q` algo com carimbo maior que `(ts, s)`, nada que `q` venha a enviar poderá ter carimbo menor. Logo, quando a condição vale para todos, nenhuma mensagem ainda não recebida pode ficar à frente da cabeça. Todas as réplicas aplicam as mensagens exatamente em ordem crescente de `(ts, remetente)`, que é a mesma ordem em todos os processos. A ordem resultante também respeita a **causalidade**: se `m1 → m2`, então `ts(m1) < ts(m2)`.

**Diferença em relação ao livro.** No livro, cada mensagem precisa do ACK *dela* vindo de cada processo. Aqui, qualquer mensagem posterior de `q` conta como confirmação (`DATA`, `TS_ACK` ou `DONE`), porque carrega carimbo maior. A garantia é a mesma, mas a mensagem é liberada mais cedo quando `q` está enviando suas próprias ordens. Pelo mesmo motivo, quem já enviou `DONE` não precisa mais confirmar.

**Limitações** (documentadas e esperadas para este algoritmo):

- **Custo O(N²) por comando.** Cada `DATA` gera `N − 1` multicasts de `TS_ACK`, e cada pacote do fluxo é confirmado por ACK de transporte. Sem perdas, são cerca de `N` (`DATA`) + `N(N−1)` (`TS_ACK`) + `N²` (ACKs) ≈ **2N²** pacotes por comando, contra **2N** sem coordenação.
- **Latência.** Uma ordem só é aplicada depois de "ouvir" todos os peers. O peer mais lento ou mais distante dita o ritmo.
- **Sem tolerância a falhas de processo.** Se um peer para de responder, a cabeça da fila nunca fica estável e o sistema bloqueia. O grupo é fixado no início da rodada (lista do GroupManager).

Esses custos motivam a Parte 4: um mecanismo mais leve, com menos trocas de mensagens.

### Fluxo de uma rodada (caso de uso)

O operador digita `20 total` no `ComparisonServer`. A rodada percorre todo o sistema:

```mermaid
sequenceDiagram
    actor Op as Operador
    participant CS as ComparisonServer
    participant GM as GroupManager
    participant P as Peers (corretoras)
    Op->>CS: "20 total"
    CS->>GM: ListPeers() [gRPC]
    GM-->>CS: lista de peers
    CS->>P: StartRound(round_id, peer_id, 20, "total") [gRPC]
    P->>P: READY / READY_ACK [UDP] (todos prontos)
    loop 20 ordens por peer
        P->>P: DATA(ts, ordem) + TS_ACK [UDP confiável e FIFO]
        Note over P: cada réplica aplica a ordem ao livro<br/>quando ela fica estável na fila
    end
    P->>P: DONE
    P->>CS: SubmitLog(sequência, negócios, hash, métricas) [gRPC]
    CS->>Op: "Sequencia aplicada identica: SIM"<br/>"Replicas CONSISTENTES" + custo
```

### Exemplo: uma ordem atravessando o mecanismo

Três peers. O peer 0 envia uma ordem quando o seu relógio de Lamport vale 4:

```mermaid
sequenceDiagram
    participant P0 as Peer 0
    participant P1 as Peer 1
    participant P2 as Peer 2
    P0->>P1: DATA ts=5 "COMPRA p0-3 50 @ 25,10"
    P0->>P2: DATA ts=5
    Note over P0,P2: as três réplicas colocam (5, P0) na fila, ordenada por (ts, remetente)
    P1->>P0: TS_ACK ts=7
    P1->>P2: TS_ACK ts=7
    P2->>P0: TS_ACK ts=8
    P2->>P1: TS_ACK ts=8
    Note over P0,P2: de cada outro peer já chegou algo com carimbo > (5, P0):<br/>a cabeça está estável e é aplicada ao livro, na mesma posição em todas as réplicas
```

Se outra ordem com carimbo menor ainda estiver a caminho, por exemplo `(4, P2)`, ela chega antes do `TS_ACK` do peer 2 porque o canal é FIFO. Ela entra na fila à frente de `(5, P0)` e é aplicada primeiro em todas as réplicas. Sem esse mecanismo (`fifo`), cada réplica aplicaria as duas ordens na sequência em que os pacotes chegaram, que é diferente em cada uma.

### Estratégia de contraprova: `fifo`

`FifoOrder` aplica cada comando assim que ele é entregue na ordem FIFO do seu remetente, sem nenhuma coordenação entre remetentes. Mantém a ordem por remetente, mas não a global, e serve para mostrar que **sem o mecanismo as réplicas divergem**.

---

## 4. Detalhes de implementação

### Camada de ordenação (`ordering.py`)

```python
class OrderingStrategy:
    def stamp(self, ptype) -> int                 # timestamp de Lamport do pacote que vou enviar
    def on_fifo_deliver(self, pkt) -> (prontos, precisa_ts_ack)
    def finished(self) -> bool                    # todos enviaram DONE e a fila esvaziou

STRATEGIES = {"fifo": FifoOrder, "total": LamportTotalOrder}
```

`prontos` é a lista de `Delivery(sender, msg_no, ts, cmd, t_send)` que já pode ser aplicada, **na ordem devolvida**. O peer só faz o seguinte:

```python
ready, need_ack = r["order"].on_fifo_deliver(pkt)    # pkt já em ordem FIFO do remetente
for d in ready:
    r["book"].apply(d.cmd)                           # aplica à réplica
if need_ack:
    multicast("TS_ACK")                              # também com seq, ACK e retransmissão
```

### Pacotes UDP (JSON)

| Tipo | Fluxo confiável/FIFO? | Uso |
| :--- | :--- | :--- |
| `READY` / `READY_ACK` | não (reenviado até completar) | Handshake do início da rodada |
| `DATA` | sim (`seq`, `ts`) | Comando do livro (`cmd`) + `t_send` para medir latência |
| `TS_ACK` | sim (`seq`, `ts`) | Confirmação da ordem total (Parte 3) |
| `DONE` | sim (`seq`, `ts`) | Fim das ordens do remetente; último do fluxo |
| `ACK` | não | Confirmação de transporte de um `seq` |

### Métricas enviadas ao `ComparisonServer` (`PeerLog` em `mpcomm.proto`)

- **Consistência:** sequência aplicada `(remetente, nº)`, negócios fechados, hash SHA-256 do estado e `book_ok` (invariantes do livro).
- **Custo:** `packets_sent` por tipo (com retransmissões), latência envio → aplicação (média, p95, máx.), espera na fila após a entrega FIFO (`hold_avg_ms`) e duração da rodada.

### Verificações do `ComparisonServer` em cada rodada

1. Perdas, duplicatas e violações FIFO (camada de transporte).
2. **Sequência aplicada idêntica** em todas as réplicas (ordem total), além do número de posições divergentes.
3. **Hash do estado idêntico** (negócios + livro final). Se houver divergência, mostra o primeiro negócio diferente.
4. **Invariantes do livro** em cada réplica: nenhuma ordem com quantidade ≤ 0, livro não cruzado (melhor compra < melhor venda) e negócios com quantidade e preço positivos.
5. **Custo da coordenação:** pacotes por comando, `TS_ACK` por comando, latências e espera na fila.

### Simulação de rede

- `--drop-rate p`: descarta cada datagrama com probabilidade `p`, inclusive ACKs e `TS_ACK`.
- `--max-delay-ms d`: atraso aleatório de 0 a `d` ms por datagrama, o que provoca reordenação.
- `--extra-delay-ms x` (**novo**): latência **fixa** somada a tudo que o peer envia aos outros. Emula um peer hospedado **em outra região**, a situação de escalabilidade geográfica que motivou o MPComm.

---

## 5. Saída real de uma execução

Três peers na mesma máquina, com 20% de perda e até 200 ms de atraso (`--drop-rate 0.2 --max-delay-ms 200 --seed 3`). No `ComparisonServer` foram digitadas duas rodadas de 8 ordens por peer, primeiro sem coordenação e depois com ordem total. Trechos da saída, sem edição além dos cortes:

**Rodada `8 fifo` (sem coordenação): as réplicas divergem**

```text
--- Resultado da Rodada ---
Peers: 3 | Msgs/peer: 8 | Esperado/peer: 24
Mensagens perdidas         : 0
Duplicatas entregues       : 0
Violacoes de ordem FIFO    : 0
Divergencias ordem global  : 17 / 24
Sequencia aplicada identica: NAO
Stats UDP -> retransmissoes=66, retidas_fifo=41, duplicatas_descartadas=30

--- Livro de ofertas replicado (ordenacao: fifo) ---
Peer 0:   8 negocios |   9 ordens no livro | hash df66e9a15ddd55d9
Peer 1:   6 negocios |   8 ordens no livro | hash 4d3171de877caf5b
Peer 2:   7 negocios |   8 ordens no livro | hash b29ad3d775040007
Replicas DIVERGENTES: peers [1, 2] diferem do peer 0.
  Primeiro negocio divergente (indice 0):
    peer 0: p0_u1 compra 30 de p2_u2 @ 24,90 (p0-0/p2-2)
    peer 1: p2_u1 compra 30 de p2_u2 @ 24,90 (p2-5/p2-2)
```

O transporte cumpriu sua parte: nada se perdeu e a ordem FIFO de cada remetente foi respeitada. Mesmo assim, a mesma venda de `p2_u2` foi para `p0_u1` numa corretora e para `p2_u1` em outra. Cada réplica fechou um número diferente de negócios.

**Rodada `8 total` (ordem total de Lamport): as réplicas ficam idênticas**

```text
--- Resultado da Rodada ---
Peers: 3 | Msgs/peer: 8 | Esperado/peer: 24
Mensagens perdidas         : 0
Duplicatas entregues       : 0
Violacoes de ordem FIFO    : 0
Divergencias ordem global  : 0 / 24
Sequencia aplicada identica: SIM

--- Livro de ofertas replicado (ordenacao: total) ---
Peer 0:   8 negocios |   9 ordens no livro | hash 15efd3da360f5543
Peer 1:   8 negocios |   9 ordens no livro | hash 15efd3da360f5543
Peer 2:   8 negocios |   9 ordens no livro | hash 15efd3da360f5543
Replicas CONSISTENTES: mesmo estado em todas.

--- Custo da coordenacao ---
Pacotes UDP enviados : ACK=166, DATA=123, DONE=17, READY=20, READY_ACK=16, TS_ACK=67
Por comando          : 17.0 pacotes no total, 2.8 TS_ACK
Latencia envio->aplic: media 541 ms | p95 903 ms | espera na fila apos FIFO 203 ms | rodada 2.2 s
```

No terminal de cada peer aparece cada ordem aplicada, com o seu carimbo de Lamport. As duas primeiras linhas mostram o desempate pelo remetente: as duas ordens têm `ts=1`, e a do peer 1 vem antes da do peer 2 em **todas** as réplicas.

```text
[total ts=  1] peer 1 #0   VENDA p1-0 p1_u2 50 @ 25,20              -> NO_LIVRO
[total ts=  1] peer 2 #0   VENDA p2-0 p2_u1 70 @ 25,10              -> NO_LIVRO
[total ts=  2] peer 1 #1   COMPRA p1-1 p1_u0 50 @ 25,20             -> EXECUTADA (1 negocio(s))
[total ts=  3] peer 1 #2   VENDA p1-2 p1_u0 70 @ 25,10              -> NO_LIVRO
[total ts=  4] peer 2 #1   CANCELA p2-0 (p2_u1)                     -> CANCELADA (20 restantes)
```

---

## 6. Verificação da eficácia

### 6.1 Simulação (`test_total_order.py`)

A camada de ordenação é testada com uma **rede em memória** que tem as mesmas garantias do transporte: canais confiáveis e FIFO, mas com atrasos arbitrários. A cada passo, uma semente aleatória escolhe se um processo envia ou se algum canal entrega. Cada semente é uma intercalação diferente de eventos.

| Teste | O que verifica | Intercalações |
| :--- | :--- | :--- |
| `test_mesma_sequencia_em_todas_as_replicas` | Todas as réplicas aplicam **todos** os comandos, na **mesma sequência**, e terminam com o mesmo hash (3, 4 e 5 processos). | 300 |
| `test_ordem_e_crescente_em_timestamp_e_remetente` | A sequência é exatamente a ordem crescente de `(ts, remetente)`. | 300 |
| `test_respeita_fifo_e_causalidade` | Se um processo já tinha recebido `m1` quando enviou `m2`, `m1` é aplicado antes de `m2`. | 300 |
| `test_quantidades_desiguais_e_peer_sem_mensagens` | Vivacidade com peers que enviam 0, 1, 3 e 10 ordens. | 100 |
| `test_fifo_respeita_remetente_mas_diverge` | Contraprova: com `fifo`, a ordem por remetente se mantém, mas as réplicas divergem em mais de 90% das intercalações. | 200 |
| `test_ordem_total_custa_o_n_ao_quadrado` | Custo extra por comando ≤ N(N−1) e crescimento superlinear com N. | 60 |

Para conferir que os testes realmente detectam erros, a condição de estabilidade foi quebrada de propósito. **"Entregar sem esperar"** fez 856 subtestes falharem, e **"ignorar o `DONE`"** fez 693 falharem.

```bash
python3 -m unittest test_total_order test_orderbook -v
```

### 6.2 Experimento com o sistema distribuído real (`experimento.py`)

O script sobe GroupManager, N peers e ComparisonServer como processos separados que se comunicam por gRPC e UDP. Em cada cenário, alterna rodadas `fifo` e `total`. O resultado abaixo veio de `python3 experimento.py --reps 5 --msgs 20`, com 5 repetições por estratégia e 20 ordens por peer:

| Cenário | Ordenação | Réplicas consistentes | Divergências na ordem global | Pacotes / comando | TS_ACK / comando | Latência média | Latência p95 | Espera na fila |
|---|---|---|---|---|---|---|---|---|
| LAN sem falhas (3 peers) | `fifo` | 5/5 | 0,4 / 60 | 6,6 | 0 | 0,2 ms | 0,4 ms | 0 ms |
| LAN sem falhas (3 peers) | `total` | 5/5 | **0** / 60 | 17,0 | 5,2 | 0,4 ms | 0,6 ms | 0,2 ms |
| 10% perda, atraso ≤ 100 ms (3 peers) | `fifo` | **0/5** | 55,0 / 60 | 7,7 | 0 | 142 ms | 461 ms | 0 ms |
| 10% perda, atraso ≤ 100 ms (3 peers) | `total` | **5/5** | **0** / 60 | 17,3 | 5,1 | 315 ms | 598 ms | 120 ms |
| 20% perda, atraso ≤ 200 ms (5 peers) | `fifo` | **0/5** | 99,2 / 100 | 17,9 | 0 | 322 ms | 950 ms | 0 ms |
| 20% perda, atraso ≤ 200 ms (5 peers) | `total` | **5/5** | **0** / 100 | 50,4 | 18,0 | 679 ms | 1167 ms | 239 ms |
| 2 regiões: 2 de 4 peers com +150 ms | `fifo` | **0/5** | 78,0 / 80 | 10,8 | 0 | 120 ms | 425 ms | 0 ms |
| 2 regiões: 2 de 4 peers com +150 ms | `total` | **5/5** | **0** / 80 | 31,8 | 10,8 | 348 ms | 677 ms | 165 ms |

Em todas as rodadas: **zero perdas e zero violações FIFO**, e os invariantes do livro foram respeitados em todas as réplicas.

**Análise**

- **Eficácia.** Com o mecanismo de ordem total, as réplicas ficaram consistentes em **20 de 20** rodadas, com **zero** divergências na ordem global, mesmo com 20% de perda e com peers em "outra região". Sem coordenação (`fifo`), as réplicas divergiram em **todas** as 15 rodadas com perda ou latência.
- **A lição do MPComm original reaparece.** Na LAN sem falhas, até o `fifo` costuma terminar consistente: a rede local quase não reordena, e as raras inversões (0,4 por rodada) envolveram ordens que comutam. Basta espalhar os peers geograficamente (+150 ms) para quase toda a ordem global divergir. O sistema "funciona no laboratório", mas não escala geograficamente sem coordenação.
- **Custo.** O número de pacotes por comando bate com a análise teórica de ≈ 2N²: 17 para N = 3 (teórico 18), 31,8 para N = 4 (teórico 32) e 50,4 para N = 5 (teórico 50). Sem coordenação, são cerca de 2N. A latência média **dobra ou triplica**, porque cada comando espera na fila até ouvir o peer mais lento (120–240 ms de espera, além do tempo de entrega FIFO).

Esses números são a **linha de base** com que o mecanismo mais leve da Parte 4 será comparado. Os dados brutos estão em `resultados/resultados.csv` e `resultados/resultados.md`.

---

## 7. Como executar

### Pré-requisitos

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mpcomm.proto
```

### Demonstração local (vários peers na mesma máquina)

```bash
# Terminal 1: GroupManager + 4 peers, 10% de perda, até 100 ms de atraso, 2 peers "remotos" (+150 ms)
bash demo_local.sh 4 0.1 100 150

# Terminal 2
python3 comparisonServer.py
#   20 fifo    -> "Replicas DIVERGENTES" e primeiro negócio diferente
#   20 total   -> "Sequencia aplicada identica: SIM" e "Replicas CONSISTENTES"
#   0          -> encerra peers e GroupManager
```

O que cada réplica aplicou aparece em `peerN.log`, e o estado final de cada uma em `logfileN.log`.

### Em máquinas diferentes (ex.: nuvem, duas regiões)

```bash
# Máquina dos servidores (IP fixo)
python3 GroupMngr.py --port 5680
python3 comparisonServer.py --port 5678 --gm-addr IP_SERVIDOR:5680

# Cada máquina peer (portas padrão: gRPC 5679, UDP 6789 — liberar no firewall)
python3 peerCommunicatorUDP.py --gm-addr IP_SERVIDOR:5680 --cs-addr IP_SERVIDOR:5678 --host IP_PUBLICO_DO_PEER
```

`--host` define o IP anunciado ao GroupManager. Se ele for omitido, o peer usa o IP da interface que alcança o GroupManager.

### Testes e experimento

```bash
python3 -m unittest test_total_order test_orderbook -v   # ~3 s
python3 experimento.py --reps 5 --msgs 20                # ~1,5 min; gera resultados/
```

### Opções úteis

| Programa | Opção | Efeito |
| :--- | :--- | :--- |
| peer | `--drop-rate`, `--max-delay-ms`, `--extra-delay-ms` | Simulação de perda, atraso variável e latência fixa (região remota) |
| peer | `--seed N` | Ordens reproduzíveis |
| peer / servidor | `--ordering {fifo,total}` | Estratégia padrão quando a rodada não especifica |
| servidor | `--rounds "20 fifo,20 total" --wait-peers 3 --json saida.json` | Modo lote, sem interação; encerra o sistema ao final |
