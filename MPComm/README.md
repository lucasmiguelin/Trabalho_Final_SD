# MPComm — Trabalho Final de Sistemas Distribuídos (Partes 1 e 2)

Este repositório contém a implementação das **Partes 1 e 2** do trabalho final de Sistemas Distribuídos, evoluindo o código-base `MPComm`:

- **Parte 1a:** Substituição de sockets TCP nas interações cliente-servidor por **RPC com gRPC**.
- **Parte 1b:** Tratamento de **perda de mensagens** e garantia de **ordenação FIFO** na comunicação multicast entre peers, **mantendo o uso de sockets UDP**.
- **Parte 2:** As mensagens ganham significado: os peers mantêm um **livro de ofertas replicado**. Um **multicast com ordem total** (relógios de Lamport) garante que todas as réplicas fechem os mesmos negócios. Detalhes na seção 4.

---

## 1. Funcionalidades e Arquitetura

O sistema mantém os três componentes do `MPComm` original, separando a comunicação em duas camadas:

- **Cliente-Servidor via gRPC (TCP):**
  - `GroupMngr.py`: gerencia os peers ativos (`Register`, `Unregister`, `ListPeers`, `Stop`), guardando `(ip, rpc_port, udp_port)` de cada processo.
  - `comparisonServer.py`: coordena o início das rodadas (`StartRound`), recebe os logs de entrega dos peers (`SubmitLog`), encerra o sistema (`Shutdown`/`Stop`) e verifica perdas, duplicatas, violações FIFO e divergências na ordem global.
  - `peerCommunicatorUDP.py`: registra-se no `GroupManager`, aguarda o comando `StartRound`, realiza o multicast UDP com os demais peers e envia o log final ao `ComparisonServer`.
- **Multicast Peer-to-Peer via Sockets UDP:**
  - Troca de datagramas UDP entre todos os peers com confirmação (`ACK`), retransmissão por timeout e entrega ordenada FIFO por remetente.

```text
  GroupManager (gRPC) ◀── Register / Unregister / ListPeers ──▶ Peers (gRPC + UDP)
          ▲                                                           ▲   ▲
          │ ListPeers / Stop                     StartRound/SubmitLog │   │ UDP Multicast
          └──────────────── ComparisonServer (gRPC) ──────────────────┘   │ (Confiável + FIFO)
                                                                          ▼
                                                                    Outros Peers
```

---

## 2. Detalhes de Implementação

### Parte 1a — RPC com gRPC (`mpcomm.proto`)

Todas as interações cliente-servidor originalmente feitas com `socket(AF_INET, SOCK_STREAM)` e `pickle` foram migradas para três serviços definidos em `mpcomm.proto`:

| Interação | Serviço gRPC | Método |
| :--- | :--- | :--- |
| Registro e remoção de peer | `GroupManager` | `Register(PeerInfo)` / `Unregister(PeerInfo)` |
| Consulta de peers e encerramento | `GroupManager` | `ListPeers(Empty)` / `Stop(Empty)` |
| Início de rodada e desligamento do peer | `PeerControl` | `StartRound(StartRequest)` / `Shutdown(Empty)` |
| Envio do log de mensagens recebidas | `Comparison` | `SubmitLog(PeerLog)` |

Além da migração para gRPC, foram corrigidos problemas do código original, como o `Unregister` ausente no `GroupManager`, a leitura TCP de tamanho fixo (`recv(32768)`) no envio do log e os limites de iteração da comparação em `comparisonServer.py`.

### Parte 1b — Confiabilidade e Ordenação FIFO sobre UDP (`peerCommunicatorUDP.py`)

Os datagramas UDP são serializados em JSON com os tipos `READY`, `READY_ACK`, `DATA`, `DONE` e `ACK`:

1. **Handshake confiável:** cada peer envia `READY` periodicamente até receber `READY_ACK` de todos os `N` peers (usando `threading.Event` em vez de *busy-waiting*). Uma única thread de recepção trata todos os tipos de pacote, evitando descarte de mensagens `DATA` recebidas durante o handshake.
2. **Tratamento de perda de mensagens:** cada mensagem enviada recebe um número de sequência `seq` por remetente e fica registrada em `pending_acks[seq]`. Ao receber `DATA` ou `DONE`, o receptor sempre devolve `ACK` ao remetente. Uma thread auxiliar verifica periodicamente `pending_acks` e retransmite apenas para os peers que ainda não confirmaram após `RETRANSMIT_TIMEOUT` (`0,25 s`).
3. **Ordenação FIFO e deduplicação:** para cada remetente `s`, o receptor mantém `expected_seq[s]` e um *hold-back buffer* (`holdback[s]`):
   - `seq < expected_seq[s]`: mensagem duplicada (descartada após reenviar `ACK`).
   - `seq > expected_seq[s]`: mensagem fora de ordem (retida no `holdback[s]`).
   - `seq == expected_seq[s]`: mensagem entregue e drenagem sequencial das mensagens já armazenadas em `holdback[s]`.
4. **Encerramento seguro (`DONE`):** o marcador de término do remetente é enviado como `seq = num_msgs` dentro do mesmo fluxo FIFO. Dessa forma, ele também é protegido por `ACK`/retransmissão e só é processado após todas as mensagens `0 .. num_msgs - 1` daquele remetente terem sido entregues.
5. **Simulação opcional de falhas:** os parâmetros `--drop-rate` e `--max-delay-ms` permitem injetar descarte e atraso variável assíncrono nos pacotes UDP para demonstrar a recuperação de perdas e a reordenação FIFO em redes locais de baixa latência.

---

## 3. Comparação: Sockets vs. RPC (Vantagens e Desvantagens)

| Aspecto | Sockets TCP + `pickle` (Original) | RPC com gRPC (Implementado) |
| :--- | :--- | :--- |
| **Vantagens** | Sem dependências externas; controle total dos bytes trafegados; menor overhead em mensagens muito pequenas. | Contrato explícito e tipado (`.proto`); geração automática de stubs; serialização binária segura e independente de linguagem (Protobuf); *framing* TCP e concorrência já resolvidos pelo framework. |
| **Desvantagens** | Protocolo implícito em dicionários/tuplas; necessidade de controlar manualmente delimitação de mensagens (`recv`); `pickle` preso a Python e inseguro; código repetitivo de abertura/fechamento de conexões. | Exige biblioteca externa (`grpcio`) e etapa de geração de código (`protoc`); maior overhead de protocolo (HTTP/2); menos adequado para comunicação em grupo/multicast assíncrono sobre UDP. |

**Conclusão:** o uso de **gRPC** simplificou e tornou mais confiável todo o plano de controle cliente-servidor (registro, descoberta, disparo de rodadas e coleta de logs), enquanto manter **sockets UDP** no multicast entre peers permitiu controle direto sobre confirmações, retransmissões e *hold-back buffer* FIFO. Como esperado, a ordenação FIFO elimina perdas, duplicatas e inversões de um mesmo remetente, mas ainda permite divergências na ordem **global** entre remetentes distintos — questão tratada nas partes seguintes do trabalho.

---

## 4. Parte 2 — Aplicação: Livro de Ofertas Replicado

Na Parte 2 as mensagens ganham significado. Cada peer é uma **corretora** que mantém uma **réplica do livro de ofertas** de um ativo (o motor de casamento de uma bolsa). Cada mensagem `DATA` multicast carrega uma **ordem** de um cliente da corretora. Todas as réplicas precisam fechar **exatamente os mesmos negócios**, porque é a partir deles que dinheiro e ações mudam de dono.

### Comandos (`orderbook.py`)

| Comando | Efeito |
| :--- | :--- |
| `COMPRA id usuario qtd preco` / `VENDA ...` | Ordem limitada: casa com o lado oposto se o preço cruzar; o restante fica no livro |
| `COMPRA_MERCADO id usuario qtd` / `VENDA_MERCADO ...` | Executa contra os melhores preços disponíveis; o restante é descartado |
| `CANCELA id` | Remove do livro uma ordem do próprio usuário; falha se ela já tiver sido executada |

O casamento segue a **prioridade preço-tempo**: primeiro o melhor preço e, em caso de empate, **a ordem que chegou antes**. O negócio é fechado pelo preço da ordem que já estava no livro. Os preços são inteiros em centavos.

### Por que a ordem das mensagens é crítica

O livro começa com `VENDA v1 carlos 100 @ 25,00`:

1. **Compras concorrentes:** `ana 100 @ 25,00` (peer 0) e `bia 100 @ 25,10` (peer 1). Na ordem ana → bia, quem compra é a **Ana**. Na ordem bia → ana, quem compra é a **Bia**.
2. **Cancelamento contra execução:** `CANCELA v1` (peer 2) e a compra da Ana. Se o cancelamento chega antes, não há negócio. Se chega depois, o negócio fecha e o cancelamento falha.
3. **Execução parcial em cascata:** com o livro `ana 50 @ 25` e `bia 50 @ 24`, chega `VENDA_MERCADO davi 80` ao mesmo tempo que o cancelamento da Ana. Conforme a ordem, Davi vende 50 a 25 e 30 a 24, ou vende apenas 50 a 24.

A ordenação **FIFO não resolve** esses casos, porque os comandos vêm de **remetentes diferentes**. Os três exemplos estão em `test_orderbook.py`.

### Multicast com ordem total (relógios de Lamport)

A ordem total foi implementada **sobre** a camada confiável e FIFO da Parte 1b, que já elimina perdas, duplicatas e inversões por remetente:

1. Todo pacote do fluxo de um remetente (`DATA`, `TS_ACK`, `DONE`) recebe um timestamp de Lamport `ts`. No envio, `clock += 1`. Na entrega FIFO, `clock = max(clock, ts) + 1`.
2. Um `DATA` entregue em ordem FIFO não é aplicado imediatamente. Ele entra numa **fila de prioridade** ordenada por `(ts, remetente)`.
3. Ao receber um `DATA` de outro peer, o receptor faz multicast de um `TS_ACK` com o seu relógio. O `TS_ACK` também é protegido por `ACK` e retransmissão.
4. A cabeça da fila só é **aplicada ao livro** quando já chegou de **todos** os peers uma mensagem com `(ts, remetente)` maior, ou o `DONE` daquele peer. Como os canais são FIFO, nenhuma mensagem com timestamp menor pode chegar depois. Assim, todas as réplicas aplicam os comandos na mesma sequência.

O modo `fifo` aplica cada ordem assim que ela é entregue na ordem FIFO do remetente, sem ordem total. Ele serve de contraprova.

### Verificação da consistência

Cada peer envia ao `ComparisonServer`, via gRPC (`PeerLog`):
- a sequência de comandos aplicados;
- a lista de negócios fechados;
- o número de ordens que restaram no livro;
- um **hash SHA-256** do estado (negócios + livro final).

O servidor informa se as réplicas estão **CONSISTENTES** e, se não estiverem, mostra o primeiro negócio divergente. Resultado obtido com 3 peers, `--drop-rate 0.2 --max-delay-ms 200` e 15 ordens por peer:

| Ordenação | Divergências na ordem global | Negócios por réplica | Estado final |
| :--- | :--- | :--- | :--- |
| `fifo` | 45 / 45 | 22, 24, 22 | **Divergente**: cada corretora registra negócios diferentes |
| `total` | 0 / 45 | 15, 15, 15 | **Consistente**: hash idêntico nas três réplicas |

O custo da ordem total é o tráfego extra de `TS_ACK`: são O(N²) mensagens por ordem enviada. Além disso, uma ordem só é aplicada depois de ouvir todos os peers.

---

## 5. Como Executar

### Pré-requisitos

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mpcomm.proto
```

### Execução (local ou em máquinas diferentes)

1. **Inicie o GroupManager:**
```bash
python3 GroupMngr.py --port 5680
```

2. **Inicie os peers** (em máquinas distintas usando as portas padrão, ou na mesma máquina usando portas diferentes):
```bash
# Exemplo em máquinas separadas (substitua IP_SERVIDOR pelo IP do GroupManager/ComparisonServer)
python3 peerCommunicatorUDP.py --gm-addr IP_SERVIDOR:5680 --cs-addr IP_SERVIDOR:5678

# Exemplo com simulação de perda (20%) e atraso variável (até 200 ms)
python3 peerCommunicatorUDP.py --gm-addr IP_SERVIDOR:5680 --cs-addr IP_SERVIDOR:5678 --drop-rate 0.2 --max-delay-ms 200
```

Para testar múltiplos peers na mesma máquina, informe portas distintas em cada terminal:
```bash
python3 peerCommunicatorUDP.py --rpc-port 5700 --udp-port 6789 --drop-rate 0.2 --max-delay-ms 200
python3 peerCommunicatorUDP.py --rpc-port 5701 --udp-port 6790 --drop-rate 0.2 --max-delay-ms 200
python3 peerCommunicatorUDP.py --rpc-port 5702 --udp-port 6791 --drop-rate 0.2 --max-delay-ms 200
```

3. **Inicie o ComparisonServer:**
```bash
python3 comparisonServer.py --port 5678 --gm-addr IP_SERVIDOR:5680
```

Digite o número de ordens por peer para executar uma rodada. Para escolher a ordenação, acrescente o modo: `20` ou `20 total` usam ordem total e `20 fifo` usa só FIFO. O padrão pode ser alterado com `--ordering`. O relatório mostra perdas, duplicatas, ordenação FIFO, ordem global e a consistência das réplicas do livro de ofertas. Digite `0` para encerrar os peers e o `GroupManager`.

Os peers aceitam `--seed N` para gerar ordens reproduzíveis. Os testes do livro de ofertas rodam com `python3 -m unittest test_orderbook -v`.
