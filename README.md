# MPComm — Parte 3: ordem total com relógios de Lamport

Trabalho de Sistemas Distribuídos (UFG), terceira e última parte. Partindo do banco replicado da Parte 2, que usa multicast confiável com ordem FIFO por remetente, esta parte acrescenta uma camada de **ordem total**: o multicast totalmente ordenado com relógios de Lamport (Tanenbaum & van Steen, Cap. 5), entre a aplicação e a camada FIFO.
A camada FIFO só ganhou contadores de custo (C6); o banco e o gerador de carga não mudaram. A variável `ORDERING=fifo|total` escolhe a camada de entrega, e assim o mesmo experimento roda com as duas.
Com a mesma semente e a mesma rede, só trocando `ORDERING`, as réplicas que divergiam passam a terminar iguais em todas as rodadas medidas. O preço é pago em datagramas por comando e no tempo de espera pelas confirmações.

Resultado principal (Métrica 3 do comparisonServer, `N_PEERS=3`, `WORKLOAD_SEED=42`, commit `4b1cef1`; detalhes em [Considerações sobre garantia de consistência](#considerações-sobre-garantia-de-consistência)):

| Cenário | Rodadas × cmds/peer | `ORDERING=fifo` (Parte 2) | `ORDERING=total` (Parte 3) |
|---|---|---|---|
| sem netem, carga `random` | 3 × 20 | 3 `CONSISTENT`, 0 `DIVERGENT` | 3 `CONSISTENT`, 0 `DIVERGENT` |
| `delay 50ms 40ms loss 5%`, carga `random` | 3 × 20 | 0 `CONSISTENT`, **3 `DIVERGENT`** | **3 `CONSISTENT`**, 0 `DIVERGENT` |
| `delay 50ms 40ms`, carga `tanenbaum` | 5 × 1 | 0 `CONSISTENT`, **5 `DIVERGENT`** | **5 `CONSISTENT`**, 0 `DIVERGENT` |

## Sumário

1. [Ponto de partida (Parte 2)](#ponto-de-partida-parte-2)
2. [Mecanismo escolhido](#mecanismo-escolhido)
3. [Como funciona](#como-funciona)
4. [Arquitetura](#arquitetura)
5. [Considerações sobre garantia de consistência](#considerações-sobre-garantia-de-consistência)
6. [Como verificamos que os testes testam](#como-verificamos-que-os-testes-testam)
7. [Como rodar](#como-rodar)
8. [Demonstração na nuvem](#demonstração-na-nuvem)
9. [Notas de medição](#notas-de-medição)
10. [Limitações](#limitações)
11. [Partes anteriores](#partes-anteriores)
12. [Equipe e contribuições](#equipe-e-contribuições)

## Ponto de partida (Parte 2)

Cada peer é uma réplica de um banco com as contas `A` e `B`, que começam com R$ 1.000,00 cada (guardados em centavos, `100000`) e voltam a esse valor a cada rodada. Os comandos são `DEPOSITAR`, `SACAR` (recusado se não houver saldo) e `JUROS` (em pontos-base), todos com valores inteiros ([bank.py](bank.py), contrato C1 em [docs/contratos.md](docs/contratos.md)). O peer envia seus comandos por multicast e aplica no banco cada comando que a camada de entrega lhe entrega, inclusive os seus.

A Parte 2 entregava com confiabilidade e em ordem FIFO por remetente, mas sem ordem entre remetentes diferentes. Isso não basta, porque `DEPOSITAR` e `JUROS` não comutam. Com o peer 0 enviando `DEPOSITAR A R$ 100,00` e o peer 1 enviando `JUROS A 1%`:

| Ordem de aplicação na conta A | Saldo final |
|---|---:|
| `DEPOSITAR` e depois `JUROS`: 1.000,00 + 100,00 = 1.100,00; + 1% | **1.111,00** |
| `JUROS` e depois `DEPOSITAR`: 1.000,00 + 1% = 1.010,00; + 100,00 | **1.110,00** |

Cada réplica recebe os dois comandos numa ordem que depende da rede, e as réplicas terminam com saldos diferentes, mesmo com a Métrica 1 (FIFO e completude) passando em todas. Os detalhes da Parte 2 (aplicação, métricas, relatório C2, execução na nuvem) estão em [beatrizgerogiannis/mpcomm-parte2](https://github.com/beatrizgerogiannis/mpcomm-parte2).

## Mecanismo escolhido

Os três mecanismos clássicos de multicast totalmente ordenado:

| | Sequenciador central | Multicast totalmente ordenado com Lamport | ISIS |
|---|---|---|---|
| Como decide a ordem | um processo dá a cada comando um número de ordem global | relógio de Lamport; fila por `(ts, ID)`; entrega com a confirmação de todos | o remetente coleta prioridades propostas e anuncia a prioridade final |
| Mensagens por comando | da ordem de N: o comando e o número de ordem do sequenciador | da ordem de N²: o comando para N e um TACK de cada um dos N−1 outros, para N | da ordem de N: o comando para N, as propostas de volta ao remetente e a decisão final para N |
| Ponto único de falha | sim, o sequenciador (substituí-lo exige eleição) | não; mas um peer parado trava a entrega de todos | não; mas um peer parado também trava |
| Complexidade | baixa | média: relógio, fila e confirmações | maior: duas prioridades por mensagem e reordenação da fila quando chega a final |

Escolhemos o **multicast totalmente ordenado com relógios de Lamport** porque:

- é o mecanismo que o Cap. 5 de Tanenbaum & van Steen apresenta para exatamente este exemplo, o do depósito e dos juros numa conta replicada, que já é a nossa carga `tanenbaum`;
- é totalmente distribuído: todos os peers rodam o mesmo código, e nenhum tem papel especial;
- usa a hipótese que a prova exige, canais FIFO confiáveis entre cada par de processos, e essa camada já existia e estava testada desde a Parte 2 (`ReliableFifoMulticast`).

## Como funciona

### Mensagens (contrato C5)

Com `ORDERING=total`, a aplicação continua chamando `multicast(cmd)`, e a camada nova embrulha o comando numa das três mensagens abaixo, que vão como payload do `DATA` da camada FIFO. A camada FIFO e o [transport.py](transport.py) não mudam.

```json
{"t": "CMD",  "ts": 7,  "k": 0, "cmd": {"op": "DEPOSITAR", "conta": "A", "valor": 10000}}
{"t": "TACK", "ts": 9,  "of": [0, 7]}
{"t": "TEND", "ts": 12, "n": 20}
```

- `CMD`: um comando da aplicação. `ts` é o relógio de Lamport de quem envia, `k` é o índice do comando no remetente (0, 1, 2...).
- `TACK`: confirmação de um CMD, identificado por `of = [remetente, ts]`. Cada um dos N−1 outros peers faz multicast de 1 TACK por CMD. O próprio CMD conta como a confirmação do remetente.
- `TEND`: fim dos comandos do peer na rodada; `n` é quantos CMD ele enviou.

Todo multicast também volta para o próprio remetente, pela camada FIFO, como na Parte 2.

### Relógio de Lamport

A lógica está em [total_order.py](total_order.py) (`LamportQueue`, lógica pura, sem sockets nem threads). Um relógio por peer, zerado a cada rodada:

- `stamp()`: antes de enviar qualquer CMD, TACK ou TEND, `relógio = relógio + 1`, e a mensagem leva esse valor;
- `observe(ts)`: ao receber qualquer CMD, TACK ou TEND, `relógio = max(relógio, ts) + 1`.

A camada chama `observe(ts)` do CMD **antes** de carimbar o TACK que o confirma. Por isso todo TACK tem `ts` maior que o do CMD que ele confirma.

### Fila e regra de entrega

Cada réplica guarda os CMDs recebidos numa fila ordenada por `(ts, ID do remetente)`. O ID desempata dois CMDs com o mesmo `ts`, e como cada remetente nunca repete um `ts`, o par é único. Para cada CMD a réplica anota quem já o confirmou (o remetente, implicitamente, mais quem mandou TACK). Um TACK pode chegar antes do próprio CMD, porque vem pelo canal de outro peer, e fica guardado.

**Regra:** um CMD é entregue à aplicação quando está no **início** da fila **e** tem a confirmação dos **N** peers. A réplica entrega em sequência enquanto o novo início também estiver completo (`pop_deliverable`).

### Por que é correto

Suponha que o CMD `m = (ts, i)` está no início da fila da réplica `r` e já tem as N confirmações. Pode chegar depois a `r` algum CMD `m' = (ts', j)` menor que `m`?

1. Cada peer carimba as suas mensagens em ordem crescente de `ts` e as põe no canal nessa ordem (fila de saída única, ver [Arquitetura](#arquitetura)). O canal de `j` para `r` é FIFO.
2. Se `j ≠ i`, a confirmação de `j` é um TACK com `ts_tack > ts`. Um `m'` de `j` com `(ts', j) < (ts, i)` tem `ts' ≤ ts < ts_tack`: foi carimbado e enviado antes do TACK, pelo mesmo canal FIFO, então chegou a `r` antes do TACK. Qualquer CMD que `j` envie depois do TACK tem `ts` maior ainda.
3. Se `j = i`, os CMDs anteriores de `i` têm `ts` menor e foram enviados antes de `m`, pelo mesmo canal: também já chegaram.

Logo, quando o início da fila tem as N confirmações, nenhum CMD menor ainda pode chegar. Toda réplica entrega então os mesmos CMDs na mesma ordem `(ts, ID)`. Como cada remetente carimba os seus CMDs em ordem crescente, essa ordem respeita a ordem de envio de cada peer, e a Métrica 1 (FIFO por remetente) continua passando.

### Fim da rodada

Depois dos seus CMDs, cada peer faz multicast de `TEND` com `n`. A camada FIFO interna também precisa do seu `END`, que anuncia o total de DATA enviados (`total = nextSeq`), então nada pode sair depois dele. A camada só pede esse `END` interno quando já enfileirou o próprio `TEND`, já recebeu o `TEND` dos N peers (pelo FIFO, depois do TEND de `j` não chega mais nenhum CMD de `j`) e já enfileirou todos os TACKs que devia (`tacks_due()`). A rodada termina quando a camada FIFO completou e a fila de Lamport está vazia com os `n` de todos os TENDs entregues (`is_done()`).

### Sem ordem total (Parte 2) × com ordem total

O diagrama abaixo é o problema da Parte 2: FIFO por remetente, sem ordem entre remetentes.

```mermaid
sequenceDiagram
  participant P0 as Peer 0
  participant P1 as Peer 1
  participant P2 as Peer 2
  Note over P0,P2: As três réplicas começam com A = R$ 1.000,00
  P0->>P0: DEPOSITAR A R$ 100,00 (cópia própria)
  P1->>P1: JUROS A 1% (cópia própria)
  P1->>P2: JUROS A 1%
  P0->>P1: DEPOSITAR A R$ 100,00
  P1->>P0: JUROS A 1%
  P0->>P2: DEPOSITAR A R$ 100,00
  Note over P0: aplica DEPOSITAR e depois JUROS<br/>1.000,00 + 100,00 = 1.100,00<br/>1.100,00 + 1% = 1.111,00
  Note over P1: aplica JUROS e depois DEPOSITAR<br/>1.000,00 + 1% = 1.010,00<br/>1.010,00 + 100,00 = 1.110,00
  Note over P2: JUROS chegou antes do DEPOSITAR<br/>termina com 1.110,00
  Note over P0,P2: FIFO por remetente, mas sem ordem entre remetentes:<br/>A = 1.111,00 no peer 0 e 1.110,00 nos peers 1 e 2 (Métrica 3: DIVERGENT)
```

O mesmo exemplo com a ordem total de Lamport:

```mermaid
sequenceDiagram
  participant P0 as Peer 0
  participant P1 as Peer 1
  participant P2 as Peer 2
  Note over P0,P2: Relógio: +1 ao enviar, max(relógio, ts) + 1 ao receber.<br/>Todo multicast também volta para o próprio remetente.<br/>TACK e TEND também levam ts (omitido abaixo).
  P0->>P1: CMD ts=1 k=0 DEPOSITAR A R$ 100,00
  P1->>P0: CMD ts=1 k=0 JUROS A 1%
  P1->>P2: CMD ts=1 k=0 JUROS A 1%
  P0->>P2: CMD ts=1 k=0 DEPOSITAR A R$ 100,00
  Note over P2: JUROS chegou primeiro, mas (1, 0) fica na frente de (1, 1) na fila
  P1->>P0: TACK of=[0, 1]
  P1->>P2: TACK of=[0, 1]
  P0->>P1: TACK of=[1, 1]
  P0->>P2: TACK of=[1, 1]
  P2->>P0: TACK of=[1, 1]
  P2->>P1: TACK of=[1, 1]
  P2->>P0: TACK of=[0, 1]
  P2->>P1: TACK of=[0, 1]
  Note over P0,P2: Fila nas 3 réplicas: (1, 0) DEPOSITAR antes de (1, 1) JUROS.<br/>O próprio CMD confirma pelo remetente, e os TACKs dos outros 2 completam as N confirmações.
  Note over P0,P2: Entrega na mesma ordem: DEPOSITAR e depois JUROS.<br/>A = 1.111,00 nas 3 réplicas (Métrica 2: 0, Métrica 3: CONSISTENT)
  Note over P0,P2: No fim, cada peer faz multicast de TEND com n = quantos CMD enviou
```

### Exemplo passo a passo: a fila do peer 2

O diagrama abaixo acompanha o relógio e a fila `(ts, ID)` do peer 2 no mesmo exemplo. Como nos diagramas acima, o peer 2 não envia comando (na carga `tanenbaum` ele envia `DEPOSITAR B`, que não interfere na conta A). Os `ts` dos TACKs de P0 e P1 supõem que, em cada um deles, a cópia própria do CMD voltou antes do CMD do outro.

```mermaid
sequenceDiagram
  participant P0 as Peer 0
  participant P1 as Peer 1
  participant P2 as Peer 2 (fila)
  Note over P2: relógio 0, fila vazia
  P1->>P2: CMD ts=1 JUROS A 1%
  Note over P2: observe: relógio 2. TACK of=[1, 1] com ts=3<br/>fila: (1, 1) JUROS, confirmado por 1
  P0->>P2: CMD ts=1 DEPOSITAR A R$ 100,00
  Note over P2: observe: relógio 4. TACK of=[0, 1] com ts=5<br/>fila: (1, 0) DEPOSITAR, confirmado por 0<br/>fila: (1, 1) JUROS, confirmado por 1<br/>DEPOSITAR chegou depois, mas vai para o início
  P2->>P2: TACK ts=3 of=[1, 1] (cópia própria)
  Note over P2: relógio 6<br/>(1, 0) DEPOSITAR: 0<br/>(1, 1) JUROS: 1 e 2
  P2->>P2: TACK ts=5 of=[0, 1] (cópia própria)
  Note over P2: relógio 7<br/>(1, 0) DEPOSITAR: 0 e 2<br/>(1, 1) JUROS: 1 e 2
  P0->>P2: TACK ts=4 of=[1, 1]
  Note over P2: relógio 8<br/>(1, 1) JUROS já tem 0, 1 e 2, mas não está no início: espera
  P1->>P2: TACK ts=4 of=[0, 1]
  Note over P2: relógio 9<br/>(1, 0) DEPOSITAR completo e no início: entrega, A = 1.100,00<br/>(1, 1) JUROS vira o início, completo: entrega, A = 1.111,00
```

*Figura — exemplo ilustrativo calculado com as regras de total_order.py, não é medição (relógio e `ts` obtidos com `stamp()`/`observe()`, sob a hipótese de chegada descrita acima).*

O ponto do exemplo está no penúltimo passo: o `JUROS` já tem as N confirmações, mas não pode passar na frente do `DEPOSITAR`, que é menor em `(ts, ID)`. Nos peers 0 e 1 a ordem de chegada é outra, mas a ordem de entrega é a mesma.

As figuras de terminal ilustram o funcionamento; foram geradas com o mesmo código das evidências (nenhum `.py`, `.sh` ou `.yml` mudou desde `4b1cef1`), mas com a documentação ainda em edição (por isso alguns cabeçalhos dizem `dirty`). Os números de referência são os de `docs/evidencias/`, gerados de árvore limpa.

As réplicas registram a ordem em que aplicaram os comandos no campo `log` do relatório C2. Numa execução com `ORDERING=total`, os logs de dois peers mostram a mesma sequência:

![Logs de dois peers com ORDERING=total, com a mesma ordem de entrega dos comandos](docs/img/05-ordem-entrega-replicas.png)

*Figura 1 — `log` (remetente, k) e saldo de dois peers na mesma rodada com `ORDERING=total`: mesma ordem, mesmo saldo.*

## Arquitetura

### Camadas

```mermaid
flowchart TD
  subgraph Peer["peer (peerCommunicatorUDP.py)"]
    APP["Aplicação<br/>bank.py + workload.py"]
    TOM["TotalOrderMulticast<br/>ordem total de Lamport (ORDERING=total)"]
    RFM["ReliableFifoMulticast<br/>ACK, retransmissão, FIFO por remetente"]
    TR["transport.py + netsim.py<br/>JSON, limite de 1024 bytes, perda e atraso simulados"]
  end
  UDP(("UDP<br/>porta 6789"))
  GM["GroupMngr<br/>lista de peers"]
  CS["comparisonServer<br/>rodadas e Métricas 1 a 4"]

  APP -- "multicast(cmd) / on_deliver(sender, k, cmd)" --> TOM
  TOM -- "DATA com CMD, TACK ou TEND" --> RFM
  APP -. "ORDERING=fifo: direto na camada FIFO" .-> RFM
  RFM --> TR
  TR <--> UDP
  Peer <-- "XML-RPC: register, list" --> GM
  CS <-- "XML-RPC: start, submitLog" --> Peer
  CS <-- "XML-RPC: list" --> GM
```

- **Interface inalterada.** As duas camadas de entrega oferecem `multicast(payload)` e o callback `on_deliver(sender, seq, payload)`, além do controle da rodada (`start_round`, `wait_all_ready`, `end_round`, `wait_complete`, `wait_acked`, `stats`). Com `ORDERING=total`, `seq` é o `k` do comando no remetente, então o log da réplica continua `[[remetente, k], ...]` e as Métricas 1, 2 e 3 funcionam sem mudança. A `TotalOrderMulticast` expõe `currentRound` da camada FIFO, que o peer lê no `on_deliver` para descartar entregas atrasadas de uma rodada anterior.
- **Seleção por ambiente.** O peer lê `ORDERING` (padrão `fifo`; outro valor faz o peer sair na partida) e cria um `TotalOrderMulticast` ou o `ReliableFifoMulticast` da Parte 2. A aplicação não importa `socket`, `reliability`, `transport` nem `total_order`.
- **Arquivos novos:** [total_order.py](total_order.py) (lógica pura do Lamport, `LamportQueue`) e [total_order_multicast.py](total_order_multicast.py) (`TotalOrderMulticast`: threads, filas e ligação com a camada FIFO). Também mudaram [peerCommunicatorUDP.py](peerCommunicatorUDP.py) (seleção por `ORDERING` e custo C6 no relatório), [multicast.py](multicast.py) (só contadores de custo, C6), [comparisonServer.py](comparisonServer.py) (Métrica 4) e os scripts (`ORDERING`).
- **Não mudaram:** [bank.py](bank.py), [workload.py](workload.py), [reliability.py](reliability.py) e [transport.py](transport.py).

### Dentro da TotalOrderMulticast: threads e travas

```mermaid
flowchart LR
  subgraph MAIN["thread principal do peer"]
    API["multicast(cmd)<br/>end_round()"]
  end
  subgraph TOM["TotalOrderMulticast"]
    LQ["LamportQueue da rodada<br/>relógio, fila (ts, ID), confirmações<br/>sempre sob self.cond"]
    CB["_on_inner_deliver<br/>callback da camada FIFO"]
    OUTQ[["fila de saída outq<br/>itens em ts crescente"]]
    SND["Sender: thread de envio única<br/>sob sendLock"]
  end
  subgraph RFM["ReliableFifoMulticast (inner)"]
    TX["multicast() / end_round()"]
    RX["thread receptora<br/>segura roundLock"]
  end
  NET(("UDP 6789"))
  APP["peer: on_deliver(sender, k, cmd)<br/>bank.apply"]

  API -- "(1) CMD ou TEND: stamp() e put sob self.cond" --> OUTQ
  OUTQ -- "(2) um item por vez" --> SND
  SND -- "(3) único chamador do FIFO interno" --> TX
  TX --> NET
  NET --> RX
  RX -- "(4) DATA com C5, FIFO por remetente" --> CB
  CB -- "(5) observe, on_cmd, on_tack, on_tend, pop_deliverable" --> LQ
  CB -- "(6) TACK: stamp() e put, nunca envia" --> OUTQ
  CB -- "(7) comandos liberados, fora de self.cond" --> APP
```

- **Uma fila de saída e uma única thread de envio.** Só a thread `Sender` chama `multicast()` e `end_round()` da camada FIFO interna. O contador `nextSeq` da camada FIFO não tem trava, e `netsim.send` pode dormir; com um único chamador, nem um nem outro é problema.
- **Carimbo e enfileiramento juntos.** Cada CMD, TACK e TEND recebe o `ts` (`stamp()`) sob `self.cond`, no mesmo trecho em que entra na fila. Como a fila é FIFO, cada peer põe as suas mensagens no canal em ordem crescente de `ts`, a hipótese do passo 1 da prova.
- **A thread receptora nunca envia.** O callback roda na thread receptora da camada FIFO, que segura a trava da rodada (`roundLock`). Ele só atualiza a `LamportQueue` e enfileira o TACK.
- **Entrega à aplicação fora da trava da camada.** Os comandos liberados por `pop_deliverable()` são passados ao `on_deliver` do peer depois de soltar `self.cond`, ainda na thread receptora e em ordem total.
- **O END interno é um item especial da fila**, pedido só quando as condições de [Fim da rodada](#fim-da-rodada) valem.
- **Ordem das travas:** `sendLock` antes das travas da camada FIFO; `sendLock` antes de `self.cond`; `roundLock` antes de `self.cond`. Ninguém chama a camada FIFO segurando `self.cond`. `start_round` segura `sendLock` ao trocar de rodada, e a thread de envio descarta, com uma linha de log, um item que sobrou de uma rodada que terminou por timeout.

## Considerações sobre garantia de consistência

### O argumento

O banco é uma **máquina de estados replicada**: toda réplica começa a rodada no mesmo estado (A e B com `100000` centavos), e `Bank.apply` é determinístico e só usa inteiros. Se todas as réplicas aplicarem os mesmos comandos na mesma ordem, terminam no mesmo estado, com o mesmo `hash`, em qualquer máquina.

A camada FIFO confiável da Parte 2 já garantia **os mesmos comandos** em toda réplica (sem perda nem duplicata). Faltava **a mesma ordem**. O multicast totalmente ordenado garante exatamente isso ([Por que é correto](#por-que-é-correto)), e essa ordem única respeita a ordem de envio de cada peer. Para as operações que passam pelo multicast, o resultado é **consistência sequencial** (Tanenbaum & van Steen, Cap. 7): tudo se passa como se as operações de todos os peers fossem executadas numa única sequência, igual para todas as réplicas, em que as operações de cada peer aparecem na ordem em que ele as emitiu.

Não é uma garantia probabilística: sob as hipóteses de [O que a garantia não cobre](#o-que-a-garantia-não-cobre) (canais FIFO confiáveis e nenhum peer parado), a ordem total termina consistente porque a regra de entrega não deixa outra possibilidade. A FIFO também pode terminar consistente, quando a rede entrega na ordem certa ou os comandos trocados comutam.

### A evidência

Experimento: [scripts/run_experiments.sh](scripts/run_experiments.sh) no commit `4b1cef1`, com a árvore limpa (o cabeçalho de cada arquivo registra `commit 4b1cef1 clean`), em 2026-12-11. Docker Compose, `N_PEERS=3`, `WORKLOAD_SEED=42`. Cada cenário roda uma vez com `ORDERING=fifo` e uma com `ORDERING=total`; **só `ORDERING` muda**. Nos 6 arquivos o script saiu com código 0, a Métrica 1 deu `OK` nos 3 peers em todas as rodadas, o `check_logs.py` achou 0 violações de FIFO e não houve linha `ERROR`, `WARNING` nem `giving up`. Resumo completo em [docs/evidencias/parte3-resumo.md](docs/evidencias/parte3-resumo.md).

| Cenário | NETEM | Carga | `AUTO_ROUNDS` | Saídas |
|---|---|---|---|---|
| sem-netem | vazio | `random` | `20,20,20` | [fifo](docs/evidencias/parte3/parte3-fifo-sem-netem.txt), [total](docs/evidencias/parte3/parte3-total-sem-netem.txt) |
| netem | `delay 50ms 40ms loss 5%` | `random` | `20,20,20` | [fifo](docs/evidencias/parte3/parte3-fifo-netem.txt), [total](docs/evidencias/parte3/parte3-total-netem.txt) |
| tanenbaum | `delay 50ms 40ms` | `tanenbaum` | `1,1,1,1,1` | [fifo](docs/evidencias/parte3/parte3-fifo-tanenbaum.txt), [total](docs/evidencias/parte3/parte3-total-tanenbaum.txt) |

**As métricas do comparisonServer**, calculadas a cada rodada sobre os relatórios das réplicas:

- **Métrica 1** (FIFO e completude): cada réplica entregou todos os comandos de cada remetente, uma vez e na ordem de envio (`Peer log i: OK`).
- **Métrica 2** (ordem global): número de posições do log em que alguma réplica difere do peer 0 (`Found N unordered message rounds`). O `run_scenario.sh` não imprime o cabeçalho desta métrica, então a linha aparece logo depois da Métrica 1.
- **Métrica 3** (consistência): `CONSISTENT` se todas as réplicas têm o mesmo `hash` de saldos e nenhum comando teve resultado diferente (`OK` numa réplica, `RECUSADO` noutra). `Balance diff` é, por conta, o maior saldo menos o menor, em centavos.
- **Métrica 4** (custo, contrato C6): datagramas por comando e latência entre o `multicast` e a entrega na própria réplica.

**Tabela de consistência (Métrica 3)** e posições fora de ordem em relação ao peer 0 ("Found N unordered", a Métrica 2):

| Cenário | Ordering | Rodadas × cmds/peer | CONSISTENT | DIVERGENT | Maior Balance diff (centavos) | Found N unordered (por rodada; soma) | Comandos com resultado diferente (por rodada) |
|---|---|---|---:|---:|---|---|---|
| sem-netem | fifo | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 2; soma 2 | 0, 0, 0 |
| sem-netem | total | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 0; soma 0 | 0, 0, 0 |
| netem | fifo | 3 × 20 | 0 | 3 | `A=11979 B=32991` (rodada 3) | 56, 57, 59; soma 172 | 0, 0, 7 |
| netem | total | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 0; soma 0 | 0, 0, 0 |
| tanenbaum | fifo | 5 × 1 | 0 | 5 | `A=100 B=0` (todas as rodadas) | 3, 2, 3, 3, 3; soma 14 | 0, 0, 0, 0, 0 |
| tanenbaum | total | 5 × 1 | 5 | 0 | `A=0 B=0` | 0, 0, 0, 0, 0; soma 0 | 0, 0, 0, 0, 0 |

O mesmo cenário do livro, nas duas camadas:

![run_scenario com ORDERING=fifo e carga tanenbaum: Métrica 3 DIVERGENT](docs/img/02-fifo-tanenbaum-divergent.png)

*Figura 2 — `ORDERING=fifo`, carga `tanenbaum`, `delay 50ms 40ms` (execução de ilustração, fora de `docs/evidencias/`): Métrica 1 OK em todas as rodadas; Métrica 3 `DIVERGENT` (`Balance diff: A=100 B=0`) em 4 das 5 rodadas e `CONSISTENT` na 4ª, quando a rede entregou `DEPOSITAR A` e `JUROS A` na mesma ordem nas 3 réplicas: consistência por acaso, não por garantia.*

![run_scenario com ORDERING=total e carga tanenbaum: Métrica 3 CONSISTENT](docs/img/03-total-tanenbaum-consistent.png)

*Figura 3 — o mesmo cenário com `ORDERING=total`: Métrica 3 `CONSISTENT` e `Found 0 unordered message rounds`.*

**Tabela de custo (Métrica 4)**, resumida por cenário. Cada célula é o **intervalo mínimo–máximo** entre as rodadas do cenário (um valor só quando todas as rodadas deram o mesmo). A tabela rodada a rodada está em [parte3-resumo.md](docs/evidencias/parte3-resumo.md#tabela-2--custo-métrica-4).

| Cenário | Ordering | cmds/rodada | datagrams/rodada | per_cmd | lat_p50_ms | lat_p95_ms | lat_max_ms |
|---|---|---:|---:|---:|---:|---:|---:|
| sem-netem | fifo | 60 | 399 | 6.65 | 0 | 1 | 2–3 |
| sem-netem | total | 60 | 1136–1137 | 18.93–18.95 | 1 | 1–5 | 2–10 |
| netem | fifo | 60 | 411–422 | 6.85–7.03 | 0 | 0–1 | 0–2 |
| netem | total | 60 | 1190–1199 | 19.83–19.98 | 227–339 | 401–516 | 505–550 |
| tanenbaum | fifo | 3 | 54 | 18.00 | 0–1 | 0–1 | 0–1 |
| tanenbaum | total | 3 | 108 | 36.00 | 107–150 | 137–168 | 137–168 |

`datagrams` soma, nos 3 peers, os READY/DATA/END enviados pela primeira vez, os ACKs da camada confiável e as retransmissões; `per_cmd = datagrams / cmds`; `lat_*` são percentis do tempo entre o `multicast` de um comando e a sua aplicação na própria réplica (contrato C6).

### Leitura

- **Mesma semente, mesma rede, só muda `ORDERING`.** Com atraso (`netem` e `tanenbaum`), a FIFO divergiu em todas as 8 rodadas: no `netem` a maior diferença foi `A=11979 B=32991` centavos, com 7 comandos de resultado diferente na rodada 3 (saques aceitos numa réplica e recusados em outra); no `tanenbaum`, `A=100 B=0` em todas as 5 rodadas, os R$ 1,00 do exemplo do livro. A ordem total terminou `CONSISTENT` em **11 de 11** rodadas dos três cenários, com `Balance diff: A=0 B=0` e `Found 0 unordered message rounds` em todas.
- **FIFO sem netem: consistente por acaso de tempo.** Sem atraso, a rede local do Docker entrega quase tudo na ordem de envio, e as 3 rodadas FIFO terminaram `CONSISTENT`. Mesmo assim, na rodada 3 a Métrica 2 achou 2 posições fora de ordem (`Found 2 unordered message rounds`) e a Métrica 3 deu `CONSISTENT`, com 0 comandos de resultado diferente: as réplicas aplicaram comandos em ordens diferentes, e os comandos trocados comutavam. Com outros comandos, ou outro atraso, a mesma troca divergiria.
- **Ordem total: consistente por garantia.** Na ordem total a Métrica 2 deu 0 em todas as rodadas: as réplicas não só terminaram iguais, aplicaram exatamente a mesma sequência, com e sem atraso e perda.

### O preço da garantia

A consistência sequencial custa **mensagens** e **latência**.

**Mensagens.** Pelo contrato C6, numa rodada com N peers e n comandos por peer, cada peer envia pela primeira vez:

| Ordering | READY/DATA/END enviados por peer | Valor com N=3, n=20 | Medido (`data sent` em todas as linhas `Round N finished`) |
|---|---|---:|---|
| fifo | `N·(n + 2)` | 66 | 66 |
| total | `N·(N·n + 3)` | 189 | 189 |

Na FIFO cada comando vira N datagramas de DATA; na ordem total vira N (o CMD) mais N para cada um dos N−1 TACKs, ou seja, o número de DATA por comando cresce com N², e cada DATA tem o seu ACK. Medido sem netem, o custo foi de **6.65 datagramas por comando na FIFO e 18.93–18.95 na ordem total**; com `delay 50ms 40ms loss 5%`, 6.85–7.03 × 19.83–19.98. No `tanenbaum`, com 1 comando por peer, o READY e o END de cada rodada pesam mais: 18.00 × 36.00.

**Latência.** Na FIFO, o peer aplica o próprio comando assim que a cópia que enviou a si mesmo volta, sem esperar ninguém: `lat_max_ms` ficou entre 0 e 3 ms em todas as rodadas FIFO. Na ordem total, o próprio comando só é aplicado quando chegam os TACKs dos outros N−1 peers, e cada TACK depende de uma ida (o CMD) e de uma volta (o TACK) pela rede. Sem netem isso quase não aparece (`lat_max_ms` até 10); com `delay 50ms 40ms loss 5%`, a mediana ficou entre 227 e 339 ms e o máximo entre 505 e 550 ms; no `tanenbaum` (`delay 50ms 40ms`), mediana entre 107 e 150 ms.

![run_scenario com ORDERING=total, delay 50ms 40ms loss 5%: CONSISTENT e Métrica 4](docs/img/04-total-netem-metric4.png)

*Figura 4 — `ORDERING=total` com `delay 50ms 40ms loss 5%` (execução de ilustração, fora de `docs/evidencias/`; por isso os números diferem da tabela acima): Métrica 3 `CONSISTENT` e a linha `Metric 4 (cost)` de cada rodada.*

**Outras abordagens** (não implementadas aqui; comparação qualitativa):

- **Sequenciador central**: cada comando custa o comando mais um número de ordem difundido pelo sequenciador, ou seja, as mensagens crescem com N e não com N². A entrega espera só o sequenciador, não todos os peers. Em troca, o sequenciador é um ponto único de falha e um gargalo, e substituí-lo exige um algoritmo de eleição.
- **ISIS**: também da ordem de N mensagens por comando, sem processo especial, mas com três etapas por comando (envio, propostas e decisão), o que aumenta a latência, e com a mesma dependência de todos os peers responderem.
- **Consistência mais fraca (Cap. 7)**: ordem causal, ou deixar comandos que comutam (como dois `DEPOSITAR`) fora da ordem total, coordenaria menos e custaria menos. Mas `DEPOSITAR` e `JUROS` na mesma conta não comutam e não têm relação causal entre si, então só uma ordem total resolve o exemplo do livro.

### O que a garantia não cobre

- **Falha ou parada de um peer.** A regra exige a confirmação dos N peers. Se um peer para, nenhum CMD a partir daí completa as confirmações, e a entrega trava em todas as réplicas até o `ROUND_TIMEOUT_S`. Não há detector de falhas, troca de grupo nem recuperação.
- **N fixo.** O grupo tem tamanho `N_PEERS` desde a partida; ninguém entra nem sai durante o experimento.
- **ID pela posição na lista do GroupMngr.** O desempate usa o ID do peer, que é a posição dele na lista do GroupMngr; se a lista mudar de ordem entre rodadas, o mesmo processo pode receber outro ID. Um ID estável continua pendente desde a Parte 2.
- **Sem autenticação.** Quem alcançar a porta UDP 6789 pode forjar CMD, TACK ou TEND, e um TACK forjado pode liberar a entrega antes da hora. O JSON validado impede execução de código, não mensagens falsas.
- **Leituras.** A consulta de saldo é leitura local da réplica e não passa pelo multicast, então pode ver um estado que ainda não tem os comandos mais recentes. A consistência sequencial vale para as operações enviadas por multicast.
- **Desistência da camada confiável.** A camada FIFO desiste de um datagrama depois de `MAX_RETRIES` (100) retransmissões. Pela leitura do código, a réplica que não o recebeu para de entregar, sem nunca violar a ordem, e a rodada termina por timeout.

## Como verificamos que os testes testam

`python3 -m unittest discover tests` roda **180 testes**, todos OK, sem rede e sem Docker.

![Saída de python3 -m unittest discover tests: 180 testes, OK](docs/img/01-testes.png)

*Figura 5 — `python3 -m unittest discover tests`: `Ran 180 tests`, `OK`.*

Os testes da ordem total:

- [tests/test_total_order.py](tests/test_total_order.py) testa a `LamportQueue` isolada: regra do relógio, desempate por ID, exigência das N confirmações, TACK antes do CMD, bloqueio no início da fila, duplicatas e o cenário do livro. O teste principal é uma **simulação de 3 processos com canais FIFO e entrega em ordem aleatória, em 200 sementes**: em todas, todas as réplicas entregam os mesmos CMDs na mesma ordem `(ts, remetente)`.
- [tests/test_total_order_multicast.py](tests/test_total_order_multicast.py) testa a camada com threads: `ts` crescente na fila de saída com a thread principal e a receptora enfileirando ao mesmo tempo, END interno só depois dos TENDs e TACKs, mensagens malformadas descartadas, entregas atrasadas de outra rodada ignoradas, e 3 instâncias numa rede falsa em memória, com atraso aleatório e FIFO por canal, terminando com logs e saldos idênticos.
- [tests/test_cost.py](tests/test_cost.py) testa a linha da Métrica 4 (somas, percentis, `per_cmd` com 2 casas, relatório sem `stats`).

Um teste que passa não prova nada se também passaria com o código errado. Por isso, **durante o desenvolvimento, fizemos mutações**: alteramos uma cópia do código para quebrar uma parte da regra e rodamos o teste correspondente contra a cópia. As mutações registradas no [CHANGES.md](CHANGES.md):

| Mutação (feita durante o desenvolvimento) | Teste | Resultado com a mutação |
|---|---|---:|
| `total_order.py`: desempate pela ordem de chegada no lugar do ID do remetente | simulação das 200 sementes | réplicas divergentes em 186 de 200 sementes |
| `total_order.py`: entrega com menos que N confirmações | simulação das 200 sementes | réplicas divergentes em 162 de 200 sementes |
| `total_order_multicast.py`: `stamp()` separado do enfileiramento | ordem da fila de saída (`TestQueueOrder`) | falhou em 10 de 10 execuções |

Os números são do histórico do projeto, registrados no [CHANGES.md](CHANGES.md) (entradas da Parte 3 #2 e das correções da revisão); não são saída de um teste versionado.

## Como rodar

Precisa de Linux ou WSL 2 (o `run_scenario.sh` usa `git` e o `timeout` do coreutils, que o macOS não traz), Docker com Compose v2 e `python3` no host (só a biblioteca padrão, para os testes e o `check_logs.py`). Clone com `git clone`: o script registra o commit no cabeçalho.

**Testes:**

```sh
python3 -m unittest discover tests
```

**Um cenário local** (GroupMngr, comparisonServer e N peers no Compose):

```sh
ORDERING=total N_PEERS=3 AUTO_ROUNDS=20,20,20 scripts/run_scenario.sh "delay 50ms 40ms loss 5%"
```

O argumento é o `NETEM` (`""` = rede sem atraso nem perda). O script apaga e recria `logs/`, sobe o Compose, imprime as Métricas 1 a 4 de cada rodada, roda o `check_logs.py`, procura `ERROR` e `WARNING` em todas as rodadas e derruba os contêineres no fim. Os relatórios de cada réplica ficam em `logs/logfile<ID>-r<rodada>.json`.

| Variável | Padrão | Efeito |
|---|---|---|
| `ORDERING` | `fifo` | `fifo` (Parte 2) ou `total` (Lamport) |
| `N_PEERS` | 6 | número de peers (réplicas) |
| `AUTO_ROUNDS` | vazio (modo interativo) | rodadas e comandos por peer, ex.: `20,20,20` |
| `WORKLOAD` | `random` | `random` ou `tanenbaum` |
| `WORKLOAD_SEED` | 42 | semente da carga `random`, a mesma em todos os peers |
| `NETEM` | vazio | parâmetros do `tc netem` no UDP entre peers |

**A matriz de experimentos** (os 3 cenários, com `fifo` e `total`):

```sh
sh scripts/run_experiments.sh
```

Exige a árvore do git limpa (aborta antes de qualquer cenário se `git status --porcelain` não estiver vazio), para que o cabeçalho de cada evidência registre `clean`. Grava as saídas em `/tmp` e só as move para [docs/evidencias/parte3/](docs/evidencias/parte3/) no fim.

![docker compose ps com os 5 contêineres](docs/img/06-containers.png)

*Figura 6 — `docker compose ps` com `N_PEERS=3`: GroupMngr, comparisonServer e 3 peers.*

**Máquinas diferentes.** [scripts/run_servers.sh](scripts/run_servers.sh) sobe o GroupMngr e o comparisonServer, e [scripts/run_peer.sh](scripts/run_peer.sh) sobe um peer por máquina, os dois com `docker run --network host`. Nenhum endereço é fixo: `SERVER_ADDR` e `GROUPMNGR_ADDR` são obrigatórios.

```sh
# na máquina dos servidores
SERVER_ADDR=<endereço-dos-servidores> GROUPMNGR_ADDR=<endereço-dos-servidores> \
  N_PEERS=3 AUTO_ROUNDS=20,20,20 ORDERING=total sh scripts/run_servers.sh

# em cada máquina de peer (um peer por máquina)
SERVER_ADDR=<endereço-dos-servidores> GROUPMNGR_ADDR=<endereço-dos-servidores> \
  N_PEERS=3 ORDERING=total sh scripts/run_peer.sh
```

`ORDERING`, `N_PEERS`, `WORKLOAD` e `WORKLOAD_SEED` precisam ser iguais em todos os peers. Os servidores não leem `ORDERING`; ele é repassado só para ficar registrado no contêiner. Portas a liberar: **TCP 5678** (comparisonServer), **TCP 5679** (cada peer), **TCP 5680** (GroupMngr) e **UDP 6789** (multicast entre peers). O passo a passo, atualizado para a Parte 3 (imagem `mpcomm-parte3`, que o `run_peer.sh` constrói sozinho), está em [docs/execucao-distribuida.md](docs/execucao-distribuida.md).

## Demonstração na nuvem

A comparação FIFO × total também rodou em 4 VMs t3.micro da AWS Learner Lab, em 2026-12-11, com o código do commit `e661759` (mesmo código de `4b1cef1`: nenhum `.py`, `.sh` ou `.yml` mudou entre os dois): uma VM por processo, `docker run --network host` e **sem NETEM**, de modo que o atraso é o da rede real entre us-east-1 e us-west-2. Variáveis: `N_PEERS=3`, `WORKLOAD_SEED=42` e, nos peers, `PEER_IP_MODE=public`. Os comandos exatos e as saídas do comparisonServer e dos 3 peers estão em [docs/evidencias/parte3-nuvem.txt](docs/evidencias/parte3-nuvem.txt).

| VM | Região | IP público | Papel |
|---|---|---|---|
| mpcomm-server | us-east-1 | 100.26.139.68 | GroupMngr + comparisonServer |
| peer-east-2 | us-east-1 | 54.163.16.69 | peer 0 |
| peer-east-1 | us-east-1 | 13.222.171.197 | peer 1 |
| peer-west-1 | us-west-2 | 34.219.227.181 | peer 2 |

O ID de cada peer é a posição dele na linha `List of Peers` do comparisonServer.

| Execução | `ORDERING` | Carga | Rodadas × cmds/peer | Métrica 3 | Found N unordered (por rodada) | Balance diff (por rodada) | per_cmd (por rodada) | lat_p50_ms (por rodada) |
|---|---|---|---|---|---|---|---|---|
| 1 | total | `tanenbaum` | 5 × 1 | 5 `CONSISTENT` | 0, 0, 0, 0, 0 | `A=0 B=0` em todas | 37.00 em todas | 62 em todas |
| 2 | total | `random` | 2 × 20 | 2 `CONSISTENT` | 0, 0 | `A=0 B=0`, `A=0 B=0` | 18.95, 18.93 | 60, 60 |
| 3 | fifo | `random` | 2 × 20 | 2 `DIVERGENT` | 57, 51 | `A=5020 B=908`, `A=32 B=3148` | 6.65, 6.65 | 0, 0 |

Com o atraso real entre as regiões e a mesma semente, a ordem total terminou `CONSISTENT` em **7 de 7** rodadas, com `Found 0 unordered message rounds` em todas, e a FIFO terminou `DIVERGENT` em **2 de 2**. Na ordem total, a mediana de 60–62 ms é o atraso real da rede: o próprio comando só é aplicado depois do TACK de um peer da outra região, ou seja, depois de cerca de uma ida e volta entre us-east-1 e us-west-2 (no Docker local esse atraso vinha do NETEM); na FIFO, que não espera ninguém, a mediana ficou em 0. O `data sent` de cada peer bateu com as fórmulas do C6 em todas as linhas `Round N finished`: 18 = 3·(3·1+3) na Execução 1, 189 = 3·(3·20+3) na Execução 2 e 66 = 3·(20+2) na Execução 3.

![Instâncias EC2 em us-east-1: mpcomm-server, peer-east-1 e peer-east-2](docs/img/07-nuvem-instancias.png)

*Figura 7 — us-east-1: `mpcomm-server` (GroupMngr + comparisonServer), `peer-east-1` e `peer-east-2` em execução.*

![Instâncias EC2 em us-west-2: peer-west-1](docs/img/07b-nuvem-instancias.png)

*Figura 8 — us-west-2: `peer-west-1` em execução; a `peer-west-2`, parada, não foi usada.*

## Notas de medição

- **Retransmissão não é perda.** O contador `retransmissions` inclui reenvios sem perda nenhuma, por exemplo o READY enviado a um peer que ainda não entrou na rodada: mensagem de rodada futura não recebe ACK, e o remetente a reenvia depois do timeout. Por isso houve retransmissões até sem netem (de 0 a 2 por peer e rodada, nos dois orderings).
- **`acks sent`** é igual a `data sent` mais as duplicatas recebidas: cada duplicata (retransmissão cujo ACK se perdeu) recebe outro ACK.
- **`lat_ms`** é o tempo entre o `multicast` de um comando e a sua aplicação **na própria réplica**, não nas outras. Na FIFO é perto de 0 porque a cópia própria volta pelo loopback, que no Docker não passa pela interface onde o `NETEM` age, e não espera ninguém. Na ordem total inclui a espera pelos TACKs dos outros peers.
- **Use `NETEM`, não o `netsim`, para a Métrica 4.** O `netsim.py` atrasa também o envio para si mesmo e não atinge o ACK, que sai direto pelo socket; os números de latência e de custo ficariam distorcidos em relação a uma rede real. Todas as evidências desta parte usam `NETEM`.

## Limitações

- Um peer parado trava a entrega de todos até o timeout da rodada; não há tolerância a falhas.
- N fixo durante o experimento, e ID do peer dado pela posição na lista do GroupMngr.
- Sem autenticação no XML-RPC nem no UDP.
- O modo interativo do comparisonServer não espera os N peers se registrarem (pendente desde a Parte 2); use `AUTO_ROUNDS`.
- Cada mensagem (um CMD com o seu comando) precisa caber num datagrama de 1024 bytes; maior que isso é recusada no envio.
- O custo da ordem total cresce com N² mensagens por comando; os experimentos usam N=3.

## Partes anteriores

- **Parte 1** — [beatrizgerogiannis/mpcomm-parte1](https://github.com/beatrizgerogiannis/mpcomm-parte1): XML-RPC no lugar de sockets crus, multicast confiável em UDP e FIFO por remetente.
- **Parte 2** — [beatrizgerogiannis/mpcomm-parte2](https://github.com/beatrizgerogiannis/mpcomm-parte2): banco replicado sobre o multicast FIFO, Métrica 3 e a divergência das réplicas medida.