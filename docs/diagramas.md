# Diagramas da Parte 3

Feitos a partir do contrato C5 ([contratos.md](contratos.md)). Valores em reais; o banco guarda centavos.

## Camadas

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

Com `ORDERING=total`, a ordem total fica entre a aplicação e a camada FIFO confiável, sem mudar a camada FIFO nem o `transport.py`. Os servidores falam com os peers só por XML-RPC.

## Divergência na Parte 2 (FIFO), N=3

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

Cada remetente é entregue em ordem FIFO, mas comandos de remetentes diferentes chegam em ordens diferentes, e o peer 0 termina com R$ 1.111,00 enquanto os outros terminam com R$ 1.110,00.

## Ordem total com Lamport, N=3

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

Cada CMD sai com o relógio de Lamport e só é entregue quando está no início da fila ordenada por (ts, ID) e confirmado pelos N peers, então as três réplicas aplicam os comandos na mesma ordem e terminam com R$ 1.111,00.
