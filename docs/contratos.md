# Contratos do MPComm (Partes 2 e 3)

Formatos e interfaces que os módulos e os integrantes do grupo compartilham. **Não mudar sem combinar com o grupo.** Toda mudança aqui vai também para o `CHANGES.md`.

## Interface de entrega

As duas implementações da entrega (`ReliableFifoMulticast` em `multicast.py` e `TotalOrderMulticast` em `total_order_multicast.py`) seguem a mesma interface, e a aplicação não muda ao trocar uma pela outra:

- `multicast(payload: dict)`
- callback `on_deliver(sender: int, seq: int, payload: dict)`

A aplicação (peer, `bank.py`, `workload.py`) NUNCA importa `socket`, `reliability`, `transport` nem `total_order`.

## C1. Comandos

Payload do DATA (com `ORDERING=total`, vai no campo `cmd` do C5). JSON, valores sempre inteiros — nenhum float.

```json
{"op": "DEPOSITAR", "conta": "A", "valor": 10000}   // centavos (R$ 100,00)
{"op": "SACAR",     "conta": "A", "valor": 50000}   // RECUSADO se saldo < valor
{"op": "JUROS",     "conta": "A", "bp": 100}        // pontos-base: 100 = 1%
```

- Contas `ACCOUNTS = ("A", "B")`, saldo inicial 100000 cada; estado zerado a cada rodada.
- JUROS: `saldo = saldo + saldo * bp // 10000`.
- `Bank.apply(cmd)` retorna `"OK"`, `"RECUSADO"` ou `"INVALIDO"`; nunca lança exceção.
- Consulta é leitura local da réplica (não passa pelo multicast).

## C2. Relatório da réplica (peer → comparisonServer, `submitLog(report)` via xmlrpc)

```json
{"peer": 3,
 "log": [[0, 0], [2, 0], [0, 1]],
 "results": [[0, 0, "OK"], [2, 0, "RECUSADO"], [0, 1, "OK"]],
 "balances": {"A": "102010", "B": "95000"},
 "hash": "<sha256 hex>"}
```

- `balances` como STRING: o xmlrpc só tem inteiro de 32 bits.
- `hash = sha256(json.dumps({conta: int(saldo)}, sort_keys=True, separators=(',', ':')))`.
- `submitLog` continua aceitando a lista antiga `[[sender, seq], ...]` (Métricas 1 e 2).
- Campo opcional `stats` a partir da Parte 3: ver C6.

## C3. Gerador de carga (`workload.py`)

```python
generate(seed, rnd, peer_id, n, mode="random") -> list[dict]
```

- `random`: `random.Random(f"{seed}-{rnd}-{peer_id}")`; 50% DEPOSITAR (1000–20000), 25% SACAR (5000–60000), 25% JUROS (bp 100–500), contas A/B.
- `tanenbaum`: peer 0 → DEPOSITAR A 10000; peer 1 → JUROS A 100; demais → DEPOSITAR B 100.

## C4. Configuração (nenhum IP/endereço fixo no código)

- Obrigatórias: `SERVER_ADDR`, `GROUPMNGR_ADDR` (ausentes = `None`; o import de `constMP` não pode falhar; cada programa chama `constMP.check_required(...)` no início e sai com mensagem clara).
- Opcionais: `N_PEERS` (6), `SERVER_PORT` (5678), `PEER_TCP_PORT` (5679), `GROUPMNGR_TCP_PORT` (5680), `PEER_UDP_PORT` (6789), `PEER_ADVERTISE_IP` (IP que o peer registra), `PEER_IP_MODE` (`public`|`local`).
- Portas a liberar na nuvem: TCP 5678, 5679, 5680 e UDP 6789.
- ACK é casado pelo ID de quem confirma (`acker`), nunca pelo IP de origem do pacote.

## Mensagens UDP (JSON, listas com as mesmas posições da Parte 1)

```
["READY", round, sender]
["DATA",  round, sender, seq, payload]
["END",   round, sender, total]
["ACK",   round, acker, ackedKind, sender, seq]
```

Mensagem codificada > 1024 bytes é recusada no envio (limite do `recvfrom`).

## Parte 3

### ORDERING (variável de ambiente do peer)

- `fifo` (padrão): comportamento da Parte 2.
- `total`: multicast totalmente ordenado (C5).
- Mesmo experimento, mesma `WORKLOAD_SEED`; só muda `ORDERING`.

### C5 — mensagens da ordem total

Payload do DATA da camada FIFO quando `ORDERING=total`. A camada FIFO (`multicast.py`) e o `transport.py` não mudam.

```json
{"t": "CMD",  "ts": 7,  "k": 0, "cmd": {"op": "DEPOSITAR", "conta": "A", "valor": 10000}}
{"t": "TACK", "ts": 9,  "of": [0, 7]}
{"t": "TEND", "ts": 12, "n": 20}
```

- `ts` = relógio de Lamport de quem envia.
- `k` = índice do comando no remetente (0, 1, 2...).
- `of` = `[remetente, ts]` do CMD confirmado.
- `n` = quantos CMD eu enviei na rodada.
- Ordem total = `(ts, ID do remetente)`.
- O próprio CMD conta como confirmação do remetente; cada um dos outros N-1 peers faz multicast de 1 TACK.
- Um CMD é entregue à aplicação quando está no início da fila e tem confirmação dos N peers.
- A aplicação recebe `on_deliver(sender, k, cmd)`: o log continua `[[sender, k], ...]`, então as Métricas 1, 2 e 3 funcionam sem mudança.

### C6 — custo no relatório C2

Campo novo `"stats"`; relatórios sem `stats` continuam válidos.

Exemplo de um peer com N=3, 20 comandos por peer e `ORDERING=total` (`lat_ms` encurtado: tem um valor por comando próprio entregue):

```json
"stats": {"ordering": "total", "cmds_sent": 20, "data_sent": 189, "acks_sent": 191,
          "retransmissions": 4, "lat_ms": [85, 120, 97]}
```

- `cmds_sent` = comandos da aplicação enviados por este peer.
- `data_sent` = datagramas READY/DATA/END enviados pela 1ª vez (inclui os enviados a si mesmo). Numa rodada completa, com N peers e n comandos por peer, cada peer envia a N destinos 1 READY, os seus DATA e 1 END:
  - `fifo`: DATA = n CMDs, então `data_sent = N·(n + 2)`;
  - `total`: DATA = n CMDs + (N-1)·n TACKs + 1 TEND, então `data_sent = N·(N·n + 3)` (N=3, n=20: 189).
- `acks_sent` = ACKs da camada confiável. Sem perda, igual ao número de READY/DATA/END recebidos (189 no exemplo); cada duplicata recebida (retransmissão cujo ACK se perdeu) gera mais um.
- `retransmissions` = reenvios.
- `lat_ms` = para cada comando próprio, ms (inteiro) entre o `multicast` e a entrega à aplicação na própria réplica.

Linha do comparisonServer (formato fixo, uma por rodada). Exemplo ilustrativo de formato (os números não vêm de uma execução):

```
Metric 4 (cost): ordering=total cmds=60 datagrams=1092 per_cmd=18.20 lat_p50_ms=85 lat_p95_ms=210 lat_max_ms=340
```

Sobre os relatórios da rodada:

- `ordering` = o valor comum de `stats.ordering`; `mixed` se os relatórios divergirem.
- `cmds` = soma de `cmds_sent` de todos os peers.
- `datagrams` = soma de `data_sent + acks_sent + retransmissions` de todos os peers.
- `per_cmd` = `datagrams / cmds`, com 2 casas: `"%.2f" % (datagrams / cmds)` do Python (arredondamento half-even sobre o valor em ponto flutuante).
- `lat_p50_ms`, `lat_p95_ms` = percentis pelo método nearest-rank sobre a união de todos os `lat_ms` de todos os peers: com a lista ordenada `L`, `p(q) = L[ceil(q·len(L)) - 1]` (q = 0,50 e 0,95); `lat_max_ms` = maior valor de `L`. Lista vazia: 0 nos três.
- Se QUALQUER relatório da rodada não tiver `stats`: `Metric 4 (cost): n/a (no stats in reports)`.
- Nunca ERROR/WARNING.
