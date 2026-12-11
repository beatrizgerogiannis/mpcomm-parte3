# Trabalho de Sistemas Distribuídos (UFG) — Parte 3

A Parte 3 é a parte final do trabalho: não há Parte 4 (aviso do professor, 11/12/2026).

Prazo: sexta, 11/12/2026, 23:59.

## Escopo

- Ordem total com o multicast totalmente ordenado de Lamport (Tanenbaum & van Steen, Cap. 5), sobre a camada FIFO confiável da Parte 2.
- Verificar com experimentos (FIFO × total, mesma `WORKLOAD_SEED`, com e sem NETEM) que as réplicas ficam `CONSISTENT`.
- Medir o custo (C6, Métrica 4) da ordem total em relação à FIFO.
- **Fora do escopo:** coordenação mais leve (Cap. 7), sequenciador, ISIS, ordem causal, TRANSFERIR, tolerância a falhas de peer.

## Contratos

Ver `docs/contratos.md` (fonte única; não duplicar aqui).

## Arquitetura

```
peer (peerCommunicatorUDP.py)
  -> bank.py / workload.py                  (aplicação)
  -> TotalOrderMulticast                    (total_order_multicast.py, ORDERING=total, pronto, #3)
  -> ReliableFifoMulticast                  (multicast.py)
  -> reliability.py / transport.py / netsim.py

Lógica pura do Lamport: total_order.py (pronto, #2), usada pela TotalOrderMulticast.
```

## Fatos do código para a camada de ordem total

- `multicast()` também envia ao próprio peer (o próprio CMD/TACK/TEND volta pela camada FIFO).
- `on_deliver` roda na thread receptora segurando `roundLock`, e `netsim.send` pode dormir: os TACKs saem por uma fila + thread de envio, nunca de dentro do `on_deliver`.
- `rnd.nextSeq` não tem lock: um único ponto deve chamar o `multicast` interno da camada FIFO.
- `end_round` anuncia `total = nextSeq`: o `end_round` interno só depois do TEND de todos e de todos os TACK enviados.
- O peer lê `mcast.currentRound.number` (e `.myself`) no `onDeliver`: a nova classe expõe `currentRound`.
- `nMsgs` é igual para todos os peers.
- `LamportQueue.on_cmd` não mexe no relógio: chamar `observe(ts)` antes (vale também para TACK e TEND).
- A cópia do próprio comando pode ser entregue antes de `multicast()` retornar; o `lat_ms` do peer já trata isso.

## Arquivos

- `peerCommunicatorUDP.py` — peer: registro, sinal de início, laço de rodadas, relatório C2/C6.
- `bank.py` — réplica do banco (C1).
- `workload.py` — gerador de carga (C3).
- `total_order_multicast.py` — `TotalOrderMulticast` (pronto, #3b): fila de saída + thread de envio sobre o `ReliableFifoMulticast`.
- `total_order.py` — lógica pura do Lamport (`LamportQueue`).
- `multicast.py` — `ReliableFifoMulticast`: UDP, ACK, retransmissão, hold-back FIFO, custo C6.
- `reliability.py` — lógica pura da entrega confiável (`RoundState`, `PendingSends`).
- `transport.py` — codificação JSON das mensagens UDP e limite de 1024 bytes.
- `netsim.py` — simulação de perda/atraso por software.
- `netconfig.py` — IP que o peer registra (C4).
- `constMP.py` — configuração por variáveis de ambiente (C4).
- `GroupMngr.py` — gerenciador de grupo (XML-RPC).
- `comparisonServer.py` — inicia as rodadas e calcula as Métricas 1–4 (Métrica 4 feita, #4).
- `scripts/run_scenario.sh`, `scripts/run_peer.sh`, `scripts/run_servers.sh` — execução.
- `docker-compose.yml`, `Dockerfile`, `requirements.txt` — execução local.
- `tests/` — unittest; `tests/test_total_order.py` cobre `total_order.py`; `tests/test_total_order_multicast.py` cobre a camada; `tests/check_logs.py` verifica os logs.
- `docs/contratos.md`, `CHANGES.md`, `README.md`, `docs/evidencias/`.

## Como testar

```sh
python3 -m unittest discover tests
N_PEERS=3 AUTO_ROUNDS=2,5 scripts/run_scenario.sh ""
N_PEERS=3 AUTO_ROUNDS=2,5 scripts/run_scenario.sh "delay 50ms 40ms loss 5%"
WORKLOAD=tanenbaum AUTO_ROUNDS=1,1,1,1,1 scripts/run_scenario.sh "delay 50ms 40ms"
```

Com `ORDERING=total`, `DIVERGENT` na Métrica 3 é falha do critério (mas a saída não tem ERROR/WARNING por isso).

## Regras de trabalho

- Nenhuma operação de git: só sugerir a mensagem de commit, com `Closes #N` ou `Refs #N`.
- Ler antes de editar; não reescrever o que não foi pedido.
- Lógica nova em módulo puro, com testes.
- Divergência imprime `DIVERGENT`, nunca ERROR/WARNING.
- Nenhum IP fixo (C4).
- Não adicionar dependências.
- Toda mudança de comportamento vai para o `CHANGES.md`.
- Evidências só de commit limpo, em `docs/evidencias/`.
- Use `python3` (não existe `python`).

## Estado

- [x] #1 contratos em `docs/contratos.md`
- [x] #2 `total_order.py`
- [x] #3 `TotalOrderMulticast` — 3a custo C6; 3b camada `ORDERING=total` (branch `issue-3b-total-order-layer`)
- [x] #4 Métrica 4 (Matheus)
- [x] #5 `ORDERING` em compose/scripts + `run_experiments.sh` (Matheus)
- [x] #6 diagramas (Matheus)
- [x] #7 evidências locais (Beatriz)
- [x] #8 nuvem (Beatriz)
- [x] #9 README (Beatriz, prints do Geovanne)
- ~~#10 vídeo (todos)~~ — cancelado (o professor informou em 11/12 que não há vídeo)
- [x] #11 checklist (Beatriz)

Estado geral: Parte 3 entregue.

Adiados da Parte 2: ID estável no GroupMngr; modo interativo esperar os N peers.
