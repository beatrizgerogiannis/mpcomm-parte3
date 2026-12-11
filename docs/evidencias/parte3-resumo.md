# Parte 3 — resumo das evidências locais (FIFO × total)

- **Data:** 2026-12-11, execuções das 15:57:42 às 15:59:02 (horários dos cabeçalhos).
- **Commit de origem:** `4b1cef1`, árvore limpa (os 6 cabeçalhos dizem `commit 4b1cef1 clean`).
- **Comando:** `sh scripts/run_experiments.sh` (chama `scripts/run_scenario.sh` uma vez por cenário e ordering).
- **Parâmetros comuns:** `N_PEERS=3`, `WORKLOAD_SEED=42`; só muda `ORDERING` (`fifo` ou `total`).
- **Cenários:**

| Cenário | NETEM | WORKLOAD | AUTO_ROUNDS | Arquivos |
|---|---|---|---|---|
| sem-netem | `''` (vazio) | `random` | `20,20,20` | [fifo](parte3/parte3-fifo-sem-netem.txt), [total](parte3/parte3-total-sem-netem.txt) |
| netem | `delay 50ms 40ms loss 5%` | `random` | `20,20,20` | [fifo](parte3/parte3-fifo-netem.txt), [total](parte3/parte3-total-netem.txt) |
| tanenbaum | `delay 50ms 40ms` | `tanenbaum` | `1,1,1,1,1` | [fifo](parte3/parte3-fifo-tanenbaum.txt), [total](parte3/parte3-total-tanenbaum.txt) |

Nos 6 arquivos: `código: 0` do cenário, `check_logs código: 0` (0 FIFO violations nos 3 logs), `script código: 0` na última linha, Métrica 1 `OK` nos 3 peers em todas as rodadas e nenhuma linha `ERROR`, `WARNING` ou `giving up`.

## Tabela 1 — consistência (Métrica 3) e posições fora de ordem

"Found N unordered" é a linha `Found N unordered message rounds` de cada rodada, na ordem das rodadas, seguida da soma.

| Cenário | Ordering | Rodadas × cmds/peer | CONSISTENT | DIVERGENT | Maior Balance diff | Found N unordered (por rodada; soma) | Comandos com resultado diferente (por rodada) |
|---|---|---|---:|---:|---|---|---|
| sem-netem | fifo | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 2; soma 2 | 0, 0, 0 |
| sem-netem | total | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 0; soma 0 | 0, 0, 0 |
| netem | fifo | 3 × 20 | 0 | 3 | `A=11979 B=32991` (rodada 3) | 56, 57, 59; soma 172 | 0, 0, 7 |
| netem | total | 3 × 20 | 3 | 0 | `A=0 B=0` | 0, 0, 0; soma 0 | 0, 0, 0 |
| tanenbaum | fifo | 5 × 1 | 0 | 5 | `A=100 B=0` (todas as rodadas) | 3, 2, 3, 3, 3; soma 14 | 0, 0, 0, 0, 0 |
| tanenbaum | total | 5 × 1 | 5 | 0 | `A=0 B=0` | 0, 0, 0, 0, 0; soma 0 | 0, 0, 0, 0, 0 |

Balance diff de cada rodada do fifo netem: `A=2636 B=8450`, `A=3681 B=1986`, `A=11979 B=32991`.

## Tabela 2 — custo (Métrica 4)

Uma linha por rodada (sem média), copiada da linha `Metric 4 (cost)` de cada rodada. Nos cenários `random` as 3 rodadas têm 20 comandos por peer (`cmds=60`); no `tanenbaum`, as 5 rodadas têm 1 comando por peer (`cmds=3`).

| Cenário | Ordering | Rodada | cmds | datagrams | per_cmd | lat_p50_ms | lat_p95_ms | lat_max_ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sem-netem | fifo | 1 | 60 | 399 | 6.65 | 0 | 1 | 2 |
| sem-netem | fifo | 2 | 60 | 399 | 6.65 | 0 | 1 | 3 |
| sem-netem | fifo | 3 | 60 | 399 | 6.65 | 0 | 1 | 2 |
| sem-netem | total | 1 | 60 | 1137 | 18.95 | 1 | 4 | 5 |
| sem-netem | total | 2 | 60 | 1137 | 18.95 | 1 | 5 | 10 |
| sem-netem | total | 3 | 60 | 1136 | 18.93 | 1 | 1 | 2 |
| netem | fifo | 1 | 60 | 411 | 6.85 | 0 | 0 | 0 |
| netem | fifo | 2 | 60 | 412 | 6.87 | 0 | 1 | 2 |
| netem | fifo | 3 | 60 | 422 | 7.03 | 0 | 1 | 1 |
| netem | total | 1 | 60 | 1190 | 19.83 | 339 | 516 | 535 |
| netem | total | 2 | 60 | 1199 | 19.98 | 227 | 405 | 505 |
| netem | total | 3 | 60 | 1193 | 19.88 | 274 | 401 | 550 |
| tanenbaum | fifo | 1 | 3 | 54 | 18.00 | 0 | 0 | 0 |
| tanenbaum | fifo | 2 | 3 | 54 | 18.00 | 0 | 0 | 0 |
| tanenbaum | fifo | 3 | 3 | 54 | 18.00 | 0 | 0 | 0 |
| tanenbaum | fifo | 4 | 3 | 54 | 18.00 | 1 | 1 | 1 |
| tanenbaum | fifo | 5 | 3 | 54 | 18.00 | 0 | 1 | 1 |
| tanenbaum | total | 1 | 3 | 108 | 36.00 | 109 | 138 | 138 |
| tanenbaum | total | 2 | 3 | 108 | 36.00 | 119 | 146 | 146 |
| tanenbaum | total | 3 | 3 | 108 | 36.00 | 118 | 138 | 138 |
| tanenbaum | total | 4 | 3 | 108 | 36.00 | 150 | 168 | 168 |
| tanenbaum | total | 5 | 3 | 108 | 36.00 | 107 | 137 | 137 |

## Conferência das fórmulas do C6

`data_sent` esperado por peer (docs/contratos.md, C6): `N·(n+2)` em fifo e `N·(N·n+3)` em total, com N=3.

| Cenário | Ordering | n | Esperado | `data sent` nas linhas `Round N finished` | Bate? |
|---|---|---:|---:|---|---|
| sem-netem, netem | fifo | 20 | 3·(20+2) = 66 | 66 nas 9 linhas de cada arquivo (3 peers × 3 rodadas) | sim |
| tanenbaum | fifo | 1 | 3·(1+2) = 9 | 9 nas 15 linhas (3 peers × 5 rodadas) | sim |
| sem-netem, netem | total | 20 | 3·(3·20+3) = 189 | 189 nas 9 linhas de cada arquivo | sim |
| tanenbaum | total | 1 | 3·(3·1+3) = 18 | 18 nas 15 linhas | sim |

Conferências adicionais, feitas sobre as mesmas linhas `Round N finished`:

- Em todas as 22 rodadas, `datagrams` da Métrica 4 é igual à soma de `data sent + acks sent + retransmissions` dos 3 peers na mesma rodada. Exemplo: total netem, rodada 1: 3·189 + (197+196+194) + (11+11+14) = 567 + 587 + 36 = 1190.
- Em toda linha, `acks sent = data sent + duplicates discarded` (por exemplo, `189 data sent, 197 acks sent, ..., 8 duplicates discarded`), como o C6 prevê para `acks_sent`.
- `per_cmd` = `datagrams / cmds` com 2 casas em todas as linhas (por exemplo, 1199 / 60 = 19.98).

## Leitura dos resultados

Com a mesma `WORKLOAD_SEED=42`, a ordem FIFO só ficou `CONSISTENT` sem netem (3 de 3); com `delay 50ms 40ms loss 5%` as 3 rodadas terminaram `DIVERGENT` (maior diferença `A=11979 B=32991`, 7 comandos com resultado diferente na rodada 3), e no `tanenbaum` as 5 rodadas terminaram `DIVERGENT` com `Balance diff: A=100 B=0`. Com `ORDERING=total` as 11 rodadas dos três cenários terminaram `CONSISTENT`, com `Balance diff: A=0 B=0` e `Found 0 unordered message rounds` em todas. O custo por comando subiu de 6.65–7.03 (fifo) para 18.93–19.98 (total) nos cenários `random`, e de 18.00 para 36.00 no `tanenbaum`. A latência até a entrega na própria réplica (`lat_ms`, C6) ficou entre 0 e 3 ms em todas as rodadas fifo; no total, chegou a `lat_max_ms=10` sem netem, 505–550 com `delay 50ms 40ms loss 5%` e 137–168 no `tanenbaum`.
