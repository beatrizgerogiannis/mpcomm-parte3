# Execução em máquinas separadas

Para a visão geral do projeto e a explicação de `ORDERING` (`fifo` vs. `total`), veja o [README](../README.md).

Os servidores ficam numa máquina. Cada peer fica numa máquina, porque a porta UDP 6789 é a do host: dois peers no mesmo host disputam essa porta. Não há endereço escrito no código. Quem sobe o processo informa o endereço por variável de ambiente.

O Compose continua válido para o teste local com rede bridge. Este guia é o caminho sem Compose, com `--network host`, que a demonstração na nuvem usa.

## Pré-requisitos

- Docker, com permissão para `docker build` e `docker run`.
- O repositório nesta máquina (os servidores compilam a imagem `mpcomm-parte3`).
- Nas máquinas dos peers, o repositório: `scripts/run_peer.sh` constrói a imagem `mpcomm-parte3` sozinho.
- Um shell POSIX (`sh`), como nos exemplos abaixo.

`--network host` no Linux usa a rede da própria máquina. No Docker Desktop (Windows ou Mac) os contêineres compartilham a rede da VM do Docker: entre eles, `127.0.0.1` funciona; o `localhost` do Windows muitas vezes não alcança essas portas. A conferência é `docker logs`, não o navegador do Windows.

## Variáveis

Obrigatórias nos dois scripts:

| Variável | Valor |
|---|---|
| `SERVER_ADDR` | endereço em que os peers alcançam o comparisonServer |
| `GROUPMNGR_ADDR` | endereço em que os peers alcançam o GroupMngr |

Na mesma máquina dos servidores, os dois podem ser o mesmo endereço. Em máquinas diferentes, é o endereço da máquina dos servidores que as outras conseguem acessar (IP privado da VM na nuvem, ou o público se a porta estiver publicada nele). Não use um IP de exemplo da internet.

Opcionais:

| Variável | Padrão | Papel |
|---|---|---|
| `N_PEERS` | 6 | quantos peers a rodada espera |
| `AUTO_ROUNDS` | vazio | lista de mensagens por rodada, por exemplo `1` ou `20,20`. Vazio deixa o comparisonServer pedindo teclado, e com `docker run -d` não há teclado |
| `WORKLOAD` | `random` | `random` ou `tanenbaum` |
| `WORKLOAD_SEED` | `42` | semente do `random`. Use o mesmo valor em todas as máquinas: os comandos de cada peer vêm de `WORKLOAD_SEED`, da rodada e do ID |
| `ORDERING` | `fifo` | `fifo` ou `total`; `total` liga a ordem total de Lamport. Use o mesmo valor no servidor e em todos os peers |
| `PEER_ADVERTISE_IP` | vazio | se definida, é o IP que o peer registra. Tem prioridade sobre o modo abaixo |
| `PEER_IP_MODE` | `public` | `public` consulta o ipify; `local` usa o nome desta máquina |
| `NETEM` | vazio | parâmetros do `tc netem`, por exemplo `delay 50ms 40ms` |
| `NETEM_IFACE` | `eth0` | interface em que o `NETEM` é aplicado |

Se `SERVER_ADDR` ou `GROUPMNGR_ADDR` faltarem, o script sai na hora com `ERROR:` e não sobe contêiner. O mesmo vale para o processo Python, que chama `constMP.check_required` ao começar.

## Portas para liberar na entrada

Na máquina dos servidores, entrada:

- TCP 5678, comparisonServer
- TCP 5680, GroupMngr

Em cada máquina de peer, entrada:

- TCP 5679, sinal de início vindo do comparisonServer
- UDP 6789, multicast entre peers

Os peers também precisam alcançar TCP 5678 e TCP 5680 na máquina dos servidores. O comparisonServer precisa alcançar TCP 5679 em cada peer. Com `--network host` essas portas são as do host, não as de uma rede interna do Compose.

## Ordem

Na máquina dos servidores:

```sh
export SERVER_ADDR=<endereço que os peers usam para chegar aqui>
export GROUPMNGR_ADDR=<o mesmo endereço, se os dois servidores estão aqui>
export N_PEERS=<quantidade de peers>
export AUTO_ROUNDS=1
export WORKLOAD=random
export WORKLOAD_SEED=42
export ORDERING=total
sh scripts/run_servers.sh
```

Espere os dois contêineres de pé (`docker ps`). Em cada máquina de peer, com os mesmos `SERVER_ADDR`, `GROUPMNGR_ADDR`, `N_PEERS`, `WORKLOAD`, `WORKLOAD_SEED` e `ORDERING`:

```sh
export ORDERING=total
export PEER_ADVERTISE_IP=<endereço que os outros usam para chegar neste peer>
sh scripts/run_peer.sh
```

Qual IP anunciar depende de quem alcança quem. Com todas as VMs na mesma VPC, `PEER_ADVERTISE_IP` com o IP privado da placa funciona. Entre regiões da AWS o IP privado não é roteável: deixe `PEER_ADVERTISE_IP` vazia e use `PEER_IP_MODE=public`, e use também o IP público dos servidores em `SERVER_ADDR` e `GROUPMNGR_ADDR`. Na AWS o IP público recebe o UDP (tradução 1:1 para o IP privado, com a porta liberada no security group). Atrás de um NAT doméstico ou compartilhado, não recebe.

Um peer por máquina. O segundo `run_peer.sh` na mesma máquina remove o contêiner `mpcomm-peer` anterior, porque a porta UDP 6789 não comporta dois.

`NETEM` é opcional. Com `--network host` ele altera a interface do host (`NETEM_IFACE`, padrão `eth0`), não uma interface só do contêiner. O script avisa antes de subir. Enquanto o peer existir, o `tc` continua nessa interface.

## Logs

```sh
docker logs mpcomm-groupmngr
docker logs mpcomm-comparison
docker logs mpcomm-peer
```

`-f` acompanha. A rodada terminou bem quando o comparisonServer imprime `Peer log 0: OK` (e o mesmo para os outros peers) e `All peers delivered every message`. `DIVERGENT` na Métrica 3 não é falha com `ORDERING=fifo` (as réplicas podem discordar do saldo). Com `ORDERING=total` é falha: o esperado é `CONSISTENT` em todas as rodadas.

## Como derrubar

Na máquina dos servidores:

```sh
docker rm -f mpcomm-groupmngr mpcomm-comparison
```

Em cada peer:

```sh
docker rm -f mpcomm-peer
```

Se usou `NETEM`, remover o contêiner não desfaz o `tc` sozinho. Na interface que foi alterada: `sudo tc qdisc del dev "$NETEM_IFACE" root`.

## Problemas comuns

**Firewall.** A rodada não começa e o comparisonServer fica em `waiting for N peers` ou o peer repete `Group manager not available`. A porta de entrada está fechada. Libere as quatro portas da seção acima, no grupo de segurança da nuvem e no firewall do sistema.

**IP público e IP privado.** `PEER_IP_MODE=public` pergunta o IP visto na internet. Atrás de um NAT compartilhado esse IP não entrega UDP ao peer; numa VM da AWS com IP público, entrega. O GroupMngr, o comparisonServer e os peers devem ser anunciados com o endereço que a rota realmente alcança: o privado dentro de uma VPC, o público entre regiões. Como o ACK é casado pelo ID de quem confirma (#12), o IP de origem dos pacotes não precisa coincidir com o IP registrado.

**NAT.** Dois peers atrás do mesmo NAT, ambos com o IP público, ficam indistinguíveis e o UDP de volta não chega. Cada peer precisa de um endereço próprio alcançável pelos outros, em geral o IP privado da máquina, com as portas liberadas nessa rede.

**`127.0.0.1` fora da própria máquina.** Serve só para processos na mesma rede de host. Outra máquina não alcança o loopback da primeira.

**Docker Desktop.** `127.0.0.1` no Windows pode não ser o `127.0.0.1` dos contêineres com `--network host`. Para a prova local abaixo, leia `docker logs`. Na nuvem Linux, `--network host` é a rede da VM.

**`AUTO_ROUNDS` vazio.** O comparisonServer espera um número digitado. Em segundo plano não há stdin. Defina `AUTO_ROUNDS`.

## Prova local: uma máquina, um peer

Servidores e o peer usam `--network host`. `N_PEERS=1`. O endereço é o loopback dessa rede de host.

```sh
export SERVER_ADDR=127.0.0.1
export GROUPMNGR_ADDR=127.0.0.1
export N_PEERS=1
export AUTO_ROUNDS=1
export WORKLOAD=random
export WORKLOAD_SEED=42
sh scripts/run_servers.sh

export PEER_ADVERTISE_IP=127.0.0.1
sh scripts/run_peer.sh

docker logs mpcomm-comparison
```

A saída do comparisonServer tem `Peer log 0: OK` e `All peers delivered every message`. A evidência desta prova está em [evidencias/parte2-host-network.txt](evidencias/parte2-host-network.txt).
