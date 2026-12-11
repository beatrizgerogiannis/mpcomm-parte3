# Registro de mudanças

## Passo 1 — Execução local com Docker Compose

Objetivo: rodar o sistema localmente (2 servidores + N peers), sem alterar a lógica de
comunicação. Sem variáveis de ambiente, o código se comporta exatamente como o original.

### constMP.py
- **O que mudou:** `SERVER_ADDR`, `GROUPMNGR_ADDR` e `N` passam a ser lidos das variáveis
  de ambiente `SERVER_ADDR`, `GROUPMNGR_ADDR` e `N_PEERS` (esta convertida para `int`).
  Os valores originais (`'34.203.80.210'` e `6`) continuam como padrão. As portas seguem fixas.
- **Por quê:** os endereços estavam fixos no código, então rodar em outro ambiente exigia
  editar o arquivo. No Compose, os servidores são acessados pelo nome do serviço
  (`groupmngr`, `comparison`).

### peerCommunicatorUDP.py
- **`get_public_ip()`:** com `PEER_IP_MODE=local`, usa `socket.gethostbyname(socket.gethostname())`
  (IP do contêiner). Com o padrão (`public`), continua consultando o api.ipify.org.
  **Por quê:** em rede local o IP público é o mesmo para todos os peers (NAT) e não é
  alcançável pelos outros contêineres; cada peer precisa registrar o IP que tem na rede do Compose.
- **`registerWithGroupManager()`:** até 20 tentativas de conexão ao GroupMngr, com 0,5 s entre
  elas; depois disso o erro original é propagado.
  **Por quê:** no Compose o peer pode subir antes do GroupMngr estar escutando; sem a nova
  tentativa, ele morre com `ConnectionRefusedError`.

### comparisonServer.py
- **O que mudou:** modo automático controlado por `AUTO_ROUNDS` (ex.: `"20"` ou `"20,50"`).
  Se a variável estiver definida e não vazia, `promptUser()` não chama `input()`: usa os valores
  em sequência. Antes de cada rodada, pede a lista ao GroupMngr (op `list`) a cada 0,5 s até
  haver N peers registrados (timeout de 60 s, com mensagem de erro e código de saída 1). Depois
  da última rodada, o processo termina com código 0, **sem** enviar `nMsgs=0` aos peers e **sem**
  enviar `stop` ao GroupMngr. Valores não positivos em `AUTO_ROUNDS` são rejeitados na partida
  (um `0` acionaria o caminho de encerramento do original).
- **Por quê:** permite rodar o experimento sem interação (`docker compose up --exit-code-from comparison`)
  e evita começar uma rodada antes de todos os peers estarem registrados.
- **Detalhe:** o Compose repassa `AUTO_ROUNDS=${AUTO_ROUNDS:-}`, ou seja, a variável existe mas
  fica vazia quando não é definida no host. Por isso "vazia" é tratada como modo interativo.

### Arquivos novos
- **requirements.txt:** só `requests` (já era usado pelo peer), com versão fixada.
- **Dockerfile:** imagem única `python:3.12-slim`, com `iproute2` (para `tc netem` nas etapas
  de perda/atraso), `PYTHONUNBUFFERED=1` (para os `print` aparecerem na hora no log do
  Compose) e código em `/app`.
- **docker-compose.yml:** rede bridge e três serviços: `groupmngr`, `comparison` (com
  `stdin_open`/`tty` para o modo interativo) e `peer` (`replicas: ${N_PEERS:-6}`,
  `PEER_IP_MODE=local`, `cap_add: NET_ADMIN` para o `tc`, diretório de trabalho `/app/logs`
  montado em `./logs` para os `logfile<ID>.log` aparecerem no host sem mudar o código).
  Também foi adicionado `depends_on: groupmngr` a `comparison` e `peer`, que só controla a ordem
  de criação dos contêineres. As novas tentativas continuam necessárias porque o processo pode
  ainda não estar escutando.
- **.gitignore:** `logs/`, `__pycache__/`, `*.pyc`, `.venv/`, `*.log`.

### Não alterado (de propósito, fica para o Passo 2)
Lógica de handshake, envio, recepção e comparação; bugs conhecidos (espera ocupada,
índices da comparação, `recv` de tamanho fixo etc.).

## Passo 2 — Correções do código-base

Correções de bugs do código original que atrapalham a Parte 1. O protocolo de comunicação
(formato das mensagens, portas, handshake, envio e recepção UDP) não mudou.

### peerCommunicatorUDP.py — espera ocupada pelos handshakes
- **O que era:** a thread principal esperava os handshakes com `while (handShakeCount < N): pass`.
- **Por que era problema:** espera ocupada consome 100% de um núcleo enquanto espera e,
  por causa do GIL, disputa CPU com a própria thread `MsgHandler` que precisa receber os
  handshakes. Com vários peers na mesma máquina, isso atrasa todos.
- **O que mudou:** novo `threading.Event` global `allHandshakesReceived`. A thread
  `MsgHandler` chama `.set()` quando `handShakeCount` chega a N; a thread principal chama
  `.wait()`. O Event é recriado no início de cada rodada (antes de criar o `MsgHandler`),
  porque o peer roda várias rodadas no mesmo processo e o Event da rodada anterior já está
  sinalizado. O contador `handShakeCount` continua existindo para os prints (virou
  atributo do `MsgHandler`; ver a correção seguinte).

### peerCommunicatorUDP.py — corrida no contador global `handShakeCount`
- **O que era:** `handShakeCount` era uma variável global, incrementada pela thread
  `MsgHandler` e zerada só no fim de `run()`, depois de enviar o log ao comparisonServer.
- **Por que era problema:** corrida entre rodadas. Assim que o comparisonServer recebe todos
  os logs, ele pode iniciar a rodada seguinte; a thread da rodada nova começa a incrementar o
  contador enquanto a thread da rodada anterior ainda pode executar o `handShakeCount = 0`.
  Se o zero vier depois de algum incremento, handshakes recebidos são perdidos na contagem e
  o peer espera para sempre por um contador que nunca chega a N.
- **O que mudou:** o contador virou atributo da instância (`self.handShakeCount`, iniciado em
  0 no construtor), então cada rodada tem o seu. O `handShakeCount = 0` do fim de `run()` e a
  variável global foram removidos. O print da thread principal usa `msgHandler.handShakeCount`.

### peerCommunicatorUDP.py — `myself` global usado dentro da thread
- **O que era:** `MsgHandler.run()` nomeava o log com `'logfile'+str(myself)+'.log'`, lendo a
  variável global `myself` da thread principal.
- **Por que era problema:** dependência implícita de estado global compartilhado entre
  threads; o valor lido é o que a thread principal tiver no momento da escrita, não
  necessariamente o da rodada em que o handler foi criado.
- **O que mudou:** o ID é passado no construtor (`MsgHandler(sock, myself)`), guardado em
  `self.myself` e usado para nomear o logfile.

### comparisonServer.py — comparação com índices errados
- **O que era:** `for j in range(0, N_MSGS-1)` e `for i in range(1, N-1)`.
- **Por que era problema:** `range` já exclui o limite superior, então o laço ignorava a
  última posição e o último peer. Além disso, cada log tem `N * N_MSGS` mensagens (N_MSGS
  de cada peer), mas só as primeiras `N_MSGS - 1` posições eram comparadas. Logs mais curtos
  (mensagens perdidas) causariam `IndexError` ou passariam despercebidos.
- **O que mudou:**
  - Lógica extraída para a função pura `count_unordered_rounds(logs)` (lista de logs → int).
  - Compara todas as posições (0 até o tamanho do maior log - 1) e todos os peers
    (1 até `len(logs) - 1`) contra o peer 0. Uma posição conta como fora de ordem se algum
    peer tiver ali uma mensagem diferente da do peer 0 ou não tiver mensagem nessa posição.
  - `waitForLogsAndCompare` imprime o tamanho de cada log e o esperado (`N * nMsgs`), com
    aviso se algum for diferente. A mensagem final continua "Found X unordered message rounds".
  - A criação do socket do servidor e a chamada `mainLoop()` foram para dentro de
    `if __name__ == "__main__":`, para os testes importarem a função sem abrir a porta.
    Rodar o script continua igual.
- **Testes:** `tests/test_compare.py` (unittest): `python3 -m unittest discover -s tests -v`.

## Passo 3 — GroupMngr em XML-RPC

Objetivo: trocar o TCP com `pickle` entre o GroupMngr e seus clientes (peer e comparison)
por XML-RPC da biblioteca padrão, na mesma porta (`GROUPMNGR_TCP_PORT`, 5680). A
comunicação entre peers continua em UDP. O sinal de início e o envio dos logs entre
comparison e peer continuam em socket TCP.

### GroupMngr.py
- **O que era:** socket TCP, `recv(2048)`, `pickle` e despacho por `{"op": ...}`.
  `register` sempre fazia `append`. `unregister` era `pass`.
- **O que mudou:** `SimpleXMLRPCServer` com os métodos `register`, `list`, `unregister` e
  `stop`. A lógica de associação está nas funções puras `register_peer`, `unregister_peer`
  e `list_peer_ips`. O servidor reutiliza a porta (`allow_reuse_address`) e atende um
  pedido por vez (`handle_request`), como o `accept` anterior. `stop` só marca o fim do
  laço; a resposta dessa chamada é enviada antes de o processo sair. O `serverLoop()`
  ficou dentro de `if __name__ == "__main__":`, para os testes importarem o módulo sem
  abrir a porta.
- **`register` sem duplicata:** a identidade é o IP. O mesmo IP e a mesma porta deixam a
  lista como está. O mesmo IP com outra porta substitui a porta, e `list()` continua
  devolvendo esse IP uma vez. Um peer que reinicia não aparece duas vezes.
- **`unregister(ip, porta)`:** remove esse par. Um par que já não está na lista não é
  erro. A porta faz parte da chave, então um `unregister` atrasado de um processo antigo
  não apaga um peer que já se registrou de novo com outra porta.
- **Por quê:** tira o tamanho fixo de `recv` e o `pickle` desse caminho, e corrige o
  registro duplicado.

### peerCommunicatorUDP.py
- **O que mudou:** `registerWithGroupManager()` e `getListOfPeers()` usam
  `xmlrpc.client.ServerProxy`. As 20 tentativas continuam, agora em volta de `register()`,
  capturando `OSError` e `xmlrpc.client.Error`. Repetir o `register` é seguro: o servidor
  mantém uma entrada por IP. Ao receber `nMsgs == 0`, o peer chama `unregister` antes de
  responder ao comparison, para o `stop` do GroupMngr ocorrer depois da saída do grupo.
- **Não mudou:** handshake, dados e mensagem de fim entre peers (UDP). O TCP que recebe
  o sinal de início e envia o log ao comparison.

### comparisonServer.py
- **O que mudou:** a lista de peers (no laço principal e em `waitForPeers`) e o `stop`
  passam pelo proxy XML-RPC. Uma falha em `stop` é impressa e o comparison ainda encerra,
  porque nesse modo o objetivo é sair.
- **Não mudou:** `startPeers` e a recepção dos logs, que seguem em TCP e `pickle`.
  `AUTO_ROUNDS` continua terminando sem enviar `nMsgs=0` e sem chamar `stop`.

### Testes
- **`tests/test_groupmngr.py`:** `register` idempotente, troca de porta sem segunda
  entrada, `unregister` de par existente e de par ausente, e a mesma sequência por
  XML-RPC, inclusive o `stop`. O comando continua
  `python3 -m unittest discover -s tests -v`.
- Não há dependência nova: `xmlrpc` já vem no `python:3.12-slim`. O `requirements.txt`
  não mudou.

## Passo 4 — comparison e peer em XML-RPC

Objetivo: trocar o TCP com `pickle` que ainda restava entre o comparison e cada peer.
O comparison chama `start(peerNumber, nMsgs)` no peer. O peer devolve o log com
`submitLog`. A comunicação entre peers continua em UDP. Não há socket TCP de
aplicação nas interações cliente-servidor: GroupMngr, comparison e peer usam XML-RPC
nas mesmas portas de antes (`5680`, `5678` e `5679`).

### comparisonServer.py
- **O que era:** `startPeers` abria um TCP, enviava `(peerNumber, nMsgs)` com `pickle`
  e lia a confirmação com `recv(512)`. `waitForLogsAndCompare` aceitava N conexões e
  lia cada log com `recv(32768)`.
- **O que mudou:** `startPeers` chama `peerProxy(ip).start(peerNumber, nMsgs)` e imprime
  a string devolvida (`Peer process <id> started.`). O comparison escuta em
  `SERVER_PORT` com `SimpleXMLRPCServer` e o método `submitLog`. `waitForLogsAndCompare`
  atende uma chamada por peer com `handle_request`. O socket já está em `listen` antes
  de `startPeers`, então um peer que termina a rodada enquanto o comparison ainda
  dispara os outros fica na fila. A fila é `max(N, 16)`.
- **Tuplas:** XML-RPC não tem tupla. Cada mensagem `(remetente, sequência)` chega como
  lista. `restore_log` reconstitui a tupla antes da comparação, e
  `count_unordered_rounds` continua comparando tuplas.
- **Por quê:** o `recv(32768)` cortava um log grande e o `pickle.loads` falhava. O
  HTTP manda o tamanho do corpo; o log de uma rodada com `nMsgs` grande chega inteiro.

### peerCommunicatorUDP.py
- **O que mudou:** o socket TCP da porta `PEER_TCP_PORT` virou `PeerService.start`.
  `waitToStart` atende uma chamada e só então segue a rodada; a resposta XML-RPC sai
  antes disso. Com `nMsgs == 0`, o `unregister` continua acontecendo dentro de
  `start`, antes da resposta. No fim da rodada, a thread que recebeu as mensagens UDP
  chama `comparisonProxy().submitLog(logList)` em vez de abrir um TCP.
- **Não mudou:** handshake, dados e mensagem de fim entre peers, em UDP e `pickle`.
  O `recv(1024)` desses datagramas continua: cada um cabe numa mensagem UDP. O arquivo
  `logfile<ID>.log` continua sendo escrito no peer antes do envio do log.

### Testes
- **`tests/test_comparison_rpc.py`:** uma lista vinda do XML-RPC vira tupla, e um log
  de 3000 mensagens (6 peers × 500) atravessa o XML-RPC inteiro. O comando continua
  `python3 -m unittest discover -s tests -v`.

## Passo 5 — Entrega confiável entre peers (1b: perda de mensagens)

Objetivo: entrega sem perdas e sem duplicatas no multicast UDP entre peers. A ordem
**não** muda: o log continua na ordem de chegada (FIFO é o próximo passo). O log enviado ao
comparisonServer continua sendo uma lista de tuplas `(remetente, seq)`.

### O que era / por que era problema
- **Handshake não confiável:** se um `('READY', id)` se perdesse, quem o esperava ficava
  preso para sempre no laço de handshake.
- **Fim não confiável:** se um `(-1, -1)` se perdesse, o receptor nunca saía do laço de
  recepção (não gravava o log nem o enviava ao servidor).
- **Mensagens de dados perdidas:** sumiam do log sem nenhum aviso.
- **Mensagens de dados durante o handshake:** um peer que terminava o handshake antes já
  enviava dados, e quem ainda estava no laço de handshake descartava tudo que não fosse
  `READY`.
- **Uma thread receptora por rodada:** a thread da rodada anterior podia ainda estar viva
  e as duas disputavam o mesmo socket.

### Protocolo novo (tuplas com `pickle`, como antes)
```
('READY', rodada, remetente)
('DATA',  rodada, remetente, seq)
('END',   rodada, remetente, total)          # total = quantas DATA o remetente enviou
('ACK',   rodada, quem_confirma, tipo_confirmado, remetente, seq)   # seq = -1 p/ READY e END
```
- **ACK positivo + retransmissão por timeout:** todo `READY`, `DATA` e `END` é enviado a
  cada peer e fica pendente até chegar o ACK correspondente. Uma thread de retransmissão
  verifica a cada 50 ms e reenvia o que está sem ACK há mais de `RETRANS_TIMEOUT_MS`
  (padrão 200). Depois de `MAX_RETRIES` (padrão 100) retransmissões de um mesmo item, o
  peer imprime `ERROR: giving up on ...` e desiste daquele item.
- **Duplicatas:** o receptor responde ACK a **toda** cópia recebida (o ACK anterior pode ter
  se perdido), mas só a primeira entra no log; as outras são descartadas e contadas.
- **Fim da rodada:** o peer termina a rodada quando (a) recebeu `END` de todos os N e,
  para cada remetente, todas as mensagens `0..total-1`, e (b) não há mais nada pendente do
  que ele enviou (para garantir que os outros receberam tudo dele). Uma pendência sai da
  lista quando chega o ACK **ou** quando o peer desiste dela depois de `MAX_RETRIES`
  retransmissões; nesse segundo caso a rodada termina **sem** o ACK daquele item (o
  `ERROR: giving up on ...` fica no log do peer). Só então grava `logfile<ID>.log` e envia
  o log. (Desde o Passo 5.1 as esperas (a) e, desde o Passo 6.1, (b) também têm timeout.)
- **Por que ACK positivo e não NACK:** com NACK o receptor só percebe uma perda quando
  chega uma mensagem posterior (lacuna). A perda da **última** mensagem de um remetente, ou
  do próprio `END`, não deixa lacuna nenhuma, então nunca seria pedida de novo sem um
  mecanismo extra (timeout no receptor, heartbeat etc.). Com ACK positivo quem enviou sabe
  exatamente o que falta e retransmite.
- **Detecção de lacunas:** só para evidência (o reparo é feito pela retransmissão). Quando
  chega `seq` maior que o próximo esperado daquele remetente, o peer imprime
  `Gap: from process 2 expected 5, got 7`; quando a mensagem atrasada chega, imprime
  `Late message 5 from process 2 fills a gap`.
- **Resumo por rodada:** `Round X finished: 120 messages delivered, R retransmissions,
  D duplicates discarded, G gaps detected`.

### Número da rodada
- Contador local de cada peer, incrementado a cada sinal de início. Como todos os peers
  recebem a mesma sequência de sinais, os contadores coincidem. Toda mensagem leva a rodada.
- **Rodada passada:** responde ACK (para o remetente parar de retransmitir) e descarta.
  Acontece quando o ACK de uma mensagem da rodada anterior se perdeu.
- **Rodada futura:** descarta **sem** ACK. **Desvio da especificação** ("rodada diferente:
  ACK e descarta"): o comparisonServer inicia os peers um por um, então o peer 0 já está na
  rodada r+1 e envia `READY` enquanto o peer 5 ainda está na rodada r esperando o sinal de
  início. Se o peer 5 desse ACK e descartasse, o peer 0 pararia de retransmitir e o peer 5
  nunca receberia aquele `READY` (deadlock). Sem ACK, o peer 0 retransmite até o peer 5
  entrar na rodada r+1. Por isso podem aparecer algumas retransmissões mesmo sem perda.

### Threads (peerCommunicatorUDP.py)
- **Uma thread receptora de vida longa** (`MsgHandler`, daemon, iniciada uma vez): lê o
  socket UDP para sempre, trata ACKs (remove a pendência), responde ACK a `READY`/`DATA`/`END`
  e atualiza o estado da rodada atual. Continua respondendo ACK depois que a rodada termina,
  senão os outros peers retransmitiriam para sempre.
- **Mensagens de dados antes de completar o handshake** são processadas normalmente (não
  há mais um laço separado só de handshake).
- **Thread de retransmissão** (`Retransmitter`, daemon, iniciada uma vez).
- **Thread principal, por rodada:** incrementa a rodada e cria o estado (sob `roundLock`),
  envia `READY` a todos, espera `allReady`, envia as `nMsgs` `DATA` (mesmo intervalo
  aleatório de antes), envia `END` a todos, espera `complete` e as pendências zerarem
  (`threading.Condition`), grava o log e chama `sendLog(logList)`.
- Substitui o `allHandshakesReceived` global e o `self.handShakeCount` do Passo 2: o estado
  agora fica num objeto `Round` por rodada (com os Events `allReady` e `complete`). O
  `MsgHandler` não recebe mais o `myself` no construtor; o ID fica no `Round`.
- **`sendLog(logList)`:** o envio do log ao servidor foi movido para essa função **sem
  alterar o corpo** (vai ser trocado por xmlrpc no Passo 3).

### Arquivos novos
- **reliability.py:** lógica pura, sem sockets: `RoundState` (handshakes, mensagens por
  remetente, totais dos `END`, log, `gaps()`, `is_complete()`) e `PendingSends` (envios
  aguardando ACK, `due()` para os vencidos).
- **tests/test_reliability.py:** testes de unidade dessas classes.
- **tests/check_logs.py:** `python3 tests/check_logs.py N nMsgs [dir]` verifica que cada
  `logs/logfile*.log` tem exatamente `N*nMsgs` entradas, sem duplicatas, com todos os pares
  `(s, k)`. Sai com 0 (OK) ou 1. Não verifica ordem.

### docker-compose.yml — simulação de perda sem alterar o código
- O serviço `peer` roda `sh -c 'if [ -n "$NETEM" ]; then tc qdisc add dev eth0 root netem
  $NETEM; fi; exec python ...'` (no YAML escrito `$$NETEM`, senão o Compose substituiria a
  variável pelo valor do host na leitura do arquivo). Ex.: `NETEM="loss 10%"`. O netem só
  age no tráfego que **sai** pela `eth0`; as mensagens de um peer para ele mesmo não passam
  por ela.
- Novas variáveis repassadas: `NETEM`, `RETRANS_TIMEOUT_MS` e `MAX_RETRIES`.

### Resultados (Docker Compose, 6 peers, com as correções do Passo 5.1)
Netem só no UDP entre peers (porta 6789). Cada cenário com perda rodou 3 vezes seguidas.
Os números da versão anterior desta tabela foram medidos com o netem na interface inteira
(ver Passo 5.1) e foram substituídos.

| NETEM | AUTO_ROUNDS | Execuções | Código de saída | check_logs | Retransmissões por peer/rodada | Linhas `ERROR` |
|---|---|---|---|---|---|---|
| (nenhum)¹ | 20,20 | 1 | 0 | OK | 0 | — |
| `loss 10%` | 20,20 | 3 | 0, 0, 0 | OK ×3 | 16–38 | 0 |
| `loss 30%` | 20,20 | 3 | 0, 0, 0 | OK ×3 | 75–139 | 0 |

¹ Medido antes do Passo 5.1 e não repetido; sem `NETEM` nenhum comando `tc` é executado.

Com `NETEM="isso-e-invalido"` o contêiner `peer` sai com código 1 e mostra a mensagem de uso
do `tc` (antes rodava sem perda).

## Passo 5.1 — Correções da revisão

Correções encontradas na revisão técnica do Passo 5, antes do FIFO. O protocolo (formatos
das mensagens, ACK, regra de rodadas) não mudou; só foram extraídas funções.

### docker-compose.yml — netem aplicado à interface inteira
- **O que era:** `tc qdisc add dev eth0 root netem $NETEM` colocava o netem na raiz da `eth0`,
  então **todo** o tráfego que sai do peer sofria perda e atraso: ARP, TCP com o GroupMngr
  (register/list), TCP com o comparisonServer (resposta ao sinal de início e envio do log).
- **Cenário em que falhava:** com `loss 30%`, uma resposta ARP perdida fazia o `connect` falhar
  com `No route to host`, matando a thread principal do peer; segmentos TCP perdidos atrasavam
  muito o envio do log e o comparisonServer ficava esperando. O experimento travava ou terminava
  com erro por motivos que não têm nada a ver com o multicast. Além disso, um `NETEM` inválido
  só imprimia o erro do `tc` e o peer seguia rodando **sem** perda, dando um resultado "OK"
  falso.
- **O que mudou:** qdisc raiz `prio` (3 bandas, `priomap` mandando todo o tráfego não filtrado
  para a banda 1:2), `netem $NETEM` só na banda 1:3, e um filtro `u32` que manda para 1:3
  apenas UDP (`ip protocol 17`) com porta de destino 6789 (`PEER_UDP_PORT`). Todo o tráfego
  entre peers vai para essa porta, inclusive ACKs e retransmissões (o ACK é enviado para
  `(addr[0], PEER_UDP_PORT)`), então só ele sofre perda. O comando começa com `set -e`: se
  qualquer `tc` falhar, o contêiner sai com erro. Quando `NETEM` está definido, o peer imprime
  `tc qdisc show dev eth0` e `tc filter show dev eth0` ao subir, como evidência.
  O `priomap` explícito evita que o mapeamento padrão do `prio` (baseado no TOS) mande para a
  banda 1:3 algum tráfego que não seja do multicast.

### peerCommunicatorUDP.py — esperas sem timeout
- **O que era:** `rnd.allReady.wait()` e `rnd.complete.wait()` sem timeout.
- **Cenário em que falhava:** se um peer desistisse de um item (`MAX_RETRIES`) ou morresse,
  quem esperava por ele ficava bloqueado para sempre; o comparisonServer também, esperando
  o log. Nada era reportado.
- **O que mudou:** as duas esperas usam `ROUND_TIMEOUT_S` (padrão 120 s, repassada pelo
  Compose). No timeout, o peer imprime `ERROR: round R timed out after T s: missing READY from
  [...]; gaps per sender {...}; missing END from [...]` (lacunas: seqs que faltam abaixo do
  `total` do `END`, ou abaixo do maior seq recebido quando o `END` não chegou), grava o log
  parcial e chama `sendLog` normalmente, para a verificação acusar a perda em vez de travar.
  Se o timeout for no handshake, o peer não envia `DATA`/`END` naquela rodada.

### peerCommunicatorUDP.py — exceção derrubava as threads
- **O que era:** `MsgHandler.run` e `Retransmitter.run` não tratavam exceções (só a de
  `pickle.loads`).
- **Cenário em que falhava:** qualquer exceção inesperada (ex.: uma tupla mal formada que passa
  pelo `pickle` mas tem campos a menos, gerando `IndexError`/`ValueError`) matava a thread em
  silêncio. Sem a receptora, o peer para de responder ACK e de receber; sem a de retransmissão,
  nada mais é reenviado. Em ambos os casos o experimento trava.
- **O que mudou:** cada iteração dos dois laços está num `try/except Exception` que imprime
  `ERROR: exception in ... thread (continuing):` e o traceback completo
  (`traceback.print_exc()`), e segue para a próxima iteração. O corpo de cada iteração virou
  um método (`handleOne`, `checkOnce`).

### reliability.py — lógica do protocolo duplicada entre o peer e os testes
- **O que era:** a montagem do ACK, a chave extraída do ACK, a classificação da rodada e a
  regra de desistência estavam escritas inline no peer; o teste
  `test_ack_key_matches_ack_message` reconstruía o ACK por conta própria.
- **Cenário em que falhava:** uma mudança no peer (ex.: ordem dos campos do ACK) não quebraria
  nenhum teste, porque o teste verificava uma cópia da lógica e não a usada de verdade.
- **O que mudou:** novas funções puras em `reliability.py`, usadas pelo peer e pelos testes:
  `make_ack(msg, acker)`, `key_from_ack(ack, dest)` (mesmo formato de `pending_key`),
  `classify_round(rnd, current)` → `"current"`/`"past"`/`"future"` (`current=None`, antes da
  primeira rodada, dá `"future"`) e `should_give_up(sends, max_retries)` (`sends > max_retries`,
  mesma regra de antes). Novos testes para `classify_round` (inclusive `None`) e
  `should_give_up`; `test_ack_key_matches_ack_message` usa `make_ack`/`key_from_ack`.

## Problemas conhecidos ainda não corrigidos
- ~~**UDP sem confirmação/retransmissão e handshake não confiável:** um `READY` ou uma
  mensagem perdida trava o peer ou deixa o log incompleto.~~ → **Resolvido no Passo 5.**
- ~~**Mensagens de dados recebidas durante o laço de handshake são descartadas
  silenciosamente:** um peer que termina o handshake antes começa a enviar dados, e quem
  ainda está no laço de handshake ignora tudo que não é `READY`.~~ → **Resolvido no Passo 5.**
- ~~**Sem ordem FIFO:** com perdas e retransmissões, mensagens do mesmo remetente chegam (e
  entram no log) fora de ordem.~~ → **Resolvido no Passo 6** (fila de espera).
- **`recv` de tamanho fixo no TCP** (`recv(2048)`, `recv(32768)` etc.): mensagens maiores
  (ex.: logs grandes) chegam truncadas e o `pickle.loads` falha. → Passo 3 (resolvido pelo RPC).
- **Registro duplicado e ausência de `unregister` no GroupMngr:** um peer que reinicia é
  registrado de novo e peers que saem nunca são removidos. → Passo 3.
- ~~**`pickle` em rede é inseguro:** desserializar dados recebidos pela rede permite execução
  de código arbitrário. Mantido por compatibilidade; apenas documentado.~~ → **Resolvido na
  Parte 2 (#2)** (JSON via `transport.py`).

## Parte 2 — #2 transport.py: JSON no lugar de pickle

### O que era
As mensagens UDP entre peers (`READY`, `DATA`, `END`, `ACK`) eram tuplas serializadas com
`pickle.dumps` no envio (`sendReliable`, `sendAck`) e `pickle.loads` na recepção (`handleOne`).

### Por que era problema
- **Segurança:** `pickle.loads` sobre bytes vindos da rede executa código arbitrário; qualquer
  um que alcance a porta UDP 6789 controlaria o peer.
- **Formato implícito:** não havia validação. Uma tupla mal formada passava pelo `pickle` e só
  falhava depois (`IndexError` etc.), dentro da lógica do protocolo.
- **Parte 2:** o `DATA` vai carregar comandos da aplicação (dicts); é preciso um formato de
  transporte explícito, legível e independente da linguagem.

### O que mudou
- **`transport.py` (novo, camada de transporte, sem lógica de confiabilidade):**
  - `encode(msg)`: JSON compacto (`separators=(',', ':')`, `ensure_ascii=False`, UTF-8);
    aceita tupla ou lista.
  - `decode(data)`: devolve uma lista; para bytes que não são UTF-8, JSON inválido ou
    mensagem mal formada lança **só** `ValueError`.
  - `validate(msg)`: regras por tipo — `READY` 3 campos, `DATA` 5 (payload `dict`), `END` 4,
    `ACK` 6 (`ackedKind` em `READY`/`DATA`/`END`); round, sender, seq, total e acker têm de
    ser inteiros (`int` e não `bool`). Tipo desconhecido ou número de campos errado é recusado.
  - `send(sock, msg, addr)`: `encode` + `netsim.send`.
- **Formato do `DATA`:** ganhou a 5ª posição, `payload` (dict):
  `("DATA", rodada, remetente, seq, payload)`. Nesta issue o peer envia `{}`. As posições 0–3
  não mudaram, então `reliability.py` (`pending_key`, `make_ack`, `key_from_ack`, `ack_seq`)
  funciona sem alteração (só o comentário de cabeçalho foi atualizado).
- **Limite de 1024 bytes:** `MAX_DATAGRAM = 1024`, o mesmo tamanho do `recvfrom` do peer.
  Mensagem codificada maior é recusada no envio (`ValueError`), em vez de chegar truncada e
  ser descartada no receptor sem que o remetente saiba.
- **`peerCommunicatorUDP.py`:**
  - `sendReliable`: guarda em `PendingSends` os bytes de `transport.encode(msg)`; a
    retransmissão continua reenviando os mesmos bytes via `netsim.send`.
  - `handleOne`: `transport.decode`; em `ValueError` imprime
    `Discarded invalid packet from <addr>: <motivo>` e retorna (a thread receptora segue).
    O antigo `Discarded unknown message` foi removido: tipo desconhecido agora é recusado
    pelo `decode`.
  - `sendAck`: `sendSocket.sendto(transport.encode(ack), ...)`. O ACK continua sendo enviado
    **direto**, sem passar pelo `netsim`, como antes (ver observação abaixo).
  - `import pickle` removido.
- **`tests/test_transport.py` (novo):** ida e volta dos 4 tipos, payload preservado, todos os
  casos inválidos (UTF-8, JSON, não-lista, tipo, campos, string/bool/float em campo inteiro,
  payload, `ackedKind`), limite de tamanho e integração com `reliability`
  (`pending_key` do `DATA` = `key_from_ack` do ACK depois de passar pelo JSON).

### Observação: ACK sem `netsim`
`transport.send` passa pelo `netsim`; usá-lo no `sendAck` faria o `LOSS_RATE`/`DELAY_MS`
passar a valer também para os ACKs, e o atraso (`time.sleep`) bloquearia a thread receptora
a cada ACK. Para não alterar o comportamento do ACK nesta issue, o peer codifica com
`transport.encode` e envia com `sendSocket.sendto`, como antes. O `NETEM` (tc) continua
afetando ACKs normalmente, porque age na interface.

## Parte 2 — #4 bank.py: réplica das contas

### O que era
As mensagens `DATA` não tinham significado: o peer só registrava `(remetente, seq)`. Não havia
estado replicado e, portanto, nada que mostrasse o efeito da ordem de entrega.

### Por que era problema
O objetivo da Parte 2 é mostrar que, só com FIFO por remetente, réplicas recebem comandos de
remetentes diferentes em ordens diferentes e **divergem**. Para isso cada peer precisa de uma
máquina de estados determinística cujo resultado dependa da ordem (contrato C1) e de um resumo
do estado comparável entre réplicas (o `hash` do C2).

### O que mudou
- **`bank.py` (novo), lógica pura, sem sockets e sem threads:**
  - `ACCOUNTS = ("A", "B")`, `INITIAL_BALANCE = 100000` (centavos).
  - `Bank.reset()`: volta as duas contas ao saldo inicial (o estado é zerado a cada rodada).
  - `Bank.apply(cmd)` → `"OK"`, `"RECUSADO"` ou `"INVALIDO"`; **nunca lança exceção** (um
    comando malformado vindo da rede não pode derrubar a réplica):
    - `DEPOSITAR`: `valor` inteiro > 0.
    - `SACAR`: `valor` inteiro > 0; `"RECUSADO"` se saldo < valor, sem alterar o saldo.
    - `JUROS`: `bp` inteiro >= 0; `saldo = saldo + saldo * bp // 10000` (arredonda para baixo).
    - `"INVALIDO"` (estado inalterado): não-dict, `op` desconhecida, conta desconhecida, campo
      faltando, `valor`/`bp` que não seja `int` (`bool` não conta) ou fora da faixa.
  - `Bank.balances()`: cópia de `{conta: int}`.
  - `Bank.state_hash()`: sha256 hex de
    `json.dumps(saldos, sort_keys=True, separators=(',', ':'))`, como no C2.
  - Só aritmética inteira (`//`), nenhum `float`: réplicas em máquinas diferentes calculam
    exatamente o mesmo saldo para a mesma sequência de comandos.
- **`tests/test_bank.py` (novo):** depósito, saque aceito, saque recusado sem mudar o saldo,
  juros com arredondamento para baixo (100001 com bp=100 → 101001), cada caso `INVALIDO`, formato
  do hash (C2), hash igual para estados iguais, o exemplo do Tanenbaum (`DEPOSITAR A 10000` →
  `JUROS A 100` dá 111100; a ordem inversa dá 111000, com hash diferente), depósitos que comutam
  (mesmo hash) e saques cuja ordem muda o resultado (`OK` × `RECUSADO`).

### Observações
- Campos extras no comando são ignorados (o C1 não os proíbe); o `workload.py` não os gera.
- `bank.py` ainda não é usado pelo peer: a integração (aplicar entregas, relatório C2) é a #5.

## Parte 2 — #3 camada de entrega (multicast.py)

### O que era
`peerCommunicatorUDP.py` misturava a orquestração (registro no GroupMngr, `PeerService`, laço
de rodadas, `logfile<ID>.log`, `sendLog`) com o protocolo de entrega (sockets UDP, threads
`MsgHandler` e `Retransmitter`, `Round`, `sendReliable`, `pending`/`pendingCond`,
`describeMissing`). O peer montava as tuplas `DATA`/`END` e lia o estado interno da rodada.

### Por que era problema
A aplicação (banco, #4/#5) precisa de uma interface de entrega estável: a Parte 3 troca o
multicast FIFO por ordem total **sem mexer na aplicação**. Com tudo no mesmo arquivo, qualquer
troca de protocolo obrigaria a reescrever o peer, e a aplicação ficaria acoplada ao FIFO.

### O que mudou
```
peerCommunicatorUDP.py   orquestração: registro, PeerService, laço de rodadas, log, sendLog
  └─ multicast.py        ENTREGA: ReliableFifoMulticast (ACK, retransmissão, rodadas, hold-back)
       ├─ reliability.py lógica pura do protocolo (seq, ACK, hold-back FIFO) — sem mudança
       └─ transport.py   TRANSPORTE: encode/decode JSON (+ netsim.py) — sem mudança
netconfig.py             IP que o peer registra (get_public_ip)
```
- **`multicast.py` (novo):** classe `ReliableFifoMulticast`, com o código **movido sem mudança
  de comportamento** (mesmas mensagens de log, mesmo casamento de ACK por
  `pending_key(addr, msg)`/`key_from_ack(msg, addr[0])`, mesmos `RETRANS_TIMEOUT_MS`,
  `MAX_RETRIES` e `ROUND_TIMEOUT_S`). Interface:
  - `__init__(n_peers, on_deliver)`; `start()` (bind da porta UDP e as duas threads, uma vez só);
  - `start_round(number, my_id, peers)` com `peers = [(id, ip), ...]`: zera o estado da rodada e
    envia `READY` confiável a todos (inclusive a si mesmo);
  - `wait_all_ready(timeout)`, `multicast(payload) -> seq` (0, 1, 2...), `end_round()` (`END`
    com `total` = número de `multicast()` da rodada), `wait_complete(timeout)`,
    `wait_acked(timeout)` (em timeout imprime o mesmo `ERROR: ... pending sends not
    acknowledged ...` de antes);
  - `delivered_log()`, `stats()` (`retransmissions`, `duplicates`, `gaps`, `held_back`),
    `describe_missing()`.
  - `on_deliver(sender, seq, payload)` é chamado na thread receptora, na ordem de entrega FIFO
    (depois do hold-back) e **antes** de a rodada ser marcada completa, para que a aplicação já
    tenha aplicado tudo quando `wait_complete` retornar. Como o `reliability.RoundState` só guarda
    `(sender, seq)`, o `Round` guarda o payload de cada `DATA` (`payloads`) da recepção até a
    entrega. A trava da rodada passou a ser `RLock` porque o callback roda com ela adquirida e
    pode chamar `delivered_log()`/`stats()`.
  - Não importa nada da aplicação (`bank`, `workload`).
- **`peerCommunicatorUDP.py`:** só orquestração. Não importa mais `socket` nem `reliability`.
  Por enquanto `on_deliver` só imprime `Message k from process s`, como antes. O contador de
  rodadas fica no peer e é passado para `start_round`.
- **`netconfig.py` (novo):** `get_public_ip()` movida sem mudança do peer (era o último uso de
  `socket` nele). A #15 acrescenta `PEER_ADVERTISE_IP` aqui.
- **`tests/test_multicast.py` (novo):** sem rede (socket de envio é um mock): `READY` para todos,
  seqs consecutivos e `END` com o total, `wait_acked`, nova rodada zera o seq, hold-back entrega os
  payloads certos em ordem FIFO, duplicata não é entregue de novo, ACK com o ID do receptor,
  rodada futura sem ACK, callback pode ler o log, rodada completa só com todos os `END`.

### Observações
- **Ordem de partida:** `start()` (bind + threads) é chamado antes do registro no GroupMngr.
  Antes o bind já acontecia no import, antes do registro, e as threads começavam logo depois
  dele; um pacote que chegue nesse intervalo é tratado igual (sem rodada = "futura", sem ACK).
- **Entrada na rodada:** antes o peer criava a rodada e só depois pedia a lista ao GroupMngr;
  agora pede a lista primeiro, porque `start_round` recebe os peers. Mensagens da rodada nova que
  cheguem durante essa chamada RPC são descartadas sem ACK e retransmitidas, como já acontecia
  com quem recebia o sinal de início mais tarde.

## Parte 2 — #6 workload.py: carga de cada rodada

### O que era
Não havia comandos: o peer enviava `DATA` com payload vazio.

### Por que era problema
Para comparar réplicas, todos os peers precisam gerar a mesma carga de forma reproduzível, sem
combinar nada pela rede, e precisa haver um caso mínimo em que a ordem de entrega muda o saldo.

### O que mudou
- `workload.py` (lógica pura, sem sockets): `generate(seed, rnd, peer_id, n, mode="random")`
  devolve a lista de comandos C1 do peer na rodada.
  - `random`: `random.Random(f"{seed}-{rnd}-{peer_id}")`; 50% `DEPOSITAR` (1000–20000), 25%
    `SACAR` (5000–60000), 25% `JUROS` (bp 100–500), conta A ou B. Mesma entrada, mesma saída.
  - `tanenbaum`: peer 0 → `DEPOSITAR A 10000`; peer 1 → `JUROS A 100`; demais →
    `DEPOSITAR B 100` (comutam entre si e não mexem em A). Repetido `n` vezes.
- `tests/test_workload.py`: determinismo, entradas diferentes dão saídas diferentes, proporções
  com n=1000, formato C1 e o modo `tanenbaum`.

## Parte 2 — #5 aplicação: banco replicado

### O que era
O peer enviava `DATA` com payload vazio (`multicast({})`) e o `on_deliver` só imprimia
`Message k from process s`. As mensagens não tinham significado: não havia como ver que réplicas
que recebem os mesmos comandos em ordens diferentes terminam em estados diferentes.

### Por que era problema
O objetivo da Parte 2 é tornar visível e mensurável que FIFO por remetente não basta para uma
máquina de estados replicada. Para isso cada peer precisa ser uma réplica que aplica comandos na
ordem em que os recebe e expõe o estado final (saldos e hash).

### O que mudou
- **`peerCommunicatorUDP.py` — réplica do banco:**
  - `bank = Bank()`, `results` (lista de `(sender, seq, resultado)`), `replicaRound` (rodada
    cujos comandos a réplica aplica) e uma trava própria `bankLock`. `onDeliver(sender, seq,
    payload)` roda na thread receptora: aplica o comando com `bank.apply(payload)` e guarda o
    resultado. A linha de log passa a ser `Message k from process s: OK|RECUSADO|INVALIDO`.
  - A cada rodada: `reset_replica(rodada)` (`bank.reset()`, `results.clear()` e
    `replicaRound = rodada`) **antes** de `start_round` (o `DATA` da rodada nova só é entregue
    depois dele); `cmds = workload.generate(WORKLOAD_SEED, rodada, myself, nMsgs, WORKLOAD)`;
    depois dos `READY`, o mesmo sleep aleatório de antes e `multicast(cmd)` para cada comando. O
    próprio peer aplica seus comandos quando eles são entregues a ele, como os dos outros (não há
    atalho local).
  - **Guarda de rodada:** `onDeliver` lê a rodada que a camada de entrega está entregando
    (`mcast.currentRound.number`; a thread receptora segura a trava da rodada enquanto chama
    `onDeliver`) e ignora a entrega se ela não for a `replicaRound`, com a linha
    `Message k from process s of round R ignored: replica is in round N`. Isso cobre a janela
    entre `reset_replica` e `start_round`, em que a camada ainda está na rodada anterior: uma
    entrega atrasada dessa rodada (por exemplo depois de um timeout) não altera mais o banco já
    zerado. Depois de `start_round`, a camada descarta mensagens de rodadas antigas sem entregar.
  - `build_report(myself, log, results, bank)`: monta o relatório C2 (`peer`, `log`,
    `results`, `balances` como string, `hash` = `bank.state_hash()`). `current_report(myself)`
    o monta sob `bankLock`, com o `log` tirado de `results`, para sempre corresponder aos saldos
    (`mcast.delivered_log()` não pode ser chamado com `bankLock` adquirida: a camada de entrega
    chama `onDeliver` com a trava da rodada, então a ordem das travas seria invertida).
  - Fim da rodada: imprime `Replica <ID> round <N>: hash=<12 primeiros> A=<reais> B=<reais>
    recusados=<k>` (reais no formato `1.020,10`, função `format_reais`), grava
    `logfile<ID>-r<N>.json` com o relatório e o envia ao comparisonServer com
    `submitLog(report)` (dict C2), que alimenta as Métricas 1, 2 e 3 (#7). O `logfile<ID>.log`
    continua igual (lista `(sender, seq)` de `mcast.delivered_log()`, usada por
    `tests/check_logs.py`, que só lê `logfile*.log`).
  - `WORKLOAD` (`random` | `tanenbaum`, padrão `random`) e `WORKLOAD_SEED` (padrão 42) lidos do
    ambiente; um `WORKLOAD` inválido encerra o peer na partida com mensagem clara (antes o
    `workload.generate` cairia silenciosamente no modo `random`).
  - **Partida em `main()`:** `constMP.check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')` (#15), a
    criação do servidor XML-RPC, `mcast.start()`, o registro e o laço de rodadas ficam em
    `main()` (`if __name__ == '__main__'`). Antes, importar o módulo abria a porta TCP e entrava
    no laço, o que impedia testar o peer sem rede.
  - **Junção com a main:** a main ligou o banco ao peer em paralelo (réplica trocada por rodada,
    descarte de entregas de outra rodada, envio do relatório C2, semente com padrão 1). No merge
    ficou a estrutura desta seção (`bankLock`, `build_report`, log por rodada, linha `Replica`),
    com a guarda de rodada e o envio do C2 vindos da main. A semente passou a ser só
    `WORKLOAD_SEED` (padrão 42) no peer, no Compose, nos scripts e no guia; com o padrão novo, a
    carga `random` é outra que a das evidências geradas antes do merge (veja #10).
- **`docker-compose.yml`:** serviço `peer` repassa `WORKLOAD: ${WORKLOAD:-random}` e
  `WORKLOAD_SEED: ${WORKLOAD_SEED:-42}`.
- **`tests/test_peer.py` (novo, sem rede):** campos do relatório, saldos como string, hash igual
  ao `Bank.state_hash()`, relatório serializável em JSON, mesma lista de comandos em outra ordem
  dá outro hash, relatório não muda com entregas posteriores, `format_reais`, guarda de rodada
  (entrega de outra rodada ou sem rodada é ignorada; a da rodada atual é aplicada) e `sendLog`
  envia o relatório C2 como dict.

### Resultado (Docker Compose, 6 peers, `WORKLOAD=tanenbaum`, `NETEM="delay 50ms 40ms"`, 5 rodadas de 1 msg)
Nas 5 rodadas houve dois hashes diferentes entre as réplicas, com a conta A em R$ 1.111,00
(`DEPOSITAR` antes de `JUROS`) ou R$ 1.110,00 (`JUROS` antes) e a conta B igual em todas
(R$ 1.004,00: os depósitos em B comutam). A réplica 0 sempre terminou com 1.111,00 e a réplica 1
com 1.110,00: a mensagem de um peer para si mesmo não passa pela interface `eth0`, então não sofre
o atraso do netem e chega antes da do outro remetente.

### Observação
Antes da guarda de rodada, uma entrega atrasada da rodada antiga (depois de um timeout) podia
chegar entre o `reset` e o `start_round` seguinte e ser aplicada ao banco já zerado, porque o
`on_deliver` não recebe o número da rodada. Agora ela é ignorada e registrada na linha
`... ignored: replica is in round N`. A guarda lê `mcast.currentRound`, um atributo da camada de
entrega; se a Parte 3 trocar a camada, a nova precisa expor a rodada que está entregando.

## Parte 2 — #7 Métrica 3: consistência das réplicas

### O que era
`submitLog` só aceitava a lista de pares `(sender, seq)`. O comparisonServer media
FIFO (Métrica 1) e ordem total (Métrica 2), mas não comparava o estado da aplicação.
Com só FIFO, réplicas podem entregar comandos de remetentes diferentes em ordens
diferentes e terminar com saldos diferentes; isso não aparecia em lugar nenhum.

### Por que era problema
A Parte 3 existe para corrigir essa divergência. Sem uma medida do estado final
(hash, diferença de saldo e comandos com resultado diferente), o efeito fica invisível.
O saldo vai como string no XML-RPC porque o inteiro desse protocolo só tem 32 bits:
um valor acima de 2^31 não pode ser enviado como `int`.

### O que mudou
- `compare_replicas(reports)` agrupa as réplicas pelo hash, calcula por conta a
  diferença de saldo entre os grupos (`max - min`) e conta os pares `(sender, seq)`
  cujo resultado não é o mesmo nas réplicas que entregaram esse comando.
- `submitLog` aceita o relatório C2 (dict) e continua aceitando a lista antiga. A
  lista tirada do relatório alimenta as Métricas 1 e 2 com as mesmas regras de antes.
- Quando todos os peers da rodada enviam relatório, o servidor imprime
  `=== Metric 3: Replica consistency ===` seguido de `CONSISTENT` ou `DIVERGENT`.
  Divergência não é `ERROR` nem `WARNING`: com FIFO, ela é o resultado esperado.
- Rodada só com a lista antiga: a saída das Métricas 1 e 2 permanece a mesma, sem a Métrica 3.

## Parte 2 — #10 Evidência da divergência

### O que era
O peer enviava `DATA` com payload vazio e submetia só a lista `(sender, seq)`. A Métrica 3 não tinha o que comparar, e o `run_scenario.sh` não imprimia o resultado dela.

### Por que era problema
Sem o comando na mensagem e sem o relatório C2, FIFO e ordem total aparecem, mas o saldo das réplicas não. A divergência que motiva a Parte 3 ficava invisível.

### O que mudou
- A integração do banco no peer está na #5. Esta issue usa o relatório C2 que o peer envia.
- `scripts/run_scenario.sh` anota `WORKLOAD`, `WORKLOAD_SEED` e o comando no cabeçalho e inclui a Métrica 1 e a Métrica 3 na evidência.
- Evidências em `docs/evidencias/`, refeitas no commit `1297929` com a árvore limpa e `WORKLOAD_SEED=42`: `parte2-sem-netem.txt` (3 de 3 rodadas consistentes), `parte2-netem.txt` (3 de 3 divergentes, até `A=35930` e `B=33951` centavos de diferença) e `parte2-tanenbaum.txt` (4 de 5 divergentes, diferença de 100 centavos em A). Métrica 1 OK, `check_logs` OK e nenhum `ERROR`/`WARNING` nos três. Resumo em `docs/evidencias/parte2-resumo.md`. As versões anteriores eram do commit `88d052b` com árvore suja e foram substituídas.

## Parte 2 — #15 Configuração 100% por variáveis de ambiente

### O que era
`SERVER_ADDR` e `GROUPMNGR_ADDR` caíam no IP fixo `34.203.80.210` quando a variável não existia. As portas eram constantes no código.

### Por que era problema
Na nuvem os servidores ficam numa máquina e cada peer noutra. Um IP padrão no código aponta para a máquina errada, e o import de `constMP` não pode falhar nos testes só porque a variável não está definida. Atrás de NAT, o IP público consultado no ipify não é o endereço que os outros peers alcançam.

### O que mudou
- `constMP.py`: endereço ausente ou em branco vira `None`. Portas (`SERVER_PORT`, `PEER_TCP_PORT`, `GROUPMNGR_TCP_PORT`, `PEER_UDP_PORT`) e `N_PEERS` vêm do ambiente, com padrão. `check_required(...)` sai com `ERROR:` nomeando a variável que falta. O import não chama isso.
- GroupMngr, comparisonServer e o peer chamam `check_required` ao iniciar. O peer chama no começo de `main()`, antes de abrir as portas (não no import, para os testes importarem o módulo).
- `netconfig.get_public_ip`: `PEER_ADVERTISE_IP`, quando existe, é o IP registrado; senão, `PEER_IP_MODE` (`public` consulta o ipify, `local` usa o nome da máquina). Modo inválido encerra com `ERROR:`.
- `tests/test_constmp.py`: import sem as variáveis, padrões das portas, `check_required` nomeando só a variável ausente.

## Parte 2 — #16 Execução sem Compose

### O que era
O único jeito de subir o conjunto era o Compose, na rede bridge, com vários peers no mesmo host.

### Por que era problema
A demonstração na nuvem tem cada peer numa máquina. Com `--network host`, a porta UDP 6789 é a do host: um peer por máquina, e cada um precisa anunciar um endereço que os outros alcançam.

### O que mudou
- `scripts/run_servers.sh` constrói a imagem e sobe os dois servidores com `--network host`. `scripts/run_peer.sh` sobe um peer com `--network host` e `NET_ADMIN`. Os dois recusam subir sem `SERVER_ADDR` e `GROUPMNGR_ADDR` e repassam `WORKLOAD` e `WORKLOAD_SEED` (padrão 42; o mesmo valor em todas as máquinas). `NETEM` avisa que mexe na interface do host (`NETEM_IFACE`).
- O passo a passo está em `docs/execucao-distribuida.md`. A prova local com `N_PEERS=1` está em `docs/evidencias/parte2-host-network.txt`.

## Parte 2 — #12 ACK casado por ID

### O que era
`handleAck` montava a chave da pendência com `addr[0]`, o IP de origem do pacote UDP, e `sendAck` respondia para `(addr[0], 6789)`.

### Por que era problema
A pendência é guardada com o IP registrado do destino (lista da rodada). Na nuvem o IP de origem que chega no pacote pode ser outro (NAT, IP público × privado, ponte do Docker). O ACK chegava e não casava com nada; o remetente retransmitia até `MAX_RETRIES` e imprimia `ERROR: giving up on ...`, embora a mensagem tivesse sido entregue. O contrato C4 diz que nada pode depender do IP de origem.

### O que mudou
- `handleAck` lê o `acker` do ACK e procura a pendência com `peerAddrs[acker]`, o IP registrado na lista da rodada. `acker` fora da lista, ou ACK sem rodada em andamento, é descartado com aviso.
- `sendAck` envia o ACK para `peerAddrs[remetente]`, não para o IP de origem. Remetente fora da lista fica sem ACK, com aviso.
- `reliability.key_from_ack` não mudou de comportamento; só o comentário diz que `dest` é o IP registrado do acker.
- `tests/test_multicast.py`: ACK vindo de um IP de origem diferente do registrado fecha a pendência; ACK de uma mensagem recebida de outro IP vai para o IP registrado do remetente. O ajudante `ack_all` usa o ID real de cada destino.
- Critério: `AUTO_ROUNDS=20,20 scripts/run_scenario.sh "delay 20ms 10ms loss 10%"` saiu com código 0, sem `giving up` (`docs/evidencias/parte2-ack-id.txt`).

## Parte 3 — #2 total_order.py: lógica pura do multicast totalmente ordenado de Lamport

### O que era
A camada de entrega só garantia FIFO por remetente (`multicast.py`). A ordem entre remetentes diferentes ficava livre, e réplicas que recebiam os comandos em ordens diferentes divergiam (Métrica 3 `DIVERGENT`).

### Por que era problema
Para as réplicas ficarem consistentes, todas precisam aplicar os comandos na mesma ordem. A lógica de Lamport (relógio, fila e confirmações) é sutil e precisava ser testada isolada da rede, como `reliability.py` na Parte 1.

### O que mudou
- `total_order.py` (novo): classe `LamportQueue(n_peers, my_id)`, sem sockets, threads nem `time`. Relógio (`stamp`, `observe`), fila ordenada por `(ts, remetente)`, confirmação implícita do remetente, TACK aceito antes do CMD, TEND, descarte e contagem de duplicatas, `pop_deliverable` (entrega o início da fila só com confirmação dos N), `tacks_due`, `all_tends`, `is_done` e `describe` (resumo para timeout). Mensagens no formato do C5.
- `tests/test_total_order.py` (novo): regra de Lamport, desempate por ID, N confirmações, TACK antes do CMD, bloqueio no início da fila, duplicatas, cenário do livro (depósito × juros com ordens opostas nas réplicas, mesmo saldo final) e simulação de 3 processos com canais FIFO e entrega aleatória em 200 sementes (todas as réplicas entregam os 15 CMDs na mesma ordem `(ts, remetente)`).
- A simulação falha se o desempate por ID for trocado pela ordem de chegada ou se a entrega exigir menos que N confirmações (verificado alterando essas linhas numa cópia: 186 e 162 das 200 sementes com réplicas divergentes).
- A integração com a rede (`TotalOrderMulticast`, `ORDERING`) fica para a issue #3; nenhum arquivo existente mudou de comportamento.

## Parte 3 #3a: custo por rodada (C6)

### O que era
O relatório C2 só trazia log, resultados, saldos e hash. O custo da camada de entrega (datagramas, ACKs, retransmissões) e a latência dos comandos não eram medidos, então não havia linha de base FIFO para comparar com a ordem total.

### Por que era problema
A Métrica 4 (issue #4) compara o custo de `ORDERING=fifo` e `ORDERING=total` no mesmo experimento. Sem os números da camada FIFO atual não há com o que comparar a ordem total.

### O que mudou
- `multicast.py`: `Round` ganha `dataSent` (READY/DATA/END na 1ª transmissão por `sendReliable`, inclusive para mim mesmo) e `acksSent` (todo ACK de `MsgHandler.sendAck`, inclusive de duplicatas e de rodadas passadas, contado na rodada atual; mensagem de rodada futura continua sem ACK e não conta). Os dois são atualizados sob `roundLock`, fora de `pendingCond` e sem `bankLock`. `stats()` devolve também `data_sent` e `acks_sent`.
- `peerCommunicatorUDP.py`: `ORDERING` (padrão `fifo`). Em `main()`, `total` imprime `ORDERING=total ainda não implementado` e sai com código 1, e outro valor é recusado como o `WORKLOAD`. Imprime `Ordering: fifo`.
- Latência (`lat_ms`): o peer guarda `time.monotonic()` antes de `mcast.multicast(cmd)` e registra com o `seq` devolvido (`record_send`, só `bankLock`, depois da chamada). `onDeliver` mede quando o remetente é o meu ID na rodada e a rodada é a da réplica. Como a cópia para mim mesmo pode ser entregue antes de `multicast()` voltar, quem chega por último calcula `int((entrega - t0) * 1000)`. Tudo é zerado em `reset_replica`.
- `build_report(myself, log, results, bank, stats=None)`: com `stats`, o relatório ganha `report["stats"]` (C6: `ordering`, `cmds_sent`, `data_sent`, `acks_sent`, `retransmissions`, `lat_ms`, todos inteiros). Sem `stats`, o relatório é idêntico ao da Parte 2. `cmds_sent` conta os comandos realmente enviados (= `len(cmds)`, ou 0 se os handshakes deram timeout).
- A linha `Round N finished: ...` mostra também `data sent` e `acks sent`.
- Testes: `tests/test_multicast.py` (`data_sent` por destino, ACKs de duplicata e de rodada passada contados, rodada futura não, contadores zerados na rodada nova) e `tests/test_peer.py` (relatório com e sem `stats`, latência com envio antes e depois da entrega, só comandos próprios, rodada anterior ignorada, `reset_replica`, `round_stats` só com inteiros).
- `total_order.py`, `reliability.py`, `transport.py`, `bank.py`, `workload.py`, `comparisonServer.py`, `docker-compose.yml` e `scripts/` não mudaram.

## Parte 3 #3b: TotalOrderMulticast (ORDERING=total)

### O que era
`total_order.py` tinha a lógica de Lamport testada isolada, mas nenhuma camada de entrega a usava. Com `ORDERING=total` o peer imprimia `ORDERING=total ainda não implementado` e saía com código 1.

### Por que era problema
Sem a camada, as réplicas continuavam recebendo os comandos de remetentes diferentes em ordens diferentes (Métrica 3 `DIVERGENT` no cenário do livro) e não havia custo da ordem total para a Métrica 4.

### O que mudou
- `total_order_multicast.py` (novo): `TotalOrderMulticast(n_peers, on_deliver)`, com a mesma interface do `ReliableFifoMulticast` (`start`, `start_round`, `wait_all_ready`, `multicast` → `k`, `end_round`, `wait_complete`, `wait_acked`, `delivered_log`, `stats`, `describe_missing`, `currentRound`). Compõe um `ReliableFifoMulticast` interno e usa uma `LamportQueue` por rodada; as mensagens C5 vão no payload do DATA.
- Envio: uma fila de saída e uma única thread de envio, a única que chama `multicast()` e `end_round()` do FIFO interno (o `nextSeq` não tem lock e o `netsim.send` pode dormir). Cada CMD/TACK/TEND recebe o `ts` (`stamp()`) sob o lock da camada no momento em que entra na fila, então cada peer põe suas mensagens no canal em ordem crescente de `ts`. A thread de envio só manda um item se o FIFO interno ainda está na rodada do item (sobra de uma rodada com timeout é descartada com uma linha de log), sob um `sendLock` que o `start_round` também segura.
- Recepção (callback do FIFO, thread receptora): descarta mensagem de outra rodada; `observe(ts)` antes de qualquer `stamp()`; CMD novo de outro peer gera um TACK (enfileirado, nunca enviado da thread receptora); TACK e TEND vão para a `LamportQueue`; tipo desconhecido ou malformado é descartado com uma linha de log (sem ERROR/WARNING). Os comandos liberados por `pop_deliverable()` vão para `on_deliver(sender, k, cmd)` fora do lock da camada, em ordem total.
- Fim da rodada: `end_round()` enfileira o TEND (`n` = CMDs enviados). O END do FIFO interno (que anuncia `total = nextSeq`) só é pedido depois do meu TEND, do TEND dos N e de todos os TACKs devidos (`tacks_due()`). `wait_complete` exige o FIFO completo e `is_done()`, com um só prazo. `wait_acked` espera a fila de saída esvaziar antes de esperar os ACKs; se não esvaziar no prazo, imprime ERROR (timeout de verdade).
- `stats()` = o do FIFO interno + `tacks_sent`; `describe_missing()` = o do FIFO + `; total order: ` + `LamportQueue.describe()`; `delivered_log()` = log `[(sender, k)]` em ordem total.
- `peerCommunicatorUDP.py`: `ORDERING_MODES = ('fifo', 'total')`; com `total` o `mcast` é um `TotalOrderMulticast`, senão o `ReliableFifoMulticast` de antes. Saiu a mensagem "ainda não implementado". O `main()` não mudou.
- `tests/test_total_order_multicast.py` (novo): `k` e `ts` crescentes, TACK só para CMD de outro peer e com `ts` maior, duplicata e tipo desconhecido descartados, END só depois dos TENDs e TACKs, entrega bloqueada no início da fila, entrega atrasada da rodada anterior ignorada, sobra de rodada não enviada na seguinte; e 3 instâncias numa rede falsa em memória (atraso aleatório por mensagem, FIFO por canal), 2 rodadas de 5 DEPOSITAR/JUROS na mesma conta por peer, 5 sementes: logs idênticos e completos, mesmo saldo, `tacks_sent` e `data_sent` esperados.
- `multicast.py`, `total_order.py`, `reliability.py`, `transport.py`, `bank.py`, `workload.py`, `comparisonServer.py`, `docker-compose.yml` e `scripts/` não mudaram. Repassar `ORDERING` no Compose é da issue #5.

## Parte 3: correções da revisão (validação C5, teste de ordem da fila, contrato da Métrica 4)

### O que era
- A camada de ordem total só verificava se os campos do C5 existiam. Um TEND com `n="20"` entrava na `LamportQueue` e quebrava `is_done()` (soma de `int` com `str`) na thread principal. Um TACK com `of=[9, 7]` (N=3) ou `of=[1]` também passava, e `True` era aceito como inteiro.
- A ordem crescente de `ts` na fila de saída, de que a prova do `total_order.py` depende, não tinha teste com as duas threads que enfileiram concorrendo. O teste de que `start_round` espera a thread de envio também faltava.
- O exemplo de `stats` do C6 não fechava (`data_sent: 180` não sai de nenhum N e n), e a Métrica 4 não fixava `cmds`, `per_cmd`, percentis, `ordering` misto nem o caso de relatórios só com parte dos `stats`.
- Comentários desatualizados: `multicast.py` dizia que `sendReliable` é chamado "só pela thread principal" e mandava ler os contratos no `CLAUDE.md`; o `docs/contratos.md` ainda dizia "a criar" sobre a `TotalOrderMulticast`.

### O que mudou
- `total_order_multicast.py`: `check_c5(kind, payload, n_peers)` roda antes de qualquer chamada à `LamportQueue`. Exige inteiros de verdade (`int` e não `bool`, como `_is_int` do `transport.py`) em `ts`, `k` (CMD), `n` (TEND) e nos dois elementos de `of` (TACK); `n >= 0`; `of` com exatamente 2 elementos e `0 <= of[0] < N`. A falha cai no descarte "malformed" que já existia (uma linha de log, sem ERROR/WARNING). Mensagens válidas seguem o mesmo caminho de antes: a entrega da ordem total não mudou.
- `tests/test_total_order_multicast.py`:
  - `TestMalformed` (N=3): TEND com `n="20"`, `n=-1` e `ts=True`; TACK com `of=[1, "7"]`, `[1]`, `[9, 7]` e `[True, 7]`; CMD com `k="0"` e `ts=8.0`. Todos são descartados sem tocar a `LamportQueue`, e `describe_missing()`/`is_done()` continuam funcionando.
  - `TestQueueOrder`: CMDs da thread principal e TACKs da thread receptora ao mesmo tempo (150 + 150), com uma fila de saída que registra os `ts` na ordem em que a thread de envio os tira; exige ordem estritamente crescente. A pausa aleatória depois de `stamp()` e no `put` amplia a janela da corrida. Verificado numa cópia: separar `stamp()` do enfileiramento (o `put` fora do lock, ou o `stamp()` fora do lock) faz o teste falhar em 10 de 10 execuções.
  - `test_start_round_waits_for_item_being_sent`: com o `multicast` interno bloqueado num `threading.Event`, `start_round` espera a thread de envio, e o CMD sai na rodada 1. Falha se `start_round` não segurar o `sendLock`.
  - `Base` ganha `PEERS` e `OUTQ`, e `make_tom` ganha `outq`, para esses testes.
- `docs/contratos.md`:
  - Exemplo de `stats` coerente com N=3, 20 comandos e `ORDERING=total` (`data_sent` 189, `acks_sent` 191).
  - Fórmula do `data_sent`: `N·(N·n + 3)` em `total` e `N·(n + 2)` em `fifo`.
  - Métrica 4 fixada: `cmds` = soma de `cmds_sent`; `datagrams` = soma de `data_sent + acks_sent + retransmissions`; `per_cmd` com `"%.2f"`; percentis nearest-rank sobre a união dos `lat_ms` (lista vazia → 0); `ordering` comum ou `mixed`; qualquer relatório sem `stats` → `n/a`.
  - A linha de exemplo da Métrica 4 está marcada como ilustrativa, e saiu o "a criar".
- `multicast.py`: só comentários. Quem chama `multicast`/`end_round`/`sendReliable` é uma única thread (a principal em `fifo`, a thread de envio da `TotalOrderMulticast` sob `sendLock` em `total`), e a referência aponta para `docs/contratos.md`.
- `.gitignore`: `logfile*.json`.
- `total_order.py`, `reliability.py`, `transport.py`, `bank.py`, `workload.py`, `comparisonServer.py`, `docker-compose.yml` e `scripts/` não mudaram.

## Parte 3 — #4 Métrica 4: custo por rodada no comparisonServer

`comparisonServer.py`: `cost_summary(reports)` e `print_cost(reports)` imprimem, a cada rodada e depois da Métrica 3, a linha fixa `Metric 4 (cost): ordering=... cmds=... datagrams=... per_cmd=... lat_p50_ms=... lat_p95_ms=... lat_max_ms=...` do C6 (somas dos `stats` dos relatórios, `per_cmd` com `"%.2f"`, percentis nearest-rank sobre a união dos `lat_ms`, `ordering` comum ou `mixed`). Relatório sem `stats` imprime `Metric 4 (cost): n/a (no stats in reports)`, nunca ERROR/WARNING. Testes em `tests/test_cost.py` (novo). Commit `1bd0899`.

## Parte 3 — #5 ORDERING nos scripts e matriz de experimentos

`ORDERING` (padrão `fifo`) passa a ser repassado aos peers pelo `docker-compose.yml`, `scripts/run_scenario.sh`, `scripts/run_servers.sh` e `scripts/run_peer.sh`; o cabeçalho e a linha `command:` do `run_scenario.sh` mostram o `ORDERING`, e a saída inclui `Metric 4` e `Ordering:`. A imagem passa a se chamar `mpcomm-parte3`, e o `run_peer.sh` a constrói (antes parava se a imagem não existisse). `scripts/run_experiments.sh` (novo) roda os 3 cenários com `fifo` e `total`, `N_PEERS=3` e a mesma semente; aborta com a árvore suja, grava em `/tmp` e só move para `docs/evidencias/parte3/` no fim. Commit `023950b`.

## Parte 3 — #6 diagramas

`docs/diagramas.md` (novo), em mermaid: camadas do peer com `ORDERING=fifo|total`, diagrama de sequência da divergência FIFO da Parte 2 e diagrama de sequência da ordem total de Lamport, os dois com N=3 e o exemplo depósito × juros. Só documentação. Commit `fc7cbd5`.
