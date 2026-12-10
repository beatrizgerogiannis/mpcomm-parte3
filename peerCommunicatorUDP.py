# Peer: orchestration (registration, start signal, round loop, logs, report) of one replica of
# the bank. The reliable FIFO multicast between the peers (UDP, ACK, retransmission, hold-back)
# is in multicast.py; the bank state is in bank.py and the commands of each round in workload.py.
from constMP import * #-
import json
import os
import random
import sys
import threading
import time
import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer
import workload
from bank import Bank, RECUSADO
from multicast import ReliableFifoMulticast, ROUND_TIMEOUT
from total_order_multicast import TotalOrderMulticast
from netconfig import get_public_ip

# Commands sent in each round (C3): WORKLOAD = random | tanenbaum; WORKLOAD_SEED = seed of random
WORKLOAD_MODES = ('random', 'tanenbaum')
WORKLOAD = os.environ.get('WORKLOAD', 'random')
WORKLOAD_SEED = int(os.environ.get('WORKLOAD_SEED', 42))

# Delivery layer (Part 3): fifo = reliable FIFO multicast of Part 2 (default); total = Lamport
# totally ordered multicast (C5) on top of it (total_order_multicast.py)
ORDERING_MODES = ('fifo', 'total')
ORDERING = os.environ.get('ORDERING', 'fifo')

PEERS = []
myIpAddr = None

# Replica of the bank. onDeliver runs in the receiver thread of the delivery layer, so the bank
# and the results are guarded by their own lock. Lock order: the delivery layer holds its round
# lock when it calls onDeliver, which takes bankLock; so never call mcast while holding bankLock.
bank = Bank()
results = []   # (sender, seq, result) of the current round, in delivery order
replicaRound = None   # round whose commands the replica applies (set by reset_replica)
# Latency of my own commands (C6 lat_ms), also guarded by bankLock and zeroed every round.
# The multicast to myself may be delivered before mcast.multicast() returns its seq, so whichever
# of the two events comes second computes the latency: record_send() or onDeliver().
sendTimes = {}      # seq -> time.monotonic() of the multicast, own commands not yet delivered
deliverTimes = {}   # seq -> time.monotonic() of the delivery, own commands delivered first
latencies = []      # lat_ms of my commands of the round, in delivery order
bankLock = threading.Lock()

# Zeroes the replica for a new round. Called BEFORE mcast.start_round: until then the delivery
# layer is still in the previous round, and onDeliver ignores what it still delivers from it.
def reset_replica(roundNumber):
  global replicaRound
  with bankLock:
    bank.reset()
    results.clear()
    sendTimes.clear()
    deliverTimes.clear()
    latencies.clear()
    replicaRound = roundNumber

def elapsed_ms(t0, t1):
  return int((t1 - t0) * 1000)

# Called by the main thread after mcast.multicast(cmd) returned seq; t0 was taken just before
# that call. Takes only bankLock: never call mcast inside it.
def record_send(seq, t0):
  with bankLock:
    if seq in deliverTimes:
      latencies.append(elapsed_ms(t0, deliverTimes.pop(seq)))
    else:
      sendTimes[seq] = t0

# Called by the delivery layer for every message, in FIFO order per sender (ORDERING=fifo) or in
# total order (ORDERING=total; seq is then the k of the command at its sender). A delivery of a round
# other than the replica's (a late command of the previous round, delivered after reset_replica
# and before start_round) is ignored: it must not change the state of the new round.
def onDeliver(sender, seq, payload):
  now = time.monotonic()
  delivering = mcast.currentRound   # the receiver thread holds the round lock while calling us
  deliveringRound = delivering.number if delivering is not None else None
  with bankLock:
    sameRound = deliveringRound is not None and deliveringRound == replicaRound
    if sameRound:
      result = bank.apply(payload)
      results.append((sender, seq, result))
      if sender == delivering.myself:   # my own command: latency multicast -> delivery here
        if seq in sendTimes:
          latencies.append(elapsed_ms(sendTimes.pop(seq), now))
        else:
          deliverTimes[seq] = now
    replicaNow = replicaRound
  if sameRound:
    print('Message ' + str(seq) + ' from process ' + str(sender) + ': ' + result)
  else:
    print('Message ' + str(seq) + ' from process ' + str(sender) + ' of round ' + str(deliveringRound) +
          ' ignored: replica is in round ' + str(replicaNow))

# Same interface in both layers; an invalid ORDERING is refused in main()
if ORDERING == 'total':
  mcast = TotalOrderMulticast(N, onDeliver)
else:
  mcast = ReliableFifoMulticast(N, onDeliver)

# Replica report of one round (C2). Pure: the caller holds bankLock. Balances go as strings
# because xmlrpc only has 32-bit integers. stats (C6, optional): cost of the round, all integers;
# without it the report is the same as in Part 2.
def build_report(myself, log, results, bank, stats=None):
  report = {'peer': myself,
            'log': [[s, k] for (s, k) in log],
            'results': [[s, k, r] for (s, k, r) in results],
            'balances': {conta: str(saldo) for (conta, saldo) in bank.balances().items()},
            'hash': bank.state_hash()}
  if stats is not None:
    report['stats'] = dict(stats)
  return report

# Report of the replica as it is now. Its log is taken from the results, under bankLock, so that
# it always matches the balances (mcast.delivered_log() cannot be called holding bankLock).
def current_report(myself, stats=None):
  with bankLock:
    return build_report(myself, [(s, k) for (s, k, _) in results], results, bank, stats)

# Cost of the round (C6). mcastStats = mcast.stats(), taken before (not holding bankLock).
def round_stats(cmdsSent, mcastStats):
  with bankLock:
    lat = list(latencies)
  return {'ordering': ORDERING,
          'cmds_sent': cmdsSent,
          'data_sent': mcastStats['data_sent'],
          'acks_sent': mcastStats['acks_sent'],
          'retransmissions': mcastStats['retransmissions'],
          'lat_ms': lat}

# Cents -> reais in the Brazilian format: 102010 -> '1.020,10'
def format_reais(cents):
  sign = '-' if cents < 0 else ''
  reais, cent = divmod(abs(cents), 100)
  return sign + '{:,}'.format(reais).replace(',', '.') + ',' + '%02d' % cent

class ReusableSimpleXMLRPCServer(SimpleXMLRPCServer):
  # The port can be bound again right after a restart, as with the old TCP server.
  allow_reuse_address = True

class PeerService:
  def __init__(self):
    self.myself = None
    self.nMsgs = None

  def start(self, peerNumber, nMsgs):
    self.myself = int(peerNumber)
    self.nMsgs = int(nMsgs)
    # Leave the group before acknowledging termination. startPeers waits for
    # this reply, and only then does the comparison server stop the group manager.
    if self.nMsgs == 0:
      unregisterFromGroupManager()
    return 'Peer process ' + str(self.myself) + ' started.'

# XML-RPC server for the comparison server's start signal (created in main(), so that importing
# this module, as tests/test_peer.py does, binds no port). Peer messages stay on UDP.
peerServer = None
peerService = PeerService()

def groupManagerProxy():
  # XML-RPC to the group manager. Messages between peers stay on UDP.
  return xmlrpc.client.ServerProxy(
    'http://%s:%s' % (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT),
    allow_none=True)

def comparisonProxy():
  return xmlrpc.client.ServerProxy(
    'http://%s:%s' % (SERVER_ADDR, SERVER_PORT),
    allow_none=True)

# Register this peer with the group manager.
def registerWithGroupManager():
  global myIpAddr
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  myIpAddr = get_public_ip()
  req = {'ipaddr': myIpAddr, 'port': PEER_UDP_PORT}
  print ('Registering with group manager: ', req)
  # Retry: the group manager may not be up yet (e.g., when started by Docker Compose).
  # A repeated register is safe: the server keeps a single entry per IP.
  for attempt in range(1, 21):
    try:
      groupManagerProxy().register(myIpAddr, PEER_UDP_PORT)
      break
    except (OSError, xmlrpc.client.Error) as e:
      print('Group manager not available (attempt ' + str(attempt) + '/20): ', e)
      if attempt == 20:
        raise
      time.sleep(0.5)

def unregisterFromGroupManager():
  if myIpAddr is None:
    return
  req = {'ipaddr': myIpAddr, 'port': PEER_UDP_PORT}
  print ('Unregistering from group manager: ', req)
  try:
    groupManagerProxy().unregister(myIpAddr, PEER_UDP_PORT)
  except (OSError, xmlrpc.client.Error) as e:
    print('Could not unregister from group manager: ', e)

def getListOfPeers():
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  print ('Getting list of peers from group manager')
  PEERS = groupManagerProxy().list()
  print ('Got list of peers: ', PEERS)
  return PEERS

def sendLog(report):
  # C2 report (dict). The comparison server reads report["log"] for Metrics 1 and 2 and the
  # whole report for Metric 3.
  print('Sending the replica report to the server for comparison...')
  comparisonProxy().submitLog(report)

# Function to wait for the start signal from the comparison server:
def waitToStart():
  # One start() call. The XML-RPC response is sent before this returns.
  peerServer.handle_request()
  return (peerService.myself, peerService.nMsgs)

def main():
  global peerServer, PEERS
  # Missing addresses must fail before any port is bound (here, not at import: the tests import
  # this module without them)
  check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')
  if WORKLOAD not in WORKLOAD_MODES:
    print('Invalid WORKLOAD ' + repr(WORKLOAD) + ': use one of ' + ', '.join(WORKLOAD_MODES))
    sys.exit(1)
  print('Workload: ' + WORKLOAD + ', seed ' + str(WORKLOAD_SEED))
  if ORDERING not in ORDERING_MODES:
    print('Invalid ORDERING ' + repr(ORDERING) + ': use one of ' + ', '.join(ORDERING_MODES))
    sys.exit(1)
  print('Ordering: ' + ORDERING)

  peerServer = ReusableSimpleXMLRPCServer(
    ('0.0.0.0', PEER_TCP_PORT),
    allow_none=True,
    logRequests=False,
  )
  peerServer.register_instance(peerService)

  # UDP port bound and receiver/retransmission threads started (they live for the whole process)
  mcast.start()
  registerWithGroupManager()
  print('Handler started')

  roundNumber = 0
  while 1:
    print('Waiting for signal to start...')
    (myself, nMsgs) = waitToStart()
    print('I am up, and my ID is: ', str(myself))

    if nMsgs == 0:
      print('Terminating.')
      exit(0)

    roundNumber = roundNumber + 1
    print('Starting round ' + str(roundNumber))

    PEERS = getListOfPeers()

    # The state of the replica is zeroed every round. Before start_round: DATA of the new round
    # is only delivered after it, so no command of this round finds the old state, and a late
    # delivery of the previous round in between is ignored by onDeliver.
    reset_replica(roundNumber)
    cmds = workload.generate(WORKLOAD_SEED, roundNumber, myself, nMsgs, WORKLOAD)

    # New round (messages of other rounds are no longer accepted) and handshakes to all peers
    mcast.start_round(roundNumber, myself, [(i, ip) for i, ip in enumerate(PEERS)])

    # Block until all handshakes were received (or timeout)
    timedOut = not mcast.wait_all_ready(ROUND_TIMEOUT)
    cmdsSent = 0
    if not timedOut:
      print('Main Thread: Received all handshakes. Sending data messages.')

      # Send my commands of the round to all processes (myself included: my own replica
      # applies them when they are delivered, like the others')
      for cmd in cmds:
        # Wait some random time between successive messages
        time.sleep(random.randrange(10,100)/1000)
        t0 = time.monotonic()
        seq = mcast.multicast(cmd)
        cmdsSent += 1
        record_send(seq, t0)   # after the call: never hold bankLock while calling mcast

      # Tell all processes that I have no more messages to send (and how many I sent)
      mcast.end_round()

      # Wait until I received everything (or timeout), and everyone acknowledged everything I
      # sent (or timeout; wait_acked prints the pending sends on timeout)
      timedOut = not mcast.wait_complete(ROUND_TIMEOUT)
      if not timedOut:
        mcast.wait_acked(ROUND_TIMEOUT)

    if timedOut:
      # Do not hang: send the partial log so that the verification reports the loss
      print('ERROR: round ' + str(roundNumber) + ' timed out after ' + str(ROUND_TIMEOUT) + ' s: ' +
            mcast.describe_missing())

    logList = mcast.delivered_log()
    st = mcast.stats()
    print('Round ' + str(roundNumber) + ' finished: ' + str(len(logList)) + ' messages delivered, ' +
          str(st['data_sent']) + ' data sent, ' + str(st['acks_sent']) + ' acks sent, ' +
          str(st['retransmissions']) + ' retransmissions, ' + str(st['duplicates']) + ' duplicates discarded, ' +
          str(st['gaps']) + ' gaps detected, ' + str(st['held_back']) + ' held back')

    # Report of the replica (C2), with the log that matches its balances
    report = current_report(myself, round_stats(cmdsSent, st))
    balances = {conta: int(saldo) for (conta, saldo) in report['balances'].items()}
    refused = sum(1 for (_, _, r) in report['results'] if r == RECUSADO)
    print('Replica ' + str(myself) + ' round ' + str(roundNumber) + ': hash=' + report['hash'][:12] +
          ' A=' + format_reais(balances['A']) + ' B=' + format_reais(balances['B']) +
          ' recusados=' + str(refused))

    # Write log file (list of (sender, seq), read by tests/check_logs.py)
    logFile = open('logfile'+str(myself)+'.log', 'w')
    logFile.writelines(str(logList))
    logFile.close()

    # Report of this round (C2), one file per round
    with open('logfile' + str(myself) + '-r' + str(roundNumber) + '.json', 'w') as reportFile:
      json.dump(report, reportFile)

    # C2 report to the comparison server (Metrics 1, 2 and 3)
    sendLog(report)

if __name__ == '__main__':
  main()
