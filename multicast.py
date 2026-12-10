# Delivery layer: reliable FIFO multicast between the peers (positive ACK + retransmission by
# timeout, rounds, hold-back queue per sender). Moved unchanged from peerCommunicatorUDP.py (#3).
#
#   peer (application)  --multicast(payload)-->  ReliableFifoMulticast  --UDP-->  other peers
#   peer (application)  <--on_deliver(sender, seq, payload)--  (FIFO order per sender)
#
# The protocol logic itself is in reliability.py (pure, tested); the JSON encoding and the
# size limit are in transport.py; loss/delay simulation is in netsim.py. This module owns the
# UDP sockets and the two long-lived threads (receiver and retransmitter).
# It must not import anything from the application (bank, workload): Part 3 replaces this
# class by a total-order multicast with the same interface.

import os
import threading
import time
import traceback
from socket import socket, AF_INET, SOCK_DGRAM, SOL_SOCKET, SO_REUSEADDR

import netsim   # software-level network simulator (LOSS_RATE / DELAY_MS / JITTER_MS)
import transport   # JSON encode/decode of the UDP messages
from constMP import PEER_UDP_PORT
from reliability import (RoundState, PendingSends, pending_key, make_ack, key_from_ack,
                         classify_round, should_give_up)

# Reliable delivery (positive ACK + retransmission by timeout; see reliability.py)
RETRANS_TIMEOUT = int(os.environ.get('RETRANS_TIMEOUT_MS', 200)) / 1000  # seconds
MAX_RETRIES = int(os.environ.get('MAX_RETRIES', 100))  # retransmissions per item
RETRANS_CHECK_INTERVAL = 0.05  # seconds
# Max wait (seconds) for the handshakes and for the end of the round; on timeout the partial
# log is written and sent anyway, so the comparison server reports the loss instead of hanging
ROUND_TIMEOUT = float(os.environ.get('ROUND_TIMEOUT_S', 120))


# State of one round, shared by the thread that sends (main thread in ORDERING=fifo, the sender
# thread of TotalOrderMulticast in ORDERING=total) and the receiver thread (guarded by roundLock)
class Round:
  def __init__(self, number, myself, n_peers, peerAddrs):
    self.number = number      # round number given by the application
    self.myself = myself      # my ID in this round
    self.peerAddrs = peerAddrs   # IP of every peer of the round (myself included), by ID
    self.state = RoundState(n_peers)
    self.allReady = threading.Event()   # set when handshakes from all N peers were received
    self.complete = threading.Event()   # set when all messages and ENDs were received
    self.retransmissions = 0
    # Cost of the round (C6): READY/DATA/END sent for the first time (myself included) and ACKs
    # sent (duplicates and ACKs of past rounds included, counted in the current round)
    self.dataSent = 0
    self.acksSent = 0
    self.gapsDetected = 0
    self.payloads = {}   # (sender, seq) -> payload, kept from reception until delivery
    self.nextSeq = 0     # seq of my next DATA (= number of multicast() calls in the round)


class ReliableFifoMulticast:
  # Interface used by the application (see docs/contratos.md, "Interface de entrega"):
  #   start(), start_round(number, my_id, peers), wait_all_ready(timeout), multicast(payload),
  #   end_round(), wait_complete(timeout), wait_acked(timeout), delivered_log(), stats(),
  #   describe_missing()
  # on_deliver(sender, seq, payload) is called in the receiver thread, in FIFO order per sender
  # (after the hold-back), before the round is marked complete. It runs while holding the round
  # lock (reentrant: it may call delivered_log()/stats()), so it must not block.

  def __init__(self, n_peers, on_deliver):
    self.n_peers = n_peers
    self.on_deliver = on_deliver
    self.roundLock = threading.RLock()
    self.currentRound = None   # Round being executed (None before the first start_round)
    # Messages sent and not yet acknowledged (guarded by pendingCond, notified when it empties)
    self.pending = PendingSends()
    self.pendingCond = threading.Condition()
    self.sendSocket = None
    self.recvSocket = None
    self.started = False

  def start(self):
    # Binds the UDP port and starts the receiver and retransmission threads, which live for the
    # whole process (not one per round). Called once.
    if self.started:
      raise RuntimeError('ReliableFifoMulticast.start() called twice')
    self.started = True
    # UDP sockets to send and receive data messages:
    # Create send socket
    self.sendSocket = socket(AF_INET, SOCK_DGRAM)
    #Create and bind receive socket
    self.recvSocket = socket(AF_INET, SOCK_DGRAM)
    # Allow immediate reuse of the port after closing
    self.recvSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
    self.recvSocket.bind(('0.0.0.0', PEER_UDP_PORT))
    MsgHandler(self).start()
    Retransmitter(self).start()

  def start_round(self, number, my_id, peers):
    # peers: list of (id, ip) sorted by id, myself included. New round: messages of other rounds
    # are no longer accepted. Sends the handshakes (reliably: retransmitted until each peer
    # acknowledges), to every peer including myself.
    peerAddrs = [ip for (_, ip) in peers]
    with self.roundLock:
      self.currentRound = Round(number, my_id, self.n_peers, peerAddrs)
      rnd = self.currentRound
    for addrToSend in peerAddrs:
      print('Sending handshake to ', addrToSend)
      self.sendReliable(addrToSend, ('READY', rnd.number, my_id))
    print('Main Thread: Sent all handshakes. handShakeCount=', str(len(rnd.state.ready)))

  def wait_all_ready(self, timeout):
    # Blocks until the receiver thread has received all handshakes; False on timeout
    return self._round().allReady.wait(timeout)

  def multicast(self, payload):
    # Sends DATA with my next seq (0, 1, 2...) to every peer, myself included; returns the seq.
    # rnd.nextSeq has no lock: a single thread calls multicast()/end_round() (the main thread in
    # ORDERING=fifo, the sender thread of TotalOrderMulticast, under its sendLock, in ORDERING=total)
    rnd = self._round()
    seq = rnd.nextSeq
    rnd.nextSeq += 1
    for addrToSend in rnd.peerAddrs:
      self.sendReliable(addrToSend, ('DATA', rnd.number, rnd.myself, seq, payload))
      print('Sent message ' + str(seq))
    return seq

  def end_round(self):
    # Tells all processes that I have no more messages to send (and how many I sent)
    rnd = self._round()
    for addrToSend in rnd.peerAddrs:
      self.sendReliable(addrToSend, ('END', rnd.number, rnd.myself, rnd.nextSeq))

  def wait_complete(self, timeout):
    # Blocks until all messages and ENDs of the round were received and delivered; False on timeout
    return self._round().complete.wait(timeout)

  def wait_acked(self, timeout):
    # Blocks until everyone acknowledged everything I sent; False on timeout (items are also
    # dropped after MAX_RETRIES retransmissions). On timeout prints what is still pending.
    rnd = self._round()
    with self.pendingCond:
      acked = self.pendingCond.wait_for(self.pending.empty, timeout=timeout)
      stillPending = [] if acked else self.pending.keys()
    if not acked:
      # Do not hang: the caller goes on (the retransmitter keeps trying up to MAX_RETRIES)
      print('ERROR: round ' + str(rnd.number) + ': pending sends not acknowledged after ' +
            str(timeout) + ' s (destination, kind, round, sender, seq): ' + str(stillPending))
    return acked

  def delivered_log(self):
    # Messages delivered in the current round, (sender, seq) in delivery (FIFO) order
    with self.roundLock:
      return list(self._round().state.log)

  def stats(self):
    with self.roundLock:
      rnd = self._round()
      return {'retransmissions': rnd.retransmissions,
              'data_sent': rnd.dataSent,
              'acks_sent': rnd.acksSent,
              'duplicates': rnd.state.duplicates,
              'gaps': rnd.gapsDetected,
              'held_back': rnd.state.held_back}

  # Describes what is missing in the current round (called on timeout): READY, gaps per sender,
  # END, and the messages stuck in the holdback (received but not delivered because a lower seq
  # is missing)
  def describe_missing(self):
    N = self.n_peers
    with self.roundLock:
      st = self._round().state
      missingReady = sorted(set(range(N)) - st.ready)
      missingEnd = sorted(set(range(N)) - set(st.totals))
      heldBack = {s: st.held(s) for s in range(N) if st.held(s)}
      gaps = {}
      for sender in range(N):
        seqs = st.received.get(sender, set())
        if sender in st.totals:
          missing = [k for k in range(st.totals[sender]) if k not in seqs]
        else:
          missing = st.gaps(sender)   # total unknown: only the holes below the highest seq
        if missing:
          gaps[sender] = missing
    return ('missing READY from ' + str(missingReady) + '; gaps per sender ' + str(gaps) +
            '; missing END from ' + str(missingEnd) + '; held back per sender ' + str(heldBack))

  def _round(self):
    rnd = self.currentRound
    if rnd is None:
      raise RuntimeError('no round started (call start_round first)')
    return rnd

  # Send msg to addr and keep it pending until the ACK arrives (retransmitted by Retransmitter)
  def sendReliable(self, addr, msg):
    msgPack = transport.encode(msg)
    with self.pendingCond:
      # Registered before sending, so that a fast ACK always finds it
      self.pending.add(pending_key(addr, msg), msgPack, time.monotonic())
    netsim.send(self.sendSocket, msgPack, (addr, PEER_UDP_PORT))
    # Called by a single thread that never overlaps a change of currentRound: the main thread in
    # ORDERING=fifo (which also calls start_round), or the sender thread of TotalOrderMulticast in
    # ORDERING=total (under its sendLock, which start_round also holds), so the message belongs to
    # the current round. Not nested in pendingCond (lock order).
    with self.roundLock:
      self.currentRound.dataSent += 1


# Long-lived receiver thread (started once): reads the UDP socket forever, ACKs every
# READY/DATA/END (including duplicates) and updates the state of the current round
class MsgHandler(threading.Thread):
  def __init__(self, mc):
    threading.Thread.__init__(self, daemon=True)
    self.mc = mc
    self.sock = mc.recvSocket

  def run(self):
    print('Handler is ready. Waiting for messages...')
    while True:
      # An exception must not kill the thread (the peer would stop receiving and ACKing)
      try:
        self.handleOne()
      except Exception:
        print('ERROR: exception in receiver thread (continuing):')
        traceback.print_exc()

  def handleOne(self):
    msgPack, addr = self.sock.recvfrom(1024)
    try:
      msg = transport.decode(msgPack)
    except ValueError as e:
      print('Discarded invalid packet from ', addr, ': ', e)
      return
    if msg[0] == 'ACK':
      self.handleAck(msg, addr)
    else:   # READY, DATA or END (anything else is rejected by transport.decode)
      self.handleMessage(msg, addr)

  def handleAck(self, msg, addr):
    # ('ACK', round, acker, ackedKind, sender, seq): match by acker ID → registered IP of the
    # round peer list. Never use addr[0] (AWS: public source vs private registered IP).
    mc = self.mc
    acker = msg[2]
    with mc.roundLock:
      r = mc.currentRound
      if r is None or acker < 0 or acker >= len(r.peerAddrs):
        print('Discarded ACK with invalid acker ' + str(acker) + ' from ', addr)
        return
      dest = r.peerAddrs[acker]
    with mc.pendingCond:
      if mc.pending.ack(key_from_ack(msg, dest)) and mc.pending.empty():
        mc.pendingCond.notify_all()

  def sendAck(self, msg, myself, peerAddrs):
    # ACK the original sender at their registered IP (peerAddrs[sender]), not the packet
    # source address (NAT / AWS public vs private).
    ack = make_ack(msg, myself)
    sender = msg[2]
    if sender < 0 or sender >= len(peerAddrs):
      print('Cannot ACK: invalid sender ' + str(sender))
      return
    dest = peerAddrs[sender]
    # ACKs go to the receive port of the sender (handled by its receiver thread)
    # (sent directly, without netsim, as before: transport.send would also apply netsim to ACKs)
    self.mc.sendSocket.sendto(transport.encode(ack), (dest, PEER_UDP_PORT))
    # Counted in the current round (the caller already holds the reentrant round lock)
    with self.mc.roundLock:
      self.mc.currentRound.acksSent += 1

  def handleMessage(self, msg, addr):
    kind = msg[0]
    rnd = msg[1]
    sender = msg[2]
    mc = self.mc
    with mc.roundLock:
      r = mc.currentRound
      which = classify_round(rnd, r.number if r is not None else None)
      if which == 'future':
        # Future round (the sender got its start signal before us): no ACK, so the sender
        # keeps retransmitting until we enter that round
        return
      self.sendAck(msg, r.myself, r.peerAddrs)
      if which == 'past':
        # Retransmission of an old round whose ACK was lost: the ACK above stops it
        print('Discarded ' + kind + ' from process ' + str(sender) + ' of old round ' + str(rnd))
        return
      st = r.state
      if kind == 'READY':
        if st.on_ready(sender):
          print('--- Handshake received: ', sender)
        else:
          print('Duplicate handshake from process ' + str(sender) + ' discarded')
        if st.all_ready():
          r.allReady.set()
      elif kind == 'DATA':
        seq = msg[3]
        if not st.valid_seq(sender, seq):
          st.on_data(sender, seq)   # counts it as invalid; the ACK above was already sent
          print('Discarded message ' + str(seq) + ' from process ' + str(sender) +
                ' (invalid seq: negative or >= total of its END)')
        elif st.seen(sender, seq):
          st.on_data(sender, seq)   # counts the duplicate
          print('Duplicate message ' + str(seq) + ' from process ' + str(sender) + ' discarded')
        else:
          expected = st.highest(sender) + 1
          if seq > expected:
            r.gapsDetected += 1
            print('Gap: from process ' + str(sender) + ' expected ' + str(expected) + ', got ' + str(seq))
          elif seq < expected:
            print('Late message ' + str(seq) + ' from process ' + str(sender) + ' fills a gap')
          # Kept until delivery: a message in the holdback is delivered by a later call
          r.payloads[(sender, seq)] = msg[4]
          delivered = st.on_data(sender, seq)
          if not delivered:
            print('Message ' + str(seq) + ' from process ' + str(sender) + ' put in holdback (waiting for ' +
                  str(st.next_deliver.get(sender, 0)) + ')')
          for (s, k) in delivered:
            mc.on_deliver(s, k, r.payloads.pop((s, k)))
      elif kind == 'END':
        if not st.on_end(sender, msg[3]):
          print('Duplicate END from process ' + str(sender) + ' discarded')
      if st.is_complete():
        r.complete.set()


# Retransmission thread (started once): every 50 ms, resends what was not acknowledged
# within RETRANS_TIMEOUT; gives up on an item after MAX_RETRIES retransmissions
class Retransmitter(threading.Thread):
  def __init__(self, mc):
    threading.Thread.__init__(self, daemon=True)
    self.mc = mc

  def run(self):
    while True:
      time.sleep(RETRANS_CHECK_INTERVAL)
      # An exception must not kill the thread (nothing would be retransmitted anymore)
      try:
        self.checkOnce()
      except Exception:
        print('ERROR: exception in retransmission thread (continuing):')
        traceback.print_exc()

  def checkOnce(self):
    mc = self.mc
    now = time.monotonic()
    toResend = []
    with mc.pendingCond:
      for (key, msgPack, sends) in mc.pending.due(now, RETRANS_TIMEOUT):
        if should_give_up(sends, MAX_RETRIES):
          mc.pending.drop(key)
          print('ERROR: giving up on ' + str(key) + ' after ' + str(MAX_RETRIES) +
                ' retransmissions without ACK (destination, kind, round, sender, seq)')
        else:
          mc.pending.mark_resent(key, now)
          toResend.append((key[0], msgPack))
      if mc.pending.empty():
        mc.pendingCond.notify_all()
    for (addr, msgPack) in toResend:
      netsim.send(mc.sendSocket, msgPack, (addr, PEER_UDP_PORT))
    if toResend:
      with mc.roundLock:
        if mc.currentRound is not None:
          mc.currentRound.retransmissions += len(toResend)
