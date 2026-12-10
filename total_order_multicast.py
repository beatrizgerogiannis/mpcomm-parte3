# Delivery layer for ORDERING=total: Lamport totally ordered multicast (Tanenbaum & van Steen,
# ch. 5) on top of the reliable FIFO multicast of multicast.py, with the same interface.
#
#   peer (application)  --multicast(cmd)-->  TotalOrderMulticast  --CMD/TACK/TEND (C5)-->
#                                            ReliableFifoMulticast (inner)  --UDP-->  other peers
#   peer (application)  <--on_deliver(sender, k, cmd)--  (same total order in every replica)
#
# The Lamport logic itself is in total_order.py (LamportQueue, pure, tested). This module only
# wires it to the FIFO layer:
#   - One output queue and ONE sender thread, the only caller of inner.multicast() and
#     inner.end_round() (rnd.nextSeq has no lock, and netsim.send may sleep). The receiver thread
#     never sends: it only enqueues the TACKs.
#   - Every C5 message is stamped under self.cond when it is put in the queue. The queue is FIFO,
#     so each peer puts its messages on the channel in increasing ts, as total_order.py assumes.
#   - inner.end_round() announces total = nextSeq, so it is requested (a special item in the
#     queue) only after my TEND, the TEND of all N and all my TACKs were enqueued.
#
# Lock order: sendLock -> inner locks; sendLock -> self.cond; inner.roundLock -> self.cond.
# Nobody calls the inner layer holding self.cond.

import queue
import threading
import time
import traceback

from multicast import ReliableFifoMulticast
from total_order import LamportQueue

END_MARKER = 'END'   # kind of the queue item that asks the sender thread for inner.end_round()


def _is_int(x):
  # bool is a subclass of int in Python, but True/False are not valid numbers here (as in transport.py)
  return isinstance(x, int) and not isinstance(x, bool)


def check_c5(kind, payload, n_peers):
  # Raises ValueError if the integer fields of a CMD/TACK/TEND (C5) are invalid, before anything
  # reaches the LamportQueue (a TEND with n="20" would break is_done(), for example). Other kinds
  # are not checked here
  if kind not in ('CMD', 'TACK', 'TEND'):
    return
  if not _is_int(payload.get('ts')):
    raise ValueError('ts must be an integer')
  if kind == 'CMD' and not _is_int(payload.get('k')):
    raise ValueError('k must be an integer')
  if kind == 'TEND' and not (_is_int(payload.get('n')) and payload['n'] >= 0):
    raise ValueError('n must be an integer >= 0')
  if kind == 'TACK':
    of = payload.get('of')
    if not (isinstance(of, list) and len(of) == 2 and _is_int(of[0]) and _is_int(of[1])
            and 0 <= of[0] < n_peers):
      raise ValueError('of must be [sender, ts] with 0 <= sender < N')


class TotalOrderMulticast:
  # Interface used by the application (same as ReliableFifoMulticast):
  #   start(), start_round(number, my_id, peers), wait_all_ready(timeout), multicast(cmd) -> k,
  #   end_round(), wait_complete(timeout), wait_acked(timeout), delivered_log(), stats(),
  #   describe_missing(), currentRound
  # on_deliver(sender, k, cmd) is called in the receiver thread of the FIFO layer, in total order,
  # holding the FIFO round lock but not self.cond.

  def __init__(self, n_peers, on_deliver, inner=None):
    # inner: only for tests (a ReliableFifoMulticast without real sockets)
    self.n_peers = n_peers
    self.on_deliver = on_deliver
    self.inner = inner if inner is not None else ReliableFifoMulticast(n_peers, None)
    self.inner.on_deliver = self._on_inner_deliver   # the FIFO layer delivers C5 messages to me
    self.cond = threading.Condition()   # guards everything below, notified on every change
    self.lq = None             # LamportQueue of the current round (None before the 1st start_round)
    self.roundNumber = None    # round of self.lq
    self.nextK = 0             # k of my next CMD (= CMDs sent in the round)
    self.tacksQueued = 0       # TACKs I enqueued in the round
    self.tendQueued = False    # my TEND was enqueued
    self.endRequested = False  # the END_MARKER was enqueued
    self.unsent = 0            # items enqueued and not yet handled by the sender thread
    self.outq = queue.Queue()  # (round, kind, payload) for the sender thread
    # Held by the sender thread while it checks the round and calls the inner layer, and by
    # start_round while it changes the round: a message is never sent in another round
    self.sendLock = threading.Lock()
    self.started = False

  @property
  def currentRound(self):
    # Round of the FIFO layer (the peer reads .number and .myself in onDeliver)
    return self.inner.currentRound

  def start(self):
    if self.started:
      raise RuntimeError('TotalOrderMulticast.start() called twice')
    self.started = True
    self.inner.start()
    Sender(self).start()

  def start_round(self, number, my_id, peers):
    # The new LamportQueue is created BEFORE the FIFO layer changes round: a late delivery of the
    # previous round, in between, is discarded by _on_inner_deliver (round != self.roundNumber)
    with self.sendLock:
      with self.cond:
        self.lq = LamportQueue(self.n_peers, my_id)
        self.roundNumber = number
        self.nextK = 0
        self.tacksQueued = 0
        self.tendQueued = False
        self.endRequested = False
        self.cond.notify_all()
      self.inner.start_round(number, my_id, peers)

  def wait_all_ready(self, timeout):
    return self.inner.wait_all_ready(timeout)

  def multicast(self, cmd):
    # Enqueues my next CMD; returns its k (0, 1, 2...), used by the peer as seq
    with self.cond:
      lq = self._lq()
      k = self.nextK
      self.nextK += 1
      self._enqueue('CMD', {'t': 'CMD', 'ts': lq.stamp(), 'k': k, 'cmd': cmd})
    return k

  def end_round(self):
    # Enqueues my TEND (n = CMDs I sent); the inner END follows when everything is ready
    with self.cond:
      lq = self._lq()
      self._enqueue('TEND', {'t': 'TEND', 'ts': lq.stamp(), 'n': self.nextK})
      self.tendQueued = True
      self._maybe_request_end(lq)

  def wait_complete(self, timeout):
    # True when the FIFO layer completed AND every CMD of the round was delivered in total order.
    # A single deadline for the two waits
    deadline = time.monotonic() + timeout
    if not self.inner.wait_complete(timeout):
      return False
    with self.cond:
      lq = self._lq()
      return self.cond.wait_for(lq.is_done, max(0.0, deadline - time.monotonic()))

  def wait_acked(self, timeout):
    # First the sender thread must have handed everything to the FIFO layer (otherwise its pending
    # list could still be empty), then everything sent must be acknowledged
    deadline = time.monotonic() + timeout
    with self.cond:
      drained = self.cond.wait_for(lambda: self.unsent == 0, timeout)
      unsent = self.unsent
    if not drained:
      print('ERROR: round ' + str(self.roundNumber) + ': ' + str(unsent) + ' messages of the total ' +
            'order layer not sent after ' + str(timeout) + ' s')
      return False
    return self.inner.wait_acked(max(0.0, deadline - time.monotonic()))

  def delivered_log(self):
    # CMDs delivered in the current round, (sender, k) in total order
    with self.cond:
      return list(self._lq().log)

  def stats(self):
    st = dict(self.inner.stats())   # data_sent, acks_sent, retransmissions... (not under self.cond)
    with self.cond:
      st['tacks_sent'] = self.tacksQueued
    return st

  def describe_missing(self):
    missing = self.inner.describe_missing()
    with self.cond:
      return missing + '; total order: ' + self._lq().describe()

  def _lq(self):
    if self.lq is None:
      raise RuntimeError('no round started (call start_round first)')
    return self.lq

  def _enqueue(self, kind, payload):
    # Caller holds self.cond (the order of the queue is the order of the ts)
    self.unsent += 1
    self.outq.put((self.roundNumber, kind, payload))

  def _maybe_request_end(self, lq):
    # Caller holds self.cond. The inner END carries total = nextSeq, so it goes only after my TEND,
    # the TEND of all N peers (no CMD can arrive after them: FIFO) and all my TACKs
    if (not self.endRequested and self.tendQueued and lq.all_tends()
        and self.tacksQueued == lq.tacks_due()):
      self.endRequested = True
      self._enqueue(END_MARKER, None)

  def _on_inner_deliver(self, sender, seq, payload):
    # Callback of the FIFO layer: receiver thread, holding its round lock. Must not send: TACKs
    # are enqueued for the sender thread
    rnd = self.inner.currentRound
    with self.cond:
      lq = self.lq
      if lq is None or rnd is None or rnd.number != self.roundNumber:
        print('Total order: message ' + str(seq) + ' from process ' + str(sender) + ' of round ' +
              str(rnd.number if rnd is not None else None) + ' ignored (layer is in round ' +
              str(self.roundNumber) + ')')
        return
      kind = payload.get('t') if isinstance(payload, dict) else None
      try:
        check_c5(kind, payload, self.n_peers)
        if kind == 'CMD':
          ts = payload['ts']
          lq.observe(ts)   # before any stamp(): the TACK gets a larger ts than the CMD
          if lq.on_cmd(sender, ts, payload['k'], payload['cmd']) and sender != lq.my_id:
            self._enqueue('TACK', {'t': 'TACK', 'ts': lq.stamp(), 'of': [sender, ts]})
            self.tacksQueued += 1
        elif kind == 'TACK':
          lq.observe(payload['ts'])
          ofSender, ofTs = payload['of']
          lq.on_tack(sender, ofSender, ofTs)
        elif kind == 'TEND':
          lq.observe(payload['ts'])
          lq.on_tend(sender, payload['n'])
        else:
          print('Total order: discarded message ' + str(seq) + ' from process ' + str(sender) +
                ' with unknown type ' + repr(kind))
          return
      except (KeyError, TypeError, ValueError):
        print('Total order: discarded malformed ' + str(kind) + ' ' + str(seq) + ' from process ' +
              str(sender) + ': ' + repr(payload))
        return
      deliverable = lq.pop_deliverable()
      self._maybe_request_end(lq)
      self.cond.notify_all()
    # Outside self.cond (still in the receiver thread, in total order)
    for (s, k, cmd) in deliverable:
      self.on_deliver(s, k, cmd)


# Sender thread (started once): the only caller of inner.multicast() and inner.end_round()
class Sender(threading.Thread):
  def __init__(self, tom):
    threading.Thread.__init__(self, daemon=True)
    self.tom = tom

  def run(self):
    while True:
      item = self.tom.outq.get()
      # An exception must not kill the thread (nothing would be sent anymore)
      try:
        self.sendOne(item)
      except Exception:
        print('ERROR: exception in total order sender thread (continuing):')
        traceback.print_exc()
      finally:
        with self.tom.cond:
          self.tom.unsent -= 1
          self.tom.cond.notify_all()

  def sendOne(self, item):
    (roundNumber, kind, payload) = item
    tom = self.tom
    with tom.sendLock:
      rnd = tom.inner.currentRound
      if rnd is None or rnd.number != roundNumber:
        # Left over from a round that timed out: never send it in another round
        print('Total order: ' + kind + ' of round ' + str(roundNumber) + ' not sent (layer is in round ' +
              str(rnd.number if rnd is not None else None) + ')')
      elif kind == END_MARKER:
        tom.inner.end_round()
      else:
        tom.inner.multicast(payload)
