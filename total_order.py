# Lamport totally ordered multicast (Tanenbaum & van Steen, ch. 5).
# Pure logic, no sockets, threads or time: used by total_order_multicast.py and tested in
# tests/test_total_order.py.
#
# Messages (payload of a DATA of the reliable FIFO layer, contract C5):
#   {"t": "CMD",  "ts": ts, "k": k, "cmd": {...}}   # k = index of the command at its sender
#   {"t": "TACK", "ts": ts, "of": [sender, ts]}     # acknowledges the CMD (sender, ts)
#   {"t": "TEND", "ts": ts, "n": n}                 # n = CMDs sent by this peer in the round
#
# Total order = (ts, sender ID). A CMD is delivered when it is at the head of the queue and has been
# acknowledged by all N peers (the CMD itself counts as its sender's acknowledgement).
# Why it works: channels are FIFO per pair (including to itself) and the caller calls observe()
# before stamp(), so a TACK from peer j has ts > the acknowledged CMD's ts. Any CMD that j sent
# before that TACK arrived before it (FIFO), and any CMD j sends later has an even larger ts: once
# all N have acknowledged the head, no CMD with a smaller (ts, sender) can still arrive.

import heapq

DESCRIBE_LIMIT = 10   # queued CMDs listed by describe()


class LamportQueue:

  def __init__(self, n_peers, my_id):
    self.n_peers = n_peers
    self.my_id = my_id
    self.clock = 0          # Lamport clock
    self.queue = []         # heap of (ts, sender) of the CMDs received and not delivered yet
    self.cmds = {}          # (sender, ts) -> (k, cmd) of every CMD received (kept to detect duplicates)
    self.acks = {}          # (sender, ts) -> set of peers that acknowledged it (TACK may precede the CMD)
    self.tends = {}         # sender -> number of CMDs announced in its TEND
    self.log = []           # delivered CMDs (sender, k), in total order
    self.duplicates = 0     # duplicates discarded (CMD, TACK and TEND)
    self._everyone = frozenset(range(n_peers))

  def stamp(self):
    # Clock for a message this peer sends (CMD, TACK or TEND)
    self.clock += 1
    return self.clock

  def observe(self, ts):
    # Clock update on receiving any CMD, TACK or TEND
    self.clock = max(self.clock, ts) + 1

  def on_cmd(self, sender, ts, k, cmd):
    # True if this CMD is new; the caller then sends a TACK if sender != my_id
    key = (sender, ts)
    if key in self.cmds:
      self.duplicates += 1
      return False
    self.cmds[key] = (k, cmd)
    self.acks.setdefault(key, set()).add(sender)   # implicit acknowledgement of the sender
    heapq.heappush(self.queue, (ts, sender))       # total order: ts, ties broken by sender ID
    return True

  def on_tack(self, acker, of_sender, of_ts):
    # True if this acknowledgement is new. Kept even if the CMD has not arrived yet: the TACK comes
    # through the acker's channel, the CMD through the sender's
    ackers = self.acks.setdefault((of_sender, of_ts), set())
    if acker in ackers:
      self.duplicates += 1
      return False
    ackers.add(acker)
    return True

  def on_tend(self, sender, n):
    # True if this TEND is new
    if sender in self.tends:
      self.duplicates += 1
      return False
    self.tends[sender] = n
    return True

  def pop_deliverable(self):
    # Removes and returns, in total order, the CMDs at the head of the queue acknowledged by all N
    # peers: list of (sender, k, cmd). Stops at the first one still missing an acknowledgement
    delivered = []
    while self.queue:
      ts, sender = self.queue[0]
      key = (sender, ts)
      if not self._everyone <= self.acks[key]:    # needs the acknowledgement of all N peers
        break
      heapq.heappop(self.queue)
      k, cmd = self.cmds[key]
      self.log.append((sender, k))
      delivered.append((sender, k, cmd))
    return delivered

  def tacks_due(self):
    # TACKs this peer must send: one for each CMD received from another sender
    return sum(1 for (sender, _ts) in self.cmds if sender != self.my_id)

  def all_tends(self):
    return self._everyone <= set(self.tends)

  def is_done(self):
    # TEND from all N, every announced CMD delivered, queue empty
    return (self.all_tends() and len(self.log) == sum(self.tends.values())
            and not self.queue)

  def describe(self):
    # Summary for a timeout message: what is still blocking the round
    expected = sum(self.tends.values()) if self.all_tends() else '?'
    parts = ['delivered %d/%s, clock %d' % (len(self.log), expected, self.clock)]
    head = sorted(self.queue)
    for ts, sender in head[:DESCRIBE_LIMIT]:
      k = self.cmds[(sender, ts)][0]
      missing = sorted(self._everyone - self.acks[(sender, ts)])
      parts.append('CMD (sender %d, ts %d, k %d) waiting for TACK from %s' % (sender, ts, k, missing))
    if len(head) > DESCRIBE_LIMIT:
      parts.append('... %d more queued' % (len(head) - DESCRIBE_LIMIT))
    unknown = sorted(key for key in self.acks if key not in self.cmds)
    if unknown:
      parts.append('TACK for CMDs not received yet (sender, ts): %s' % unknown)
    missing_tends = sorted(self._everyone - set(self.tends))
    if missing_tends:
      parts.append('TEND missing from %s' % missing_tends)
    return '; '.join(parts)
