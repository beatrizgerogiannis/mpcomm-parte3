import contextlib
import io
import os
import queue
import random
import sys
import threading
import time
import unittest
from collections import deque
from unittest.mock import MagicMock

# Allow importing total_order_multicast.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

import transport
from bank import Bank
from constMP import PEER_UDP_PORT
from multicast import ReliableFifoMulticast, MsgHandler
from total_order_multicast import TotalOrderMulticast

DEP_A = {"op": "DEPOSITAR", "conta": "A", "valor": 10000}
JUROS_A = {"op": "JUROS", "conta": "A", "bp": 100}
WAIT = 5   # seconds; only reached if something is wrong


def make_tom(n, on_deliver, sock, outq=None):
	# TotalOrderMulticast over a FIFO layer without real sockets: start() runs only the sender thread.
	# outq: replaces the output queue (before the sender thread starts)
	inner = ReliableFifoMulticast(n, None)
	inner.sendSocket = sock
	inner.start = lambda: None
	tom = TotalOrderMulticast(n, on_deliver, inner=inner)
	if outq is not None:
		tom.outq = outq
	tom.start()
	return tom, MsgHandler(inner)


def wait_sent(tom):
	# Until the sender thread handed every queued item to the FIFO layer
	with tom.cond:
		return tom.cond.wait_for(lambda: tom.unsent == 0, WAIT)


# ---------------------------------------------------------------------------------------------
# One instance, mock socket: the messages it sends and what it does with the ones it receives
# ---------------------------------------------------------------------------------------------

PEERS2 = [(0, '10.0.0.1'), (1, '10.0.0.2')]
PEERS3 = [(0, '10.0.0.1'), (1, '10.0.0.2'), (2, '10.0.0.3')]


class Base(unittest.TestCase):
	PEERS = PEERS2   # group of the instance (I am peer 0)
	OUTQ = None      # class of the output queue (None: the normal one)

	def setUp(self):
		self.delivered = []
		self.sock = MagicMock()
		# The output of the test (all threads) goes to self.out
		self.out = io.StringIO()
		redirect = contextlib.redirect_stdout(self.out)
		redirect.__enter__()
		self.addCleanup(redirect.__exit__, None, None, None)
		outq = self.OUTQ() if self.OUTQ is not None else None
		self.tom, self.handler = make_tom(len(self.PEERS), lambda s, k, c: self.delivered.append((s, k, c)),
										  self.sock, outq)
		self.addCleanup(wait_sent, self.tom)   # runs first: the sender thread is idle after the test
		self.tom.start_round(1, 0, self.PEERS)

	def receive(self, sender, seq, payload, rnd=1):
		msg = ('DATA', rnd, sender, seq, payload)
		self.handler.handleMessage(transport.decode(transport.encode(msg)), (self.PEERS[sender][1], PEER_UDP_PORT))

	def sent_to_me(self):
		# DATA/END this peer sent to itself (one copy of each multicast), in send order
		self.assertTrue(wait_sent(self.tom))
		msgs = [transport.decode(c.args[0]) for c in self.sock.sendto.call_args_list
				if c.args[1] == ('10.0.0.1', PEER_UDP_PORT)]
		return [m for m in msgs if m[0] in ('DATA', 'END')]


class TestSend(Base):

	def test_multicast_returns_k_and_stamps_increasing_ts(self):
		self.assertEqual([self.tom.multicast(DEP_A), self.tom.multicast(JUROS_A)], [0, 1])
		payloads = [m[4] for m in self.sent_to_me()]
		self.assertEqual(payloads, [{"t": "CMD", "ts": 1, "k": 0, "cmd": DEP_A},
									{"t": "CMD", "ts": 2, "k": 1, "cmd": JUROS_A}])

	def test_tack_for_other_sender_only_with_larger_ts(self):
		self.receive(1, 0, {"t": "CMD", "ts": 7, "k": 0, "cmd": DEP_A})
		self.receive(0, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})   # my own: no TACK
		self.receive(1, 1, {"t": "CMD", "ts": 7, "k": 0, "cmd": DEP_A})     # duplicate: no TACK
		tacks = [m[4] for m in self.sent_to_me() if m[4]["t"] == "TACK"]
		self.assertEqual(tacks, [{"t": "TACK", "ts": 9, "of": [1, 7]}])   # observe(7) -> 8, stamp -> 9
		self.assertEqual(self.tom.stats()["tacks_sent"], 1)

	def test_unknown_type_discarded(self):
		self.receive(1, 0, {"t": "XYZ", "ts": 3})
		self.receive(1, 1, {"op": "DEPOSITAR", "conta": "A", "valor": 1})   # payload of ORDERING=fifo
		self.receive(1, 2, {"t": "CMD", "ts": 4})                            # malformed
		self.assertEqual(self.delivered, [])
		self.assertEqual(self.tom.stats()["tacks_sent"], 0)
		self.assertIn("unknown type 'XYZ'", self.out.getvalue())
		self.assertNotIn("ERROR", self.out.getvalue())
		self.assertNotIn("WARNING", self.out.getvalue())

	def test_end_only_after_all_tends_and_tacks(self):
		self.tom.multicast(DEP_A)
		self.tom.end_round()
		self.assertEqual([m[0] for m in self.sent_to_me()], ['DATA', 'DATA'])   # CMD, TEND: no END yet
		for (seq, m) in enumerate(self.sent_to_me()):
			self.receive(0, seq, m[4])   # my CMD and my TEND come back to me
		self.receive(1, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})
		self.assertEqual([m[0] for m in self.sent_to_me()], ['DATA', 'DATA', 'DATA'])   # + TACK
		self.receive(1, 1, {"t": "TEND", "ts": 2, "n": 1})
		msgs = self.sent_to_me()
		self.assertEqual(msgs[-1], ['END', 1, 0, 3])   # total = CMD + TEND + TACK
		self.assertEqual(msgs[2][4]["t"], "TACK")

	def test_delivers_in_total_order_after_all_acks(self):
		self.receive(1, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})
		self.receive(0, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": DEP_A})
		self.assertEqual(self.delivered, [])
		# (1, ts 1) is acknowledged by both, but (0, ts 1) comes first (tie broken by ID) and still
		# misses the TACK of peer 1
		self.receive(0, 1, {"t": "TACK", "ts": 3, "of": [1, 1]})
		self.assertEqual(self.delivered, [])
		self.receive(1, 1, {"t": "TACK", "ts": 3, "of": [0, 1]})
		self.assertEqual(self.delivered, [(0, 0, DEP_A), (1, 0, JUROS_A)])
		self.assertEqual(self.tom.delivered_log(), [(0, 0), (1, 0)])

	def test_stats_and_describe(self):
		st = self.tom.stats()
		self.assertEqual((st["data_sent"], st["tacks_sent"]), (2, 0))   # READY to the 2 peers
		self.assertIn("retransmissions", st)
		self.receive(1, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})
		self.assertTrue(wait_sent(self.tom))
		desc = self.tom.describe_missing()
		self.assertIn("missing END from", desc)
		self.assertIn("; total order: delivered 0/?", desc)
		self.assertIn("CMD (sender 1, ts 1, k 0) waiting for TACK from [0]", desc)

	def test_current_round_is_the_fifo_round(self):
		self.assertIs(self.tom.currentRound, self.tom.inner.currentRound)
		self.assertEqual((self.tom.currentRound.number, self.tom.currentRound.myself), (1, 0))

	def test_methods_before_start_round(self):
		tom = TotalOrderMulticast(2, lambda s, k, c: None, inner=ReliableFifoMulticast(2, None))
		with self.assertRaises(RuntimeError):
			tom.multicast(DEP_A)


class TestRoundChange(Base):

	def test_late_delivery_of_previous_round_is_ignored(self):
		# A delivery of round 1 that arrives after the new LamportQueue was created and before the FIFO
		# layer entered round 2 would complete CMD (1, ts 1): it must not reach the application
		self.receive(1, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})
		realStart = self.tom.inner.start_round

		def lateThenStart(*args):
			self.receive(0, 0, {"t": "TACK", "ts": 3, "of": [1, 1]})
			realStart(*args)

		self.tom.inner.start_round = lateThenStart
		self.tom.start_round(2, 0, PEERS2)
		self.assertEqual(self.delivered, [])
		self.assertEqual(self.tom.delivered_log(), [])
		self.assertIn("of round 1 ignored (layer is in round 2)", self.out.getvalue())

	def test_new_round_resets_k_and_counters(self):
		self.tom.multicast(DEP_A)
		self.receive(1, 0, {"t": "CMD", "ts": 1, "k": 0, "cmd": JUROS_A})
		self.assertTrue(wait_sent(self.tom))
		self.tom.start_round(2, 0, PEERS2)
		self.assertEqual(self.tom.multicast(DEP_A), 0)
		self.assertEqual(self.tom.stats()["tacks_sent"], 0)

	def test_leftover_of_old_round_not_sent_in_new_round(self):
		# The sender thread is blocked (sendLock held, as start_round holds it) while round 1 enqueues
		# a CMD and the FIFO layer moves to round 2: the CMD must not be sent in round 2
		with self.tom.sendLock:
			self.tom.multicast(DEP_A)
			self.tom.inner.start_round(2, 0, PEERS2)
		self.assertEqual([m for m in self.sent_to_me() if m[0] == 'DATA'], [])
		self.assertIn("CMD of round 1 not sent", self.out.getvalue())

	def test_start_round_waits_for_item_being_sent(self):
		# The sender thread is inside inner.multicast() with a CMD of round 1: start_round must wait
		# for it (sendLock), so the CMD still goes out in round 1
		inSend, release = threading.Event(), threading.Event()
		realMulticast = self.tom.inner.multicast

		def blockedMulticast(payload):
			inSend.set()
			release.wait(WAIT)
			return realMulticast(payload)

		self.tom.inner.multicast = blockedMulticast
		self.tom.multicast(DEP_A)
		self.assertTrue(inSend.wait(WAIT))
		t = threading.Thread(target=self.tom.start_round, args=(2, 0, PEERS2), daemon=True)
		t.start()
		t.join(0.2)
		self.assertTrue(t.is_alive())               # waiting for the item being sent
		self.assertEqual(self.tom.roundNumber, 1)
		release.set()
		t.join(WAIT)
		self.assertFalse(t.is_alive())
		self.assertEqual([m[:4] for m in self.sent_to_me() if m[0] == 'DATA'], [['DATA', 1, 0, 0]])


class TestMalformed(Base):
	# C5 fields with the wrong type or out of range are discarded before reaching the LamportQueue
	PEERS = PEERS3

	def test_bad_integer_fields_discarded(self):
		bad = [{"t": "TEND", "ts": 1, "n": "20"},
			   {"t": "TEND", "ts": 2, "n": -1},
			   {"t": "TEND", "ts": True, "n": 0},
			   {"t": "TACK", "ts": 3, "of": [1, "7"]},
			   {"t": "TACK", "ts": 4, "of": [1]},
			   {"t": "TACK", "ts": 5, "of": [9, 7]},
			   {"t": "TACK", "ts": 6, "of": [True, 7]},
			   {"t": "CMD", "ts": 7, "k": "0", "cmd": DEP_A},
			   {"t": "CMD", "ts": 8.0, "k": 0, "cmd": DEP_A}]
		for (seq, payload) in enumerate(bad):
			self.receive(1, seq, payload)
		lq = self.tom.lq
		self.assertEqual((lq.tends, lq.acks, lq.cmds, lq.clock), ({}, {}, {}, 0))   # nothing reached it
		self.assertEqual(self.out.getvalue().count("discarded malformed"), len(bad))
		self.assertNotIn("ERROR", self.out.getvalue())
		self.assertNotIn("WARNING", self.out.getvalue())
		# Everything still works: describe, and valid TENDs after the bad ones complete the round
		self.assertIn("TEND missing from [0, 1, 2]", self.tom.describe_missing())
		self.assertFalse(lq.is_done())
		self.receive(0, 0, {"t": "TEND", "ts": 1, "n": 0})
		self.receive(1, len(bad), {"t": "TEND", "ts": 9, "n": 0})
		self.receive(2, 0, {"t": "TEND", "ts": 1, "n": 0})
		self.assertTrue(lq.is_done())
		self.assertIn("delivered 0/0", self.tom.describe_missing())


class RecordingQueue(queue.Queue):
	# Output queue that records the ts of the C5 messages in the order the sender thread takes them.
	# put() sleeps a random time first: if stamp() and the put were not atomic, another thread could
	# stamp a larger ts and put it ahead in the meantime
	def __init__(self):
		queue.Queue.__init__(self)
		self.rng = random.Random(0)
		self.taken = []

	def put(self, item, *args, **kwargs):
		time.sleep(self.rng.uniform(0, 0.001))
		queue.Queue.put(self, item, *args, **kwargs)

	def get(self, *args, **kwargs):
		item = queue.Queue.get(self, *args, **kwargs)
		if item[2] is not None:   # END_MARKER has no payload
			self.taken.append(item[2]['ts'])
		return item


class TestQueueOrder(Base):
	OUTQ = RecordingQueue

	def test_ts_leave_the_queue_in_increasing_order(self):
		# CMDs from the main thread and TACKs from the receiver thread at the same time
		M = 150
		lq = self.tom.lq
		realStamp, rng = lq.stamp, random.Random(1)

		def slowStamp():
			# Widens the window if stamp() were called outside the lock that guards the put
			ts = realStamp()
			time.sleep(rng.uniform(0, 0.0005))
			return ts

		lq.stamp = slowStamp

		def sendCmds():
			for _ in range(M):
				self.tom.multicast(DEP_A)

		def receiveCmds():
			for seq in range(M):
				self.receive(1, seq, {"t": "CMD", "ts": seq + 1, "k": seq, "cmd": JUROS_A})

		threads = [threading.Thread(target=f, daemon=True) for f in (sendCmds, receiveCmds)]
		for t in threads:
			t.start()
		for t in threads:
			t.join(WAIT * 4)
		self.assertTrue(wait_sent(self.tom))
		taken = self.tom.outq.taken
		self.assertEqual(len(taken), 2 * M)   # M CMDs + M TACKs
		self.assertEqual(taken, sorted(set(taken)), 'ts out of order in the output queue')


# ---------------------------------------------------------------------------------------------
# Three instances on an in-memory network: random delay per message, FIFO per channel
# ---------------------------------------------------------------------------------------------

MAX_DELAY = 0.004   # seconds


class FakeSocket:
	def __init__(self, net, ip):
		self.net = net
		self.ip = ip

	def sendto(self, data, addr):
		self.net.put(self.ip, addr[0], data)


class FakeNet(threading.Thread):
	# Every packet gets a random delay, but never overtakes an earlier packet of the same channel
	# (src, dst). A packet of a round the destination has not entered yet waits at the head of its
	# channel (the real FIFO layer leaves it unacknowledged and retransmits it until then)

	def __init__(self, seed):
		threading.Thread.__init__(self, daemon=True)
		self.rng = random.Random(seed)
		self.lock = threading.Lock()
		self.channels = {}   # (src, dst) -> deque of (due time, packet)
		self.handlers = {}   # ip -> (MsgHandler, ReliableFifoMulticast)
		self.stop = threading.Event()

	def put(self, src, dst, data):
		with self.lock:
			ch = self.channels.setdefault((src, dst), deque())
			due = time.monotonic() + self.rng.uniform(0, MAX_DELAY)
			if ch and ch[-1][0] > due:
				due = ch[-1][0]
			ch.append((due, data))

	def ready(self, dst, data):
		msg = transport.decode(data)
		if msg[0] == 'ACK':
			return msg
		rnd = self.handlers[dst][1].currentRound
		return msg if rnd is not None and msg[1] <= rnd.number else None

	def run(self):
		while not self.stop.is_set():
			now = time.monotonic()
			best = None
			with self.lock:
				for ((src, dst), ch) in self.channels.items():
					if ch and ch[0][0] <= now and (best is None or ch[0][0] < best[0]):
						msg = self.ready(dst, ch[0][1])
						if msg is not None:
							best = (ch[0][0], src, dst, ch, msg)
				if best is not None:
					best[3].popleft()
			if best is None:
				time.sleep(0.0005)
				continue
			(_, src, dst, _, msg) = best
			handler = self.handlers[dst][0]
			if msg[0] == 'ACK':
				handler.handleAck(msg, (src, PEER_UDP_PORT))
			else:
				handler.handleMessage(msg, (src, PEER_UDP_PORT))


def commands(peer, rnd, n):
	# Not commutative: deposits and interest on the same account
	return [DEP_A if (peer + rnd + i) % 2 == 0 else {"op": "JUROS", "conta": "A", "bp": 100 * (peer + 1)}
			for i in range(n)]


def run_group(seed, rounds=2, n_cmds=5):
	net = FakeNet(seed)
	results = {}   # (peer, round) -> dict
	toms = []
	for (i, ip) in PEERS3:
		appDelivered = []   # (round of the FIFO layer, sender, k, cmd)

		def onDeliver(s, k, c, appDelivered=appDelivered, holder=toms, i=i):
			appDelivered.append((holder[i].currentRound.number, s, k, c))

		tom, handler = make_tom(3, onDeliver, FakeSocket(net, ip))
		toms.append(tom)
		net.handlers[ip] = (handler, tom.inner)
		tom.appDelivered = appDelivered
	rngs = [random.Random('%s-%d' % (seed, i)) for i in range(3)]

	def peerMain(i):
		tom = toms[i]
		for rnd in range(1, rounds + 1):
			tom.start_round(rnd, i, PEERS3)
			ok = tom.wait_all_ready(WAIT)
			for cmd in commands(i, rnd, n_cmds):
				time.sleep(rngs[i].uniform(0, 0.003))
				tom.multicast(cmd)
			tom.end_round()
			ok = tom.wait_complete(WAIT) and ok
			ok = tom.wait_acked(WAIT) and ok
			results[(i, rnd)] = {'ok': ok, 'log': tom.delivered_log(), 'stats': tom.stats(),
								 'app': [d for d in tom.appDelivered if d[0] == rnd],
								 'app_other': [d for d in tom.appDelivered if d[0] != rnd]}
			del tom.appDelivered[:]

	net.start()
	threads = [threading.Thread(target=peerMain, args=(i,), daemon=True) for i in range(3)]
	for t in threads:
		t.start()
	for t in threads:
		t.join(WAIT * 4)
	net.stop.set()
	return results


class TestThreePeers(unittest.TestCase):

	def test_same_total_order_in_every_replica(self):
		N_CMDS = 5
		for seed in range(5):
			out = io.StringIO()
			with contextlib.redirect_stdout(out):
				results = run_group(seed, rounds=2, n_cmds=N_CMDS)
			with self.subTest(seed=seed):
				expected = sorted((s, k) for s in range(3) for k in range(N_CMDS))
				for rnd in (1, 2):
					logs = [results[(i, rnd)]['log'] for i in range(3)]
					for i in range(3):
						r = results[(i, rnd)]
						self.assertTrue(r['ok'], 'peer %d round %d timed out' % (i, rnd))
						self.assertEqual(sorted(r['log']), expected)   # complete, no duplicate
						self.assertEqual(r['log'], logs[0])            # same total order
						# The application got exactly the log, in the same order, in the same round
						self.assertEqual([(s, k) for (_, s, k, _) in r['app']], r['log'])
						self.assertEqual(r['app_other'], [])
						# FIFO per sender is kept
						for s in range(3):
							self.assertEqual([k for (x, k) in r['log'] if x == s], list(range(N_CMDS)))
						# 1 TACK per CMD of the 2 other peers; READY + (CMD + TACK + TEND) + END to 3 peers
						st = r['stats']
						self.assertEqual(st['tacks_sent'], 2 * N_CMDS)
						self.assertEqual(st['data_sent'], 3 * (1 + N_CMDS + 2 * N_CMDS + 1 + 1))
					# Non-commutative commands applied in the same order: same balances everywhere
					hashes = set()
					for i in range(3):
						bank = Bank()
						for (_, _, _, cmd) in results[(i, rnd)]['app']:
							bank.apply(cmd)
						hashes.add(bank.state_hash())
					self.assertEqual(len(hashes), 1)
				self.assertNotIn('ERROR', out.getvalue())


if __name__ == '__main__':
	unittest.main()
