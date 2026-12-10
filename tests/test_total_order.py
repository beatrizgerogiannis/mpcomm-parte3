import os
import random
import sys
import unittest
from collections import deque

# Allow importing total_order.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from total_order import LamportQueue
from bank import Bank

DEP_A = {"op": "DEPOSITAR", "conta": "A", "valor": 10000}
JUROS_A = {"op": "JUROS", "conta": "A", "bp": 100}


def acked_by_all(q, sender, ts, n):
	# TACK from every peer except the sender (whose CMD is its own acknowledgement)
	for acker in range(n):
		if acker != sender:
			q.on_tack(acker, sender, ts)


class Proc:
	# One peer of the simulations: a LamportQueue plus the C5 messages it sends. The caller moves
	# the returned messages through FIFO channels and calls receive() at the destination.

	def __init__(self, n, my_id):
		self.id = my_id
		self.q = LamportQueue(n, my_id)
		self.sent = 0
		self.delivered = []   # (sender, k, cmd) in delivery order

	def send_cmd(self, cmd):
		msg = {"t": "CMD", "ts": self.q.stamp(), "k": self.sent, "cmd": cmd}
		self.sent += 1
		return msg

	def send_tend(self):
		return {"t": "TEND", "ts": self.q.stamp(), "n": self.sent}

	def receive(self, src, msg):
		# Processes msg from src; returns the messages to multicast in response (TACKs)
		out = []
		self.q.observe(msg["ts"])
		if msg["t"] == "CMD":
			if self.q.on_cmd(src, msg["ts"], msg["k"], msg["cmd"]) and src != self.id:
				out.append({"t": "TACK", "ts": self.q.stamp(), "of": [src, msg["ts"]]})
		elif msg["t"] == "TACK":
			self.q.on_tack(src, *msg["of"])
		else:
			self.q.on_tend(src, msg["n"])
		self.delivered.extend(self.q.pop_deliverable())
		return out


class TestLamportClock(unittest.TestCase):

	def test_stamp_and_observe(self):
		q = LamportQueue(3, 0)
		self.assertEqual(q.clock, 0)
		self.assertEqual(q.stamp(), 1)
		self.assertEqual(q.stamp(), 2)
		q.observe(10)                 # max(2, 10) + 1
		self.assertEqual(q.clock, 11)
		q.observe(3)                  # max(11, 3) + 1: an old ts still advances the clock
		self.assertEqual(q.clock, 12)
		self.assertEqual(q.stamp(), 13)


class TestLamportQueue(unittest.TestCase):

	def test_tie_broken_by_sender_id(self):
		q = LamportQueue(3, 2)
		q.on_cmd(1, 4, 0, JUROS_A)    # arrives first, same ts
		q.on_cmd(0, 4, 0, DEP_A)
		acked_by_all(q, 1, 4, 3)
		acked_by_all(q, 0, 4, 3)
		self.assertEqual(q.pop_deliverable(), [(0, 0, DEP_A), (1, 0, JUROS_A)])
		self.assertEqual(q.log, [(0, 0), (1, 0)])

	def test_needs_all_n_acknowledgements(self):
		q = LamportQueue(3, 2)
		self.assertTrue(q.on_cmd(0, 1, 0, DEP_A))   # sender 0 acknowledges implicitly
		q.on_tack(2, 0, 1)
		self.assertEqual(q.pop_deliverable(), [])   # N-1 = 2 acknowledgements
		q.on_tack(1, 0, 1)
		self.assertEqual(q.pop_deliverable(), [(0, 0, DEP_A)])
		self.assertEqual(q.queue, [])

	def test_tack_before_cmd(self):
		q = LamportQueue(3, 2)
		self.assertTrue(q.on_tack(1, 0, 1))
		self.assertTrue(q.on_tack(2, 0, 1))
		self.assertEqual(q.pop_deliverable(), [])   # nothing queued yet
		self.assertTrue(q.on_cmd(0, 1, 0, DEP_A))
		self.assertEqual(q.pop_deliverable(), [(0, 0, DEP_A)])

	def test_head_of_line_blocks_later_complete_cmd(self):
		q = LamportQueue(3, 2)
		q.on_cmd(0, 1, 0, DEP_A)
		q.on_tack(2, 0, 1)                           # missing the TACK from 1
		q.on_cmd(1, 5, 0, JUROS_A)
		acked_by_all(q, 1, 5, 3)                     # complete, but larger ts
		self.assertEqual(q.pop_deliverable(), [])
		q.on_tack(1, 0, 1)
		self.assertEqual(q.pop_deliverable(), [(0, 0, DEP_A), (1, 0, JUROS_A)])

	def test_duplicates_ignored_and_counted(self):
		q = LamportQueue(2, 1)
		self.assertTrue(q.on_cmd(0, 1, 0, DEP_A))
		self.assertFalse(q.on_cmd(0, 1, 0, DEP_A))          # duplicate while queued
		self.assertTrue(q.on_tack(1, 0, 1))
		self.assertFalse(q.on_tack(1, 0, 1))                # duplicate TACK
		self.assertEqual(q.pop_deliverable(), [(0, 0, DEP_A)])
		self.assertFalse(q.on_cmd(0, 1, 0, DEP_A))          # duplicate after delivery: not requeued
		self.assertEqual(q.pop_deliverable(), [])
		self.assertTrue(q.on_tend(0, 1))
		self.assertFalse(q.on_tend(0, 1))                   # duplicate TEND
		self.assertEqual(q.duplicates, 4)
		self.assertEqual(q.log, [(0, 0)])
		self.assertEqual(q.tacks_due(), 1)                  # duplicates do not ask for more TACKs

	def test_tacks_due_counts_only_other_senders(self):
		q = LamportQueue(3, 0)
		self.assertEqual(q.tacks_due(), 0)
		q.on_cmd(0, 1, 0, DEP_A)                             # own CMD: no TACK
		self.assertEqual(q.tacks_due(), 0)
		q.on_cmd(1, 1, 0, JUROS_A)
		q.on_cmd(2, 2, 0, DEP_A)
		q.on_cmd(1, 3, 1, DEP_A)
		self.assertEqual(q.tacks_due(), 3)

	def test_all_tends_and_is_done(self):
		q = LamportQueue(2, 0)
		self.assertFalse(q.all_tends())
		self.assertFalse(q.is_done())
		q.on_cmd(1, 1, 0, DEP_A)
		q.on_tend(1, 1)
		self.assertFalse(q.all_tends())
		q.on_tend(0, 0)
		self.assertTrue(q.all_tends())
		self.assertFalse(q.is_done())                        # CMD of 1 still waiting for my TACK
		q.on_tack(0, 1, 1)
		q.pop_deliverable()
		self.assertTrue(q.is_done())

	def test_is_done_with_no_cmds(self):
		q = LamportQueue(2, 0)
		q.on_tend(0, 0)
		q.on_tend(1, 0)
		self.assertTrue(q.is_done())

	def test_is_done_waits_for_announced_cmds(self):
		# TEND says 1 CMD, but the CMD has not arrived yet: queue empty is not enough
		q = LamportQueue(2, 0)
		q.on_tend(0, 0)
		q.on_tend(1, 1)
		self.assertFalse(q.is_done())

	def test_describe(self):
		q = LamportQueue(3, 2)
		q.on_cmd(0, 1, 0, DEP_A)
		q.on_tack(2, 0, 1)
		q.on_tack(1, 1, 7)                                   # TACK whose CMD has not arrived
		q.on_tend(0, 1)
		text = q.describe()
		self.assertIn('delivered 0/?', text)
		self.assertIn('CMD (sender 0, ts 1, k 0) waiting for TACK from [1]', text)
		self.assertIn('TACK for CMDs not received yet (sender, ts): [(1, 7)]', text)
		self.assertIn('TEND missing from [1, 2]', text)


class TestTanenbaumScenario(unittest.TestCase):
	# Book example: P0 deposits into A and P1 applies interest to A "at the same time" (both ts 1).
	# The replicas receive the two CMDs, and then the TACKs, in opposite orders.

	def test_replicas_deliver_same_sequence(self):
		n = 3
		procs = [Proc(n, i) for i in range(n)]
		dep = procs[0].send_cmd(DEP_A)
		juros = procs[1].send_cmd(JUROS_A)
		self.assertEqual((dep["ts"], juros["ts"]), (1, 1))

		cmd_order = {0: [(0, dep), (1, juros)],     # P0: deposit first
					 1: [(1, juros), (0, dep)],     # P1: interest first
					 2: [(1, juros), (0, dep)]}     # P2: interest first
		tacks = {i: [] for i in range(n)}           # acker -> TACKs, in sending order
		for dst, msgs in cmd_order.items():
			for src, msg in msgs:
				tacks[dst].extend(procs[dst].receive(src, msg))
		for p in procs:
			self.assertEqual(p.delivered, [])       # no one delivers before the TACKs

		tack_order = {0: [0, 1, 2], 1: [1, 0, 2], 2: [2, 1, 0]}   # by acker; FIFO kept per acker
		for dst, ackers in tack_order.items():
			for acker in ackers:
				for msg in tacks[acker]:
					procs[dst].receive(acker, msg)

		expected = [(0, 0, DEP_A), (1, 0, JUROS_A)]  # ts tie: sender 0 first
		balances = []
		for p in procs:
			self.assertEqual(p.delivered, expected)
			self.assertEqual(p.q.log, [(0, 0), (1, 0)])
			bank = Bank()
			for _sender, _k, cmd in p.delivered:
				bank.apply(cmd)
			balances.append(bank.balances())
		self.assertEqual(balances[0]["A"], 111100)   # (100000 + 10000) * 1.01
		self.assertEqual(balances[0], balances[1])
		self.assertEqual(balances[0], balances[2])


def simulate(seed, n=3, per_peer=5):
	# n peers, FIFO channel per pair (src, dst), including src == dst. Each step the network picks
	# at random either a peer that still has something to send (next CMD, then its TEND) or a
	# non-empty channel, whose oldest message is delivered. Returns (procs, CMDs sent as (ts, sender, k)).
	rng = random.Random(seed)
	procs = [Proc(n, i) for i in range(n)]
	channels = {(s, d): deque() for s in range(n) for d in range(n)}
	tend_sent = [False] * n
	sent = []

	def multicast(src, msg):
		for dst in range(n):
			channels[(src, dst)].append(msg)

	while True:
		actions = [('send', i) for i in range(n) if not tend_sent[i]]
		actions += [('deliver', ch) for ch, msgs in channels.items() if msgs]
		if not actions:
			break
		kind, what = rng.choice(actions)
		if kind == 'send':
			p = procs[what]
			if p.sent < per_peer:
				msg = p.send_cmd({"op": "DEPOSITAR", "conta": "A", "valor": 1000 * what + p.sent})
				sent.append((msg["ts"], what, msg["k"]))
			else:
				msg = p.send_tend()
				tend_sent[what] = True
			multicast(what, msg)
		else:
			src, dst = what
			for out in procs[dst].receive(src, channels[what].popleft()):
				multicast(dst, out)
	return procs, sent


class TestRandomSimulation(unittest.TestCase):
	# This test fails if either rule of total_order.py is removed:
	# - tie by sender ID: pushing (ts, arrival order) instead of (ts, sender) in on_cmd
	#   (line "heapq.heappush(self.queue, (ts, sender))") makes CMDs with equal ts leave in
	#   arrival order, which differs between replicas;
	# - N acknowledgements: weakening the check in pop_deliverable
	#   (line "if not self._everyone <= self.acks[key]") to fewer than N delivers a CMD before a
	#   CMD with a smaller ts arrives from the peer that had not acknowledged yet.

	def test_200_seeds_all_replicas_agree(self):
		n, per_peer = 3, 5
		for seed in range(200):
			with self.subTest(seed=seed):
				procs, sent = simulate(seed, n, per_peer)
				expected = [(sender, k) for (_ts, sender, k) in sorted(sent)]
				for p in procs:
					self.assertTrue(p.q.is_done(), p.q.describe())
					self.assertEqual(len(p.q.log), n * per_peer)
					self.assertEqual(p.q.log, expected)               # same order in every replica
					self.assertEqual(p.q.tacks_due(), (n - 1) * per_peer)
					self.assertEqual(p.q.duplicates, 0)


if __name__ == '__main__':
	unittest.main()
