import json
import os
import sys
import unittest
from types import SimpleNamespace
from unittest import mock

# Allow importing peerCommunicatorUDP.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

# Importing the peer binds no port and starts no thread (startup is in main())
import peerCommunicatorUDP as peer
from peerCommunicatorUDP import build_report, format_reais
from bank import Bank, ACCOUNTS, INITIAL_BALANCE, OK, RECUSADO


def dep(conta, valor):
	return {"op": "DEPOSITAR", "conta": conta, "valor": valor}


class TestBuildReport(unittest.TestCase):

	def setUp(self):
		# Same order of deliveries as a replica would see them: (sender, seq, cmd)
		self.bank = Bank()
		deliveries = [(0, 0, dep("A", 10000)),
					  (2, 0, {"op": "SACAR", "conta": "B", "valor": 500000}),
					  (1, 0, {"op": "JUROS", "conta": "A", "bp": 100})]
		self.log = []
		self.results = []
		for (s, k, cmd) in deliveries:
			self.log.append((s, k))
			self.results.append((s, k, self.bank.apply(cmd)))
		self.report = build_report(3, self.log, self.results, self.bank)

	def test_fields(self):
		self.assertEqual(set(self.report), {"peer", "log", "results", "balances", "hash"})
		self.assertEqual(self.report["peer"], 3)
		self.assertEqual(self.report["log"], [[0, 0], [2, 0], [1, 0]])
		self.assertEqual(self.report["results"], [[0, 0, OK], [2, 0, RECUSADO], [1, 0, OK]])

	def test_balances_are_strings(self):
		balances = self.report["balances"]
		self.assertEqual(set(balances), set(ACCOUNTS))
		for value in balances.values():
			self.assertIsInstance(value, str)
		# (100000 + 10000) + 1% = 111100; B unchanged (withdrawal refused)
		self.assertEqual(balances, {"A": "111100", "B": "100000"})
		self.assertEqual({c: int(v) for c, v in balances.items()}, self.bank.balances())

	def test_hash_matches_bank(self):
		self.assertEqual(self.report["hash"], self.bank.state_hash())

	def test_json_serializable(self):
		self.assertEqual(json.loads(json.dumps(self.report)), self.report)

	def test_same_commands_other_order_other_hash(self):
		# JUROS before DEPOSITAR: another final state, so another hash
		other = Bank()
		other.apply({"op": "JUROS", "conta": "A", "bp": 100})
		other.apply(dep("A", 10000))
		report = build_report(4, [], [], other)
		self.assertEqual(report["balances"]["A"], "111000")
		self.assertNotEqual(report["hash"], self.report["hash"])

	def test_without_stats_is_the_part2_report(self):
		# stats=None (or omitted): exactly the same report as before C6
		self.assertEqual(build_report(3, self.log, self.results, self.bank, None), self.report)
		self.assertNotIn("stats", self.report)

	def test_with_stats(self):
		stats = {"ordering": "fifo", "cmds_sent": 5, "data_sent": 21, "acks_sent": 21,
				 "retransmissions": 0, "lat_ms": [3, 7, 2, 5, 4]}
		report = build_report(3, self.log, self.results, self.bank, stats)
		self.assertEqual(report["stats"], stats)
		# The other fields do not change
		self.assertEqual({k: v for k, v in report.items() if k != "stats"}, self.report)
		self.assertEqual(json.loads(json.dumps(report)), report)

	def test_report_is_a_copy(self):
		# Later deliveries must not change a report already built
		self.bank.apply(dep("B", 1))
		self.results.append((0, 1, OK))
		self.assertEqual(self.report["balances"]["B"], "100000")
		self.assertEqual(len(self.report["results"]), 3)


class FakeMulticast:
	# Only what onDeliver reads: the round the delivery layer is delivering (and my ID in it)
	def __init__(self, number, myself=None):
		self.currentRound = None if number is None else SimpleNamespace(number=number, myself=myself)


class TestRoundGuard(unittest.TestCase):
	# onDeliver applies only deliveries of the replica's round (the replica is reset before
	# start_round, while the delivery layer may still deliver the previous round)

	def setUp(self):
		self.realMcast = peer.mcast
		peer.reset_replica(2)

	def tearDown(self):
		peer.mcast = self.realMcast
		peer.reset_replica(None)

	def deliver(self, deliveringRound, sender, seq, cmd):
		peer.mcast = FakeMulticast(deliveringRound)
		peer.onDeliver(sender, seq, cmd)

	def test_same_round_is_applied(self):
		self.deliver(2, 0, 0, dep("A", 10000))
		self.assertEqual(peer.results, [(0, 0, OK)])
		self.assertEqual(peer.bank.balances()["A"], INITIAL_BALANCE + 10000)

	def test_previous_round_is_ignored(self):
		# Late delivery of round 1 after reset_replica(2) and before start_round(2)
		self.deliver(1, 3, 5, dep("A", 10000))
		self.assertEqual(peer.results, [])
		self.assertEqual(peer.bank.balances(), {c: INITIAL_BALANCE for c in ACCOUNTS})

	def test_no_round_is_ignored(self):
		self.deliver(None, 0, 0, dep("A", 10000))
		self.assertEqual(peer.results, [])

	def test_reset_clears_the_previous_round(self):
		self.deliver(2, 0, 0, dep("B", 500))
		peer.reset_replica(3)
		self.assertEqual(peer.results, [])
		self.assertEqual(peer.bank.balances(), {c: INITIAL_BALANCE for c in ACCOUNTS})
		self.assertEqual(peer.replicaRound, 3)

	def test_report_has_only_the_round_deliveries(self):
		self.deliver(2, 0, 0, dep("A", 10000))
		self.deliver(1, 1, 7, {"op": "JUROS", "conta": "A", "bp": 500})
		self.deliver(2, 1, 0, {"op": "JUROS", "conta": "A", "bp": 100})
		report = peer.current_report(4)
		self.assertEqual(report["peer"], 4)
		self.assertEqual(report["log"], [[0, 0], [1, 0]])
		self.assertEqual(report["results"], [[0, 0, OK], [1, 0, OK]])
		self.assertEqual(report["balances"]["A"], "111100")


class TestLatency(unittest.TestCase):
	# lat_ms (C6): ms between mcast.multicast() and the delivery of my own command to my replica

	def setUp(self):
		self.realMcast = peer.mcast
		peer.mcast = FakeMulticast(2, myself=1)
		peer.reset_replica(2)

	def tearDown(self):
		peer.mcast = self.realMcast
		peer.reset_replica(None)

	def deliver_at(self, t, sender, seq, cmd=None):
		with mock.patch.object(peer.time, "monotonic", return_value=t):
			peer.onDeliver(sender, seq, cmd or dep("A", 100))

	def test_send_then_deliver(self):
		# Times exact in binary (10.125 - 10.0 = 0.125 s), so int() does not truncate 125 to 124
		peer.record_send(0, 10.0)
		self.deliver_at(10.125, 1, 0)
		self.assertEqual(peer.latencies, [125])

	def test_deliver_before_multicast_returns(self):
		# The copy to myself may be delivered before mcast.multicast() returns the seq
		self.deliver_at(10.0625, 1, 0)
		self.assertEqual(peer.latencies, [])
		peer.record_send(0, 10.0)
		self.assertEqual(peer.latencies, [62])

	def test_only_my_commands(self):
		peer.record_send(0, 10.0)
		self.deliver_at(10.010, 0, 0)   # seq 0 of another sender
		self.deliver_at(10.020, 2, 0)
		self.assertEqual(peer.latencies, [])
		self.deliver_at(10.25, 1, 0)
		self.assertEqual(peer.latencies, [250])

	def test_other_round_not_measured(self):
		peer.record_send(0, 10.0)
		peer.mcast = FakeMulticast(1, myself=1)   # late delivery of the previous round
		self.deliver_at(10.050, 1, 0)
		self.assertEqual(peer.latencies, [])

	def test_reset_clears(self):
		peer.record_send(0, 10.0)
		self.deliver_at(10.010, 1, 0)
		peer.record_send(1, 11.0)
		peer.reset_replica(3)
		self.assertEqual((peer.latencies, peer.sendTimes, peer.deliverTimes), ([], {}, {}))

	def test_round_stats(self):
		peer.record_send(0, 10.0)
		self.deliver_at(10.5, 1, 0)
		mcastStats = {"retransmissions": 4, "data_sent": 21, "acks_sent": 23, "duplicates": 2,
					  "gaps": 0, "held_back": 0}
		stats = peer.round_stats(5, mcastStats)
		self.assertEqual(stats, {"ordering": "fifo", "cmds_sent": 5, "data_sent": 21,
								 "acks_sent": 23, "retransmissions": 4, "lat_ms": [500]})
		for (k, v) in stats.items():
			if k != "ordering":
				for x in (v if isinstance(v, list) else [v]):
					self.assertIsInstance(x, int)


class TestSendLog(unittest.TestCase):

	def test_sends_the_c2_report_as_dict(self):
		bank = Bank()
		results = [(0, 0, bank.apply(dep("A", 10000)))]
		report = build_report(1, [(0, 0)], results, bank)
		proxy = mock.Mock()
		with mock.patch.object(peer, "comparisonProxy", return_value=proxy):
			peer.sendLog(report)
		proxy.submitLog.assert_called_once_with(report)
		sent = proxy.submitLog.call_args[0][0]
		self.assertIsInstance(sent, dict)
		self.assertEqual(set(sent), {"peer", "log", "results", "balances", "hash"})


class TestFormatReais(unittest.TestCase):

	def test_values(self):
		self.assertEqual(format_reais(102010), "1.020,10")
		self.assertEqual(format_reais(100000), "1.000,00")
		self.assertEqual(format_reais(5), "0,05")
		self.assertEqual(format_reais(99999), "999,99")
		self.assertEqual(format_reais(123456789), "1.234.567,89")
		self.assertEqual(format_reais(-150), "-1,50")


if __name__ == '__main__':
	unittest.main()
