import os
import sys
import unittest
from unittest.mock import MagicMock

# Allow importing multicast.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

import transport
from constMP import PEER_UDP_PORT
from multicast import ReliableFifoMulticast, MsgHandler

# No real network: start() is not called; the send socket is a mock and the receiver thread's
# handleMessage/handleAck are called directly with decoded messages.
PEERS = [(0, '10.0.0.1'), (1, '10.0.0.2')]
CMD0 = {"op": "DEPOSITAR", "conta": "A", "valor": 10000}
CMD1 = {"op": "JUROS", "conta": "A", "bp": 100}
CMD2 = {"op": "SACAR", "conta": "B", "valor": 5000}


def sent(mc):
	# Messages passed to the mock socket: list of (decoded message, destination)
	return [(transport.decode(c.args[0]), c.args[1]) for c in mc.sendSocket.sendto.call_args_list]


class Base(unittest.TestCase):

	def setUp(self):
		self.delivered = []
		self.mc = ReliableFifoMulticast(2, lambda s, k, p: self.delivered.append((s, k, p)))
		self.mc.sendSocket = MagicMock()
		self.handler = MsgHandler(self.mc)
		self.mc.start_round(1, 0, PEERS)

	def receive(self, msg, ip='10.0.0.2'):
		self.handler.handleMessage(transport.decode(transport.encode(msg)), (ip, PEER_UDP_PORT))

	def ack_all(self, source_ip=None):
		# Every peer acknowledges every message sent so far (acker ID = peer that owns dest IP).
		# source_ip, if set, is the UDP packet source (may differ from the registered IP).
		peer_by_ip = {ip: i for (i, ip) in PEERS}
		for (msg, (ip, _)) in sent(self.mc):
			if msg[0] != 'ACK':
				acker = peer_by_ip[ip]
				ack = ('ACK', msg[1], acker, msg[0], msg[2], msg[3] if msg[0] == 'DATA' else -1)
				pkt_ip = source_ip if source_ip is not None else ip
				self.handler.handleAck(ack, (pkt_ip, PEER_UDP_PORT))


class TestSend(Base):

	def test_start_round_sends_ready_to_all_including_myself(self):
		msgs = sent(self.mc)
		self.assertEqual(msgs, [(['READY', 1, 0], ('10.0.0.1', PEER_UDP_PORT)),
		                        (['READY', 1, 0], ('10.0.0.2', PEER_UDP_PORT))])

	def test_multicast_returns_consecutive_seqs_and_end_carries_total(self):
		self.assertEqual([self.mc.multicast(CMD0), self.mc.multicast(CMD1)], [0, 1])
		self.mc.end_round()
		msgs = [m for (m, _) in sent(self.mc)]
		self.assertIn(['DATA', 1, 0, 0, CMD0], msgs)
		self.assertIn(['DATA', 1, 0, 1, CMD1], msgs)
		self.assertEqual(msgs[-2:], [['END', 1, 0, 2], ['END', 1, 0, 2]])

	def test_wait_acked(self):
		self.mc.multicast(CMD0)
		self.assertFalse(self.mc.wait_acked(0.01))
		self.ack_all()
		self.assertTrue(self.mc.wait_acked(0.01))

	def test_ack_matched_by_acker_id_not_packet_source_ip(self):
		# AWS-like: ACK packet source is a public IP; pending key used the registered private IP.
		self.mc.multicast(CMD0)
		self.assertFalse(self.mc.wait_acked(0.01))
		self.ack_all(source_ip='203.0.113.50')
		self.assertTrue(self.mc.wait_acked(0.01))

	def test_ack_sent_to_registered_sender_ip_not_packet_source(self):
		# Message arrives from a public source IP; ACK must go to peerAddrs[sender].
		self.receive(('DATA', 1, 1, 0, CMD0), ip='198.51.100.9')
		acks = [(m, d) for (m, d) in sent(self.mc) if m[0] == 'ACK']
		self.assertEqual(acks, [(['ACK', 1, 0, 'DATA', 1, 0], ('10.0.0.2', PEER_UDP_PORT))])

	def test_new_round_resets_seq(self):
		self.mc.multicast(CMD0)
		self.mc.start_round(2, 0, PEERS)
		self.assertEqual(self.mc.multicast(CMD0), 0)
		self.assertEqual(self.mc.delivered_log(), [])

	def test_methods_before_start_round(self):
		mc = ReliableFifoMulticast(2, lambda s, k, p: None)
		with self.assertRaises(RuntimeError):
			mc.multicast({})


class TestCost(Base):
	# C6 counters: data_sent (READY/DATA/END, 1st transmission, myself included) and acks_sent

	def test_data_sent_counts_first_transmissions_to_every_peer(self):
		self.assertEqual(self.mc.stats()['data_sent'], 2)   # READY to the 2 peers
		self.mc.multicast(CMD0)
		self.mc.multicast(CMD1)
		self.mc.end_round()
		st = self.mc.stats()
		self.assertEqual((st['data_sent'], st['acks_sent'], st['retransmissions']), (2 + 4 + 2, 0, 0))

	def test_acks_sent_includes_duplicates(self):
		self.receive(('READY', 1, 1))
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.receive(('DATA', 1, 1, 0, CMD0))   # duplicate: ACKed again
		self.receive(('END', 1, 1, 1))
		self.assertEqual(self.mc.stats()['acks_sent'], 4)
		self.assertEqual(self.mc.stats()['data_sent'], 2)   # ACKs are not data

	def test_ack_of_past_round_counted_in_current_round_future_not_counted(self):
		self.mc.start_round(2, 0, PEERS)
		self.receive(('DATA', 1, 1, 0, CMD0))   # past round: ACKed
		self.receive(('DATA', 3, 1, 0, CMD0))   # future round: no ACK
		st = self.mc.stats()
		self.assertEqual((st['acks_sent'], st['data_sent']), (1, 2))

	def test_new_round_zeroes_counters(self):
		self.mc.multicast(CMD0)
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.mc.start_round(2, 0, PEERS)
		st = self.mc.stats()
		self.assertEqual((st['data_sent'], st['acks_sent']), (2, 0))


class TestDeliver(Base):

	def test_holdback_delivers_payloads_in_fifo_order(self):
		self.receive(('DATA', 1, 1, 1, CMD1))
		self.assertEqual(self.delivered, [])
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.assertEqual(self.delivered, [(1, 0, CMD0), (1, 1, CMD1)])
		self.assertEqual(self.mc.delivered_log(), [(1, 0), (1, 1)])
		st = self.mc.stats()
		self.assertEqual((st['gaps'], st['held_back'], st['duplicates']), (1, 1, 0))

	def test_duplicate_not_delivered_again(self):
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.receive(('DATA', 1, 1, 0, CMD2))
		self.assertEqual(self.delivered, [(1, 0, CMD0)])
		self.assertEqual(self.mc.stats()['duplicates'], 1)

	def test_every_message_is_acked_by_my_id(self):
		self.receive(('DATA', 1, 1, 0, CMD0))
		acks = [(m, d) for (m, d) in sent(self.mc) if m[0] == 'ACK']
		self.assertEqual(acks, [(['ACK', 1, 0, 'DATA', 1, 0], ('10.0.0.2', PEER_UDP_PORT))])

	def test_future_round_not_acked_nor_delivered(self):
		self.receive(('DATA', 2, 1, 0, CMD0))
		self.assertEqual(self.delivered, [])
		self.assertFalse([m for (m, _) in sent(self.mc) if m[0] == 'ACK'])

	def test_on_deliver_may_read_the_log(self):
		# The callback runs holding the round lock, which is reentrant
		seen = []
		self.mc.on_deliver = lambda s, k, p: seen.append(self.mc.delivered_log())
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.assertEqual(seen, [[(1, 0)]])

	def test_round_completes_after_all_ready_data_and_end(self):
		for p in (0, 1):
			self.receive(('READY', 1, p))
		self.assertTrue(self.mc.wait_all_ready(0))
		self.receive(('DATA', 1, 1, 0, CMD0))
		self.receive(('END', 1, 1, 1))
		self.assertFalse(self.mc.wait_complete(0))
		self.assertIn('missing END from [0]', self.mc.describe_missing())
		self.receive(('END', 1, 0, 0), ip='10.0.0.1')
		self.assertTrue(self.mc.wait_complete(0))


if __name__ == '__main__':
	unittest.main()
