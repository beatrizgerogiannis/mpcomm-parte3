import io
import os
import sys
import unittest
from contextlib import redirect_stdout

# Allow importing comparisonServer.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from comparisonServer import cost_summary, print_cost


def with_stats(ordering, cmds, data, acks, retr, lat):
	return {
		'peer': 0,
		'stats': {
			'ordering': ordering,
			'cmds_sent': cmds,
			'data_sent': data,
			'acks_sent': acks,
			'retransmissions': retr,
			'lat_ms': list(lat),
		},
	}


class TestCostSummary(unittest.TestCase):

	def test_sums_datagrams_and_prints_the_fixed_line(self):
		# Three peers, 20 commands each. 180+180+4 per peer is 1092 datagrams.
		# 20 latencies: index ceil(0.50*20)-1 = 9 is 85, ceil(0.95*20)-1 = 18 is 210, max is 340.
		lat = [85] * 10 + [210] * 9 + [340]
		reports = [
			with_stats('total', 20, 180, 180, 4, lat[:7]),
			with_stats('total', 20, 180, 180, 4, lat[7:14]),
			with_stats('total', 20, 180, 180, 4, lat[14:]),
		]
		out = cost_summary(reports)
		self.assertEqual(out['ordering'], 'total')
		self.assertEqual(out['cmds'], 60)
		self.assertEqual(out['datagrams'], 1092)
		self.assertEqual(out['per_cmd'], 1092 / 60)
		self.assertEqual(out['p50'], 85)
		self.assertEqual(out['p95'], 210)
		self.assertEqual(out['max'], 340)
		text = self.printed(reports)
		self.assertIn(
			'Metric 4 (cost): ordering=total cmds=60 datagrams=1092 per_cmd=18.20 '
			'lat_p50_ms=85 lat_p95_ms=210 lat_max_ms=340',
			text,
		)
		self.assertNotIn('ERROR', text)
		self.assertNotIn('WARNING', text)

	def test_percentiles_use_nearest_rank_over_every_peer(self):
		# Sorted L = [10, 20, 85, 97, 120]. n=5: p50 index 2, p95 index 4.
		reports = [
			with_stats('fifo', 3, 10, 10, 1, [85, 120, 97]),
			with_stats('fifo', 2, 8, 8, 0, [10, 20]),
		]
		out = cost_summary(reports)
		self.assertEqual(out['cmds'], 5)
		self.assertEqual(out['datagrams'], 10 + 10 + 1 + 8 + 8 + 0)
		self.assertEqual(out['p50'], 85)
		self.assertEqual(out['p95'], 120)
		self.assertEqual(out['max'], 120)
		self.assertEqual('%.2f' % out['per_cmd'], '%.2f' % (37 / 5))

	def test_half_even_two_decimals(self):
		# 1/8 = 0.125. Python "%.2f" rounds half to even, so 0.12.
		out = cost_summary([with_stats('fifo', 8, 1, 0, 0, [4])])
		self.assertEqual('%.2f' % out['per_cmd'], '0.12')

	def test_empty_latency_list_is_zero(self):
		reports = [
			with_stats('total', 2, 4, 4, 0, []),
			with_stats('total', 2, 4, 4, 1, []),
		]
		out = cost_summary(reports)
		self.assertEqual(out['cmds'], 4)
		self.assertEqual(out['datagrams'], 17)
		self.assertEqual(out['p50'], 0)
		self.assertEqual(out['p95'], 0)
		self.assertEqual(out['max'], 0)
		text = self.printed(reports)
		self.assertIn('lat_p50_ms=0 lat_p95_ms=0 lat_max_ms=0', text)
		self.assertNotIn('ERROR', text)
		self.assertNotIn('WARNING', text)

	def test_zero_commands_does_not_divide_by_zero(self):
		out = cost_summary([with_stats('fifo', 0, 6, 6, 0, [])])
		self.assertEqual(out['cmds'], 0)
		self.assertEqual(out['datagrams'], 12)
		self.assertEqual(out['per_cmd'], 0.0)
		self.assertEqual(out['p50'], 0)
		text = self.printed([with_stats('fifo', 0, 6, 6, 0, [])])
		self.assertIn('per_cmd=0.00', text)

	def test_mixed_ordering(self):
		reports = [
			with_stats('fifo', 1, 1, 1, 0, [5]),
			with_stats('total', 1, 1, 1, 0, [9]),
		]
		self.assertEqual(cost_summary(reports)['ordering'], 'mixed')
		self.assertIn('ordering=mixed', self.printed(reports))

	def test_missing_stats_prints_na(self):
		full = with_stats('total', 20, 180, 180, 4, [85, 120, 97])
		bare = {'peer': 1, 'log': [], 'results': [], 'balances': {}, 'hash': 'x'}
		for reports in ([bare], [full, bare], [bare, full], []):
			self.assertIsNone(cost_summary(reports))
			text = self.printed(reports)
			self.assertIn('Metric 4 (cost): n/a (no stats in reports)', text)
			self.assertNotIn('ERROR', text)
			self.assertNotIn('WARNING', text)

	def test_partial_stats_is_na(self):
		partial = {'stats': {'ordering': 'total', 'cmds_sent': 1, 'data_sent': 1,
			'acks_sent': 1, 'retransmissions': 0}}
		self.assertIsNone(cost_summary([partial]))
		text = self.printed([partial])
		self.assertIn('Metric 4 (cost): n/a (no stats in reports)', text)
		self.assertNotIn('ERROR', text)
		self.assertNotIn('WARNING', text)

	def test_summary_does_not_reorder_the_report(self):
		lat = [120, 85, 97]
		report = with_stats('total', 3, 1, 1, 0, lat)
		cost_summary([report])
		self.assertEqual(report['stats']['lat_ms'], [120, 85, 97])

	def printed(self, reports):
		buf = io.StringIO()
		with redirect_stdout(buf):
			print_cost(reports)
		return buf.getvalue()


if __name__ == '__main__':
	unittest.main()
