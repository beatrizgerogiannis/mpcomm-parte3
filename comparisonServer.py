from xmlrpc.server import SimpleXMLRPCServer
import xmlrpc.client
from constMP import *
import time
import sys
import os

# Automatic mode (e.g., Docker Compose): AUTO_ROUNDS="20" or "20,50" replaces input().
# Unset or empty means interactive mode, as in the original.
autoRounds = None
if os.environ.get('AUTO_ROUNDS', '').strip():
	autoRounds = [int(x) for x in os.environ['AUTO_ROUNDS'].split(',')]
	if any(n <= 0 for n in autoRounds):
		sys.exit('ERROR: AUTO_ROUNDS must contain only positive integers (e.g., "20" or "20,50")')

class ReusableSimpleXMLRPCServer(SimpleXMLRPCServer):
	# The port can be bound again right after a restart, as with the old socket.
	allow_reuse_address = True

def groupManagerProxy():
	return xmlrpc.client.ServerProxy(
		'http://%s:%s' % (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT),
		allow_none=True)

def peerProxy(peer):
	return xmlrpc.client.ServerProxy(
		'http://%s:%s' % (peer, PEER_TCP_PORT),
		allow_none=True)

def restore_log(log):
	# XML-RPC has no tuples: each (sender, seq) arrives as a list.
	return [tuple(msg) for msg in log]

class ComparisonService:
	def __init__(self):
		self.logs = []
		self.reports = []

	def submitLog(self, log):
		# C2 report (dict) or the legacy list of (sender, seq). Metrics 1 and 2 always
		# see the (sender, seq) list; the report itself is kept for Metric 3.
		if isinstance(log, dict):
			self.logs.append(restore_log(log['log']))
			self.reports.append(log)
		else:
			self.logs.append(restore_log(log))
		print('Received log from peer')
		return True

def mainLoop():
	cont = 1
	while 1:
		nMsgs = promptUser()
		peerList = groupManagerProxy().list()
		print("List of Peers: ", peerList)
		startPeers(peerList,nMsgs)
		if nMsgs != 0:
			print('Now, wait for the message logs from the communicating peers...')
			waitForLogsAndCompare(nMsgs)
		else:
			print('Stopping.')
			server.server_close()

			# Tell group manager to stop
			try:
				groupManagerProxy().stop()
			except (OSError, xmlrpc.client.Error) as e:
				print('Group manager stop: ', e)
			break

def promptUser():
	if autoRounds is None:
		nMsgs = int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))
		return nMsgs
	if not autoRounds:
		# Last round done: exit without telling peers/group manager to stop
		print('AUTO_ROUNDS: all rounds done. Exiting.')
		sys.exit(0)
	nMsgs = autoRounds.pop(0)
	print('AUTO_ROUNDS: next round with ' + str(nMsgs) + ' messages per peer')
	waitForPeers()
	return nMsgs

def waitForPeers(timeout=60):
	# Poll the group manager until N peers are registered
	deadline = time.time() + timeout
	peerList = []
	while True:
		try:
			peerList = groupManagerProxy().list()
		except (OSError, xmlrpc.client.Error) as e:
			print('Group manager not available: ', e)
		if len(peerList) >= N:
			return
		if time.time() >= deadline:
			sys.exit('ERROR: timeout (' + str(timeout) + ' s) waiting for ' + str(N) +
				' peers to register; group manager has ' + str(len(peerList)))
		time.sleep(0.5)

def startPeers(peerList,nMsgs):
	# Tell each peer its id and how many messages to send.
	peerNumber = 0
	for peer in peerList:
		print(peerProxy(peer).start(peerNumber, nMsgs))
		peerNumber = peerNumber + 1

def waitForLogsAndCompare(N_MSGS):
	# One submitLog call per peer. The listening socket is already open, so a
	# peer that finishes during startPeers queues until handle_request runs.
	comparisonService.logs = []
	comparisonService.reports = []
	while len(comparisonService.logs) < N:
		server.handle_request()
	msgs = comparisonService.logs

	# Check log sizes: each peer should have received N_MSGS messages from each of the N peers
	expected = N * N_MSGS
	for i in range(len(msgs)):
		print('Log ' + str(i) + ': ' + str(len(msgs[i])) + ' messages (expected ' + str(expected) + ')')
		if len(msgs[i]) != expected:
			print('WARNING: log ' + str(i) + ' has ' + str(len(msgs[i])) + ' messages, expected ' + str(expected))

	# --- Metric 1: FIFO and absence of loss per sender (Issue #6) ---
	fifo_results = check_fifo_and_completeness(msgs, N_MSGS, N)
	print('\n=== Metric 1: FIFO and Completeness Check (Per-Sender Order) ===')
	all_ok = True
	for i, peer_result in enumerate(fifo_results):
		status = 'OK' if peer_result['ok'] else 'FAIL'
		print('  Peer log ' + str(i) + ': ' + status)
		for problem in peer_result['problems']:
			print('    - ' + problem)
		if not peer_result['ok']:
			all_ok = False
	if all_ok:
		print('  All peers delivered every message (0..' + str(N_MSGS-1) + ') without loss, duplicates, or FIFO violations.')
	else:
		print('  WARNING: Some peers failed FIFO or completeness check!')

	# --- Metric 2: Total order (Original metric, kept for comparison) ---
	unordered = count_unordered_rounds(msgs)
	print('\n=== Metric 2: Total Order Check (Global Interleaving) ===')
	print('  Found ' + str(unordered) + ' unordered message rounds')
	print('  (Demonstration: FIFO order != Total order. Messages from different senders')
	print('   may be delivered in different orders across peers without violating FIFO.)\n')

	# Legacy rounds send only the (sender, seq) list. Metric 3 runs when every peer
	# of this round sent a C2 report, so Metrics 1 and 2 stay as they are otherwise.
	if comparisonService.reports and len(comparisonService.reports) == len(msgs):
		print_replica_consistency(comparisonService.reports)
	# Every round, after Metric 3. Reports without stats stay valid for Metrics 1–3.
	print_cost(comparisonService.reports)

def check_fifo_and_completeness(logs, n_msgs, n_peers=None):
	"""
	For every peer log, verify that for each sender:
	  - Delivered messages are exactly 0..n_msgs-1
	  - Without gaps / losses (all expected seq numbers present)
	  - Without duplicates
	  - In FIFO order per sender (strictly ascending order of sequence numbers)

	Returns a list (one entry per log) of dicts:
	  {'ok': bool, 'problems': [str]}
	"""
	if n_peers is None:
		n_peers = N

	results = []
	for log_idx, log in enumerate(logs):
		problems = []
		# Group messages by sender
		messages_by_sender = {s: [] for s in range(n_peers)}
		for entry in log:
			sender, seq = entry[0], entry[1]
			if sender not in messages_by_sender:
				messages_by_sender[sender] = []
			messages_by_sender[sender].append(seq)

		for sender in range(n_peers):
			seqs = messages_by_sender.get(sender, [])

			# Check duplicates
			seen = set()
			duplicates = []
			for seq in seqs:
				if seq in seen and seq not in duplicates:
					duplicates.append(seq)
				seen.add(seq)
			if duplicates:
				problems.append(
					'duplicate messages from sender ' + str(sender) + ': seqs ' + str(duplicates))

			# Check FIFO order (strictly ascending per sender)
			last_seq = -1
			order_violations = []
			for seq in seqs:
				if last_seq != -1 and seq <= last_seq:
					order_violations.append((last_seq, seq))
				last_seq = seq
			if order_violations:
				problems.append(
					'FIFO violations from sender ' + str(sender) + ' (earlier, later): ' + str(order_violations))

			# Check missing / gaps
			expected_seqs = set(range(n_msgs))
			missing = sorted(expected_seqs - seen)
			if missing:
				problems.append(
					'missing seqs from sender ' + str(sender) + ': ' + str(missing))

			extra = sorted(seen - expected_seqs)
			if extra:
				problems.append(
					'unexpected seqs from sender ' + str(sender) + ': ' + str(extra))

		results.append({'ok': len(problems) == 0, 'problems': problems})
	return results

def count_unordered_rounds(logs):
	# Compare every position of every log against logs[0]. A position is unordered if
	# some peer has a different message there or has no message there (shorter log).
	if not logs:
		return 0
	maxLen = max(len(log) for log in logs)
	unordered = 0
	for j in range(0, maxLen):
		firstMsg = logs[0][j] if j < len(logs[0]) else None
		for i in range(1, len(logs)):
			if j >= len(logs[0]) or j >= len(logs[i]) or firstMsg != logs[i][j]:
				unordered = unordered + 1
				break
	return unordered


def compare_replicas(reports):
	# Group C2 reports by state hash. balances may arrive as strings (xmlrpc has no
	# integer above 2^31-1). A (sender, seq) counts as divergent only when replicas
	# that delivered it disagree on the result; a command seen by one replica does not.
	grouped = {}
	for report in reports:
		digest = report['hash']
		balances = {account: int(report['balances'][account]) for account in sorted(report['balances'])}
		group = grouped.get(digest)
		if group is None:
			grouped[digest] = {'hash': digest, 'peers': [report['peer']], 'balances': balances}
		else:
			group['peers'].append(report['peer'])

	groups = list(grouped.values())
	for group in groups:
		group['peers'] = sorted(group['peers'])
	groups.sort(key=lambda group: (group['peers'][0], group['hash']))

	balance_diffs = {}
	accounts = sorted({account for group in groups for account in group['balances']})
	for account in accounts:
		values = [group['balances'][account] for group in groups if account in group['balances']]
		balance_diffs[account] = max(values) - min(values)

	outcomes = {}
	for report in reports:
		local = {}
		for entry in report['results']:
			local[(entry[0], entry[1])] = entry[2]
		for key, result in local.items():
			outcomes.setdefault(key, set()).add(result)
	divergent_commands = sum(1 for values in outcomes.values() if len(values) > 1)

	return {
		'consistent': len(groups) <= 1 and divergent_commands == 0,
		'groups': groups,
		'balance_diffs': balance_diffs,
		'divergent_commands': divergent_commands,
	}


def print_replica_consistency(reports):
	# FIFO does not give total order, so replicas may diverge. That is reported as
	# DIVERGENT, never as ERROR or WARNING.
	result = compare_replicas(reports)
	print('\n=== Metric 3: Replica consistency ===')
	if result['consistent']:
		print('  CONSISTENT')
	else:
		print('  DIVERGENT')
	for group in result['groups']:
		print('  peers ' + str(group['peers']) + ' hash ' + group['hash'] +
			' balances ' + str(group['balances']))
	parts = [account + '=' + str(result['balance_diffs'][account]) for account in sorted(result['balance_diffs'])]
	print('  Balance diff: ' + ' '.join(parts))
	print('  Commands with different results: ' + str(result['divergent_commands']))
	return result


def _nearest_rank(values, numerator, denominator):
	# L[ceil(q * len(L)) - 1], q = numerator/denominator. An empty list is 0.
	if not values:
		return 0
	ordered = sorted(values)
	rank = (numerator * len(ordered) + denominator - 1) // denominator
	return ordered[rank - 1]


def cost_summary(reports):
	# C6. None when the round has no reports or any report has no usable stats.
	# per_cmd is datagrams/cmds (0.0 when cmds is 0). p50 and p95 are nearest-rank
	# over every lat_ms; max is the largest. ordering is the shared value, or mixed.
	if not reports:
		return None
	collected = []
	needed = ('ordering', 'cmds_sent', 'data_sent', 'acks_sent', 'retransmissions', 'lat_ms')
	for report in reports:
		stats = report.get('stats') if isinstance(report, dict) else None
		if not isinstance(stats, dict) or any(name not in stats for name in needed):
			return None
		if not isinstance(stats['lat_ms'], (list, tuple)):
			return None
		collected.append(stats)
	cmds = 0
	datagrams = 0
	latencies = []
	orderings = []
	for stats in collected:
		cmds += stats['cmds_sent']
		datagrams += stats['data_sent'] + stats['acks_sent'] + stats['retransmissions']
		latencies.extend(stats['lat_ms'])
		orderings.append(stats['ordering'])
	ordering = orderings[0] if all(item == orderings[0] for item in orderings) else 'mixed'
	return {
		'cmds': cmds,
		'datagrams': datagrams,
		'per_cmd': (datagrams / cmds) if cmds else 0.0,
		'p50': _nearest_rank(latencies, 1, 2),
		'p95': _nearest_rank(latencies, 95, 100),
		'max': max(latencies) if latencies else 0,
		'ordering': ordering,
	}


def print_cost(reports):
	# Fixed line, once per round. Missing stats is n/a, never ERROR or WARNING.
	summary = cost_summary(reports)
	if summary is None:
		print('Metric 4 (cost): n/a (no stats in reports)')
		return None
	print('Metric 4 (cost): ordering=%s cmds=%s datagrams=%s per_cmd=%s lat_p50_ms=%s lat_p95_ms=%s lat_max_ms=%s' % (
		summary['ordering'],
		summary['cmds'],
		summary['datagrams'],
		'%.2f' % summary['per_cmd'],
		summary['p50'],
		summary['p95'],
		summary['max'],
	))
	return summary


if __name__ == "__main__":
	check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')
	server = ReusableSimpleXMLRPCServer(
		('0.0.0.0', SERVER_PORT),
		allow_none=True,
		logRequests=False,
		bind_and_activate=False,
	)
	# Peers submit logs at nearly the same time. The queue has to hold every
	# connection until this process calls handle_request.
	server.request_queue_size = max(N, 16)
	server.server_bind()
	server.server_activate()
	comparisonService = ComparisonService()
	server.register_instance(comparisonService)

	# Initiate server:
	mainLoop()
