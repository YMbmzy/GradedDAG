from datetime import datetime, timezone
from glob import glob
from multiprocessing import Pool
from os.path import join
from re import findall, search
from statistics import mean

from benchmark.utils import Print


class ParseError(Exception):
    pass


class LogParser:
    def __init__(self, clients, nodes, faults, ddos):
        inputs = [clients, nodes]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert all(x for x in inputs)

        self.ddos = ddos
        self.faults = faults
        self.committee_size = len(nodes) + faults

        # Parse the clients logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_clients, clients)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse client logs: {e}')
        self.size, self.rate, self.start, misses, self.sent_samples \
            = zip(*results)
        self.misses = sum(misses)

        # Parse the nodes logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_nodes, nodes)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse node logs: {e}')
        proposals, commits, sizes, self.received_samples, timeouts, self.configs \
            = zip(*results)
        self.proposals = self._merge_results([x.items() for x in proposals])
        self.commits = self._merge_results([x.items() for x in commits])
        self.sizes = {
            k: v for x in sizes for k, v in x.items() if k in self.commits
        }
        self.timeouts = max(timeouts)

        # Check whether clients missed their target rate.
        if self.misses != 0:
            Print.warn(
                f'Clients missed their target rate {self.misses:,} time(s)'
            )

        # Check whether the nodes timed out.
        # Note that nodes are expected to time out once at the beginning.
        if self.timeouts > 1:
            Print.warn(f'Nodes timed out {self.timeouts:,} time(s)')

    def _merge_results(self, input):
        # Keep the earliest timestamp.
        merged = {}
        for x in input:
            for k, v in x:
                if not k in merged or merged[k] > v:
                    merged[k] = v
        return merged

    def _parse_clients(self, log):
        # GradedDAG nodes generate their own transactions: the client logs are
        # the info and warn logs of the node, written like the Rust clients'.
        size = int(search(r'Transactions size: (\d+)', log).group(1))
        rate = int(search(r'Transactions rate: (\d+)', log).group(1))

        tmp = search(r'\[INFO\] (\S+ \S+) \S+ Start sending', log).group(1)
        start = self._to_posix(tmp)

        misses = len(findall(r'rate too high', log))

        tmp = findall(r'\[INFO\] (\S+ \S+) \S+ Sending sample transaction (\d+)', log)
        samples = {int(s): self._to_posix(t) for t, s in tmp}

        return size, rate, start, misses, samples

    def _parse_nodes(self, log):
        if search(r'panic', log) is not None:
            raise ParseError('Client(s) panicked')

        tmp = findall(r'\[INFO\] (\S+ \S+) \S+ create Block round \d+ node \d+ batch_id (\d+)', log)
        tmp = [(d, self._to_posix(t)) for t, d in tmp]
        proposals = self._merge_results([tmp])

        tmp = findall(r'\[INFO\] (\S+ \S+) \S+ commit Block round \d+ node \d+ batch_id (\d+)', log)
        tmp = [(d, self._to_posix(t)) for t, d in tmp]
        commits = self._merge_results([tmp])

        tmp = findall(r'Batch (\d+) contains (\d+) B', log)
        sizes = {d: int(s) for d, s in tmp}

        tmp = findall(r'Batch (\d+) contains sample tx (\d+)', log)
        samples = {int(s): d for d, s in tmp}

        # GradedDAG has no view-change timeouts.
        timeouts = 0

        # GradedDAG logs its pool parameters only (and faults, see below).
        configs = {
            'pool': {
                'queue_capacity': int(
                    search(r'Transaction pool queue capacity set to (\d+)', log).group(1)
                ),
                'batch_size': int(
                    search(r'Transaction pool batch size set to (\d+)', log).group(1)
                ),
            },
            'consensus': {
                'faults': int(
                    search(r'Consensus DDos: .*, Faults: (\d+)', log).group(1)
                ),
            },
        }

        return proposals, commits, sizes, samples, timeouts, configs

    def _to_posix(self, string):
        # Go's log format; nodes run with TZ=UTC.
        x = datetime.strptime(string, '%Y/%m/%d %H:%M:%S.%f')
        return x.replace(tzinfo=timezone.utc).timestamp()

    def _consensus_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.proposals.values()), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _consensus_latency(self):
        latency = [c - self.proposals[d] for d, c in self.commits.items()]
        return mean(latency) if latency else 0

    def _end_to_end_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.start), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _end_to_end_latency(self):
        latency = []
        for sent, received in zip(self.sent_samples, self.received_samples):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits:
                    assert tx_id in sent  # We receive txs that we sent.
                    start = sent[tx_id]
                    end = self.commits[batch_id]
                    latency += [end-start]   
        return mean(latency) if latency else 0

    def _committed_samples(self):
        # Diagnostic only: samples missing here are excluded from the latency.
        sent = sum(len(x) for x in self.sent_samples)
        committed = sum(
            1 for received in self.received_samples
            for batch_id in received.values() if batch_id in self.commits
        )
        return committed, sent

    def result(self):
        consensus_latency = self._consensus_latency() * 1000
        consensus_tps, consensus_bps, _ = self._consensus_throughput()
        end_to_end_tps, end_to_end_bps, duration = self._end_to_end_throughput()
        end_to_end_latency = self._end_to_end_latency() * 1000
        committed_samples, sent_samples = self._committed_samples()

        pool_queue_capacity = self.configs[0]['pool']['queue_capacity']
        pool_batch_size = self.configs[0]['pool']['batch_size']
        byzantine_nodes = self.configs[0]['consensus']['faults']

        return (
            '\n'
            '-----------------------------------------\n'
            ' SUMMARY:\n'
            '-----------------------------------------\n'
            ' + CONFIG:\n'
            f' DDOS attack: {self.ddos} \n'
            f' Committee size: {self.committee_size} nodes\n'
            f' Input rate: {sum(self.rate):,} tx/s\n'
            f' Transaction size: {self.size[0]:,} B\n'
            f' Faults: {self.faults} nodes\n'
            f' Execution time: {round(duration):,} s\n'
            '\n'
            f' Pool queue capacity: {pool_queue_capacity:,} tx\n'
            f' Pool batch size: {pool_batch_size:,} tx\n'
            f' Silent (faulty) nodes: {byzantine_nodes}\n'
            '\n'
            ' + RESULTS:\n'
            f' Consensus TPS: {round(consensus_tps):,} tx/s\n'
            f' Consensus BPS: {round(consensus_bps):,} B/s\n'
            f' Consensus latency: {round(consensus_latency):,} ms\n'
            '\n'
            f' End-to-end TPS: {round(end_to_end_tps):,} tx/s\n'
            f' End-to-end BPS: {round(end_to_end_bps):,} B/s\n'
            f' End-to-end latency: {round(end_to_end_latency):,} ms\n'
            f' End-to-end committed samples: {committed_samples:,}/{sent_samples:,}\n'
            '-----------------------------------------\n'
        )

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'a') as f:
            f.write(self.result())

    @classmethod
    def process(cls, directory, faults=0, ddos=False):
        assert isinstance(directory, str)

        # Like the Rust benchmarks, only the honest nodes and their load count:
        # GradedDAG's faulty nodes are the first `faults` ids (see core.Run).
        ids = sorted(
            int(search(r'node-info-(\d+)\.log$', x).group(1))
            for x in glob(join(directory, 'node-info-*.log'))
        )
        ids = [i for i in ids if i >= faults]

        def read(filename):
            with open(join(directory, filename), 'r') as f:
                return f.read()

        clients, nodes = [], []
        for i in ids:
            info = read(f'node-info-{i}.log')
            clients += [info + read(f'node-warn-{i}.log')]
            nodes += [info + read(f'node-error-{i}.log') + read(f'node-{i}.log')]

        return cls(clients, nodes, faults=faults, ddos=ddos)
