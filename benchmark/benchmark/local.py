from datetime import datetime
import subprocess
from math import ceil
from os.path import basename, splitext
from time import sleep

from benchmark.commands import CommandMaker
from benchmark.config import Key, LocalCommittee, NodeParameters, BenchParameters, ConfigError
from benchmark.logs import LogParser, ParseError
from benchmark.utils import Print, BenchError, PathMaker


class LocalBench:
    BASE_PORT = 6000

    def __init__(self, bench_parameters_dict, node_parameters_dict):
        try:
            self.bench_parameters = BenchParameters(bench_parameters_dict)
            self.node_parameters = NodeParameters(node_parameters_dict)
            self.ts = datetime.now().strftime("%Y-%m-%dv%H-%M-%S")
        except ConfigError as e:
            raise BenchError('Invalid nodes or bench parameters', e)

    def __getattr__(self, attr):
        return getattr(self.bench_parameters, attr)

    def _background_run(self, command, log_file):
        name = splitext(basename(log_file))[0]
        cmd = f'{command} 2> {log_file}'
        subprocess.run(['tmux', 'new', '-d', '-s', name, cmd], check=True)

    def _kill_nodes(self):
        try:
            cmd = CommandMaker.kill().split()
            subprocess.run(cmd, stderr=subprocess.DEVNULL)
        except subprocess.SubprocessError as e:
            raise BenchError('Failed to kill testbed', e)

    def run(self, debug=False):
        assert isinstance(debug, bool)
        Print.heading('Starting local benchmark')

        # Kill any previous testbed.
        self._kill_nodes()

        try:
            Print.info('Setting up testbed...')
            nodes, rate = self.nodes[0], self.rate[0]

            # Cleanup all files.
            cmd = f'{CommandMaker.cleanup()}'
            subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)
            sleep(0.5) # Removing the store may take time.

            # Make dir
            cmd = CommandMaker.make_logs_and_result_dir(self.ts)
            subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)

            # Recompile the latest code.
            cmd = CommandMaker.compile().split()
            subprocess.run(cmd, check=True, cwd=PathMaker.node_crate_path())

            # Create alias for the nodes binary.
            cmd = CommandMaker.alias_binaries(PathMaker.binary_path())
            subprocess.run([cmd], shell=True)

            # Generate configuration files.
            cmd = CommandMaker.generate_key(nodes).split()
            subprocess.run(cmd, check=True)
            keys = [Key.from_file(PathMaker.key_file(i)) for i in range(nodes)]

            # Generate threshold signature files.
            threshold = LocalCommittee.threshold(nodes)
            cmd = CommandMaker.generate_tss_key(nodes, threshold).split()
            subprocess.run(cmd, check=True)

            names = [x.pubkey for x in keys]
            ids = list(range(nodes))
            committee = LocalCommittee(names, ids, self.BASE_PORT)
            committee.print(PathMaker.committee_file())

            # Each node generates its share of the load, like one Rust client
            # per node. Faulty nodes (the last `faults` ids) are booted and
            # generate txs too, but only the honest ones count: together they
            # generate `rate`.
            rate_share = ceil(rate / (nodes - self.faults))
            self.node_parameters.print(
                PathMaker.parameters_file(), rate_share, self.tx_size, self.faults
            )

            Print.info('Running GradedDAG')
            Print.info(f'{self.faults} faults')
            Print.info(f'Network delay {self.node_parameters.network_delay} ms')
            Print.info(f'DDOS attack {self.node_parameters.ddos}')
            Print.info(f'Block delay max {self.node_parameters.block_delay_max} ms')

            # Run the nodes.
            for i in ids:
                cmd = CommandMaker.run_node(
                    i,
                    PathMaker.key_file(i),
                    PathMaker.threshold_key_file(i),
                    PathMaker.committee_file(),
                    PathMaker.db_path(i),
                    PathMaker.parameters_file(),
                    PathMaker.logs_path(self.ts),
                    debug=debug
                )
                self._background_run(cmd, PathMaker.node_log_file(i, self.ts))

            # Wait for the nodes to synchronize
            Print.info('Waiting for the nodes to synchronize...')
            sleep(2*self.node_parameters.sync_timeout/1000)

            # Wait for all transactions to be processed.
            Print.info(f'Running benchmark ({self.duration} sec)...')
            sleep(self.duration)
            self._kill_nodes()

            # Parse logs and return the parser.
            Print.info('Parsing logs...')
            log_parser = LogParser.process(
                PathMaker.logs_path(self.ts),
                self.faults,
                self.node_parameters.ddos
            )
            output_file = PathMaker.result_file(
                nodes, rate, self.tx_size, self.faults, self.ts
            )
            log_parser.print(output_file)
            return log_parser

        except (subprocess.SubprocessError, ParseError) as e:
            self._kill_nodes()
            raise BenchError('Failed to run benchmark', e)
