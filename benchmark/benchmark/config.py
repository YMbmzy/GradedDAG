from json import dump, load


class ConfigError(Exception):
    pass


class Key:
    def __init__(self, pubkey, prikey):
        self.pubkey = pubkey
        self.prikey = prikey

    @classmethod
    def from_file(cls, filename):
        assert isinstance(filename, str)
        with open(filename, 'r') as f:
            data = load(f)
        return cls(data['public'], data['private'])


class TSSKey:
    def __init__(self, N, T, pub, share):
        self.N = N
        self.T = T
        self.pub = pub
        self.share = share

    @classmethod
    def from_file(cls, filename):
        assert isinstance(filename, str)
        with open(filename, 'r') as f:
            data = load(f)
        return cls(data['N'], data['T'], data['pub'], data['share'])


class Committee:
    def __init__(self, pubkeys, ids, consensus_addr):
        inputs = [pubkeys, consensus_addr]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert len({len(x) for x in inputs}) == 1

        self.pubkeys = pubkeys
        self.ids = ids
        self.consensus = consensus_addr

        self.json = self._build_consensus()

    def _build_consensus(self):
        node = {}
        for a, n, id in zip(self.consensus, self.pubkeys, self.ids):
            node[id] = {'name': n, 'addr': a, 'node_id': id}
        return node

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'w') as f:
            dump(self.json, f, indent=4, sort_keys=True)

    def size(self):
        return len(self.json)

    @staticmethod
    def threshold(nodes):
        # Threshold signatures need 2f+1 shares.
        return 2 * ((nodes - 1) // 3) + 1


class LocalCommittee(Committee):
    def __init__(self, pubkeys, ids, port):
        assert isinstance(pubkeys, list) and all(isinstance(x, str) for x in pubkeys)
        assert isinstance(port, int)
        size = len(pubkeys)
        consensus = [f'127.0.0.1:{port + i}' for i in range(size)]
        super().__init__(pubkeys, ids, consensus)


class NodeParameters:
    def __init__(self, json):
        inputs = []
        try:
            inputs += [json['consensus']['sync_timeout']]
            inputs += [json['consensus']['network_delay']]
            inputs += [json['consensus']['min_block_delay']]
            inputs += [json['consensus']['retry_delay']]
            inputs += [json['pool']['batch_size']]
            inputs += [json['pool']['max_queue_size']]
            inputs += [json['consensus']['block_delay_max']]
            ddos = json['consensus']['ddos']
        except KeyError as e:
            raise ConfigError(f'Malformed parameters: missing key {e}')

        if not all(isinstance(x, int) for x in inputs) or not isinstance(ddos, bool):
            raise ConfigError('Invalid parameters type')

        # The node starts generating transactions sync_timeout ms after all
        # nodes are online, like the Rust clients' node_sync_delay.
        self.sync_timeout = json['consensus']['sync_timeout']
        self.network_delay = json['consensus']['network_delay']
        self.ddos = ddos
        self.block_delay_max = json['consensus']['block_delay_max']
        self.json = json

    def print(self, filename, rate, tx_size, faults):
        ''' Write the node parameters with the per-node load and faults of one run:
        the last `faults` nodes are consensus-crashed. '''
        assert isinstance(filename, str)
        json = {
            'consensus': {**self.json['consensus'], 'crashed_nodes': faults},
            'pool': {**self.json['pool'], 'rate': rate, 'tx_size': tx_size},
        }
        with open(filename, 'w') as f:
            dump(json, f, indent=4, sort_keys=True)


class BenchParameters:
    def __init__(self, json):
        try:
            nodes = json['nodes']
            nodes = nodes if isinstance(nodes, list) else [nodes]
            if not nodes or any(x <= 0 for x in nodes):
                raise ConfigError('Missing or invalid number of nodes')

            rate = json['rate']
            rate = rate if isinstance(rate, list) else [rate]
            if not rate:
                raise ConfigError('Missing input rate')

            self.nodes = [int(x) for x in nodes]
            self.rate = [int(x) for x in rate]
            self.tx_size = int(json['tx_size'])
            self.faults = int(json['faults'])
            self.duration = int(json['duration'])
            self.runs = int(json['runs']) if 'runs' in json else 1
        except KeyError as e:
            raise ConfigError(f'Malformed bench parameters: missing key {e}')

        except ValueError:
            raise ConfigError('Invalid parameters type')

        if min(self.nodes) <= self.faults:
            raise ConfigError('There should be more nodes than faults')


class PlotParameters:
    def __init__(self, json):
        try:
            nodes = json['nodes']
            nodes = nodes if isinstance(nodes, list) else [nodes]
            if not nodes:
                raise ConfigError('Missing number of nodes')
            self.nodes = [int(x) for x in nodes]

            self.tx_size = int(json['tx_size'])

            faults = json['faults']
            faults = faults if isinstance(faults, list) else [faults]
            self.faults = [int(x) for x in faults] if faults else [0]

            max_lat = json['max_latency']
            max_lat = max_lat if isinstance(max_lat, list) else [max_lat]
            if not max_lat:
                raise ConfigError('Missing max latency')
            self.max_latency = [int(x) for x in max_lat]

        except KeyError as e:
            raise ConfigError(f'Malformed bench parameters: missing key {e}')

        except ValueError:
            raise ConfigError('Invalid parameters type')
