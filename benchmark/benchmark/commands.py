from os.path import join

from benchmark.utils import PathMaker


class CommandMaker:

    @staticmethod
    def cleanup():
        return (
            f'rm -r .db-* ; rm .*.json'
        )

    @staticmethod
    def make_logs_and_result_dir(ts):
        return f'mkdir -p {PathMaker.logs_path(ts)} ; mkdir -p {PathMaker.results_path(ts)}'

    @staticmethod
    def compile():
        # Run from PathMaker.node_crate_path(); outputs PathMaker.binary_path()/node.
        return 'go build -o target/node .'

    @staticmethod
    def generate_key(nodes):
        assert isinstance(nodes, int) and nodes > 0
        return f'./node keys --path ./ --nodes {nodes}'

    @staticmethod
    def generate_tss_key(N, T):
        assert isinstance(N, int) and isinstance(T, int)
        return f'./node threshold_keys --path ./ --N {N} --T {T}'

    @staticmethod
    def run_node(node_id, keys, threshold_keys, committee, store, parameters, log_dir, debug=False):
        assert isinstance(node_id, int)
        assert isinstance(keys, str)
        assert isinstance(threshold_keys, str)
        assert isinstance(committee, str)
        assert isinstance(parameters, str)
        assert isinstance(log_dir, str)
        assert isinstance(debug, bool)
        # Log levels: 0x1 info, 0x2 debug, 0x4 error, 0x8 warn.
        level = 0b1111 if debug else 0b1101
        # Go logs local time: pin it to UTC like the Rust nodes' logs.
        return (f'TZ=UTC ./node run --keys {keys} --threshold_keys {threshold_keys} '
                f'--committee {committee} --store {store} --parameters {parameters} '
                f'--log_level {level} --log_out {log_dir} --node_id {node_id}')

    @staticmethod
    def kill():
        return 'tmux kill-server'

    @staticmethod
    def alias_binaries(origin):
        assert isinstance(origin, str)
        node = join(origin, 'node')
        return f'rm node ; ln -s {node} .'
