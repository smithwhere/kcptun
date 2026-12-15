#!/usr/bin/env python3
"""Verify bad CLI and JSON settings are rejected before serving connections."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--server', required=True, type=Path)
parser.add_argument('--client', required=True, type=Path)
args = parser.parse_args()


class InvalidConfigTests(unittest.TestCase):
    def assert_rejected(self, binary, settings, parameter, *, overflow_field=None):
        for source in ('cli', 'json'):
            with self.subTest(source=source), tempfile.TemporaryDirectory() as directory:
                # Loopback and ephemeral TCP ports avoid touching existing services.
                if binary == args.client:
                    config = {'localaddr': '127.0.0.1:0'}
                else:
                    config = {'listen': '127.0.0.1:29900'}
                config['key'] = 'loopback-regression-key'
                config.update(settings)
                command = [str(binary.resolve())]
                if source == 'json':
                    path = Path(directory) / 'config.json'
                    path.write_text(json.dumps(config))
                    command += ['-c', str(path)]
                else:
                    for name, value in config.items():
                        flag = {'qpp': 'QPP', 'qpp-count': 'QPPCount'}.get(name, name)
                        if isinstance(value, bool):
                            value = str(value).lower()
                        command.append(f'--{flag}={value}')
                try:
                    result = subprocess.run(command, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT, text=True,
                                            timeout=2)
                except subprocess.TimeoutExpired:
                    self.fail(f'invalid {parameter} was accepted; process stayed running')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertNotIn('panic:', result.stdout, result.stdout)
                if overflow_field:
                    # A 32-bit Go binary can reject the integer before validation.
                    value = settings[overflow_field]
                    if source == 'cli':
                        overflow = f'"{value}" for flag -{overflow_field}: value out of range'
                        expected = (parameter, overflow)
                    else:
                        # Go 1.26 includes the embedded struct, Go 1.27 omits it.
                        prefix = f'cannot unmarshal number {value} into Go struct field Config.'
                        field = f'{overflow_field} of type int'
                        expected = (parameter, prefix + field, prefix + 'BaseConfig.' + field)
                    first = result.stdout.partition('\n')[0]
                    self.assertTrue(first.endswith(expected), result.stdout)
                else:
                    self.assertIn(parameter.lower(), result.stdout.lower(), result.stdout)
                self.assertNotIn('listening on:', result.stdout, result.stdout)

    def test_endpoint_address_is_not_a_socket_filename(self):
        for binary, field in ((args.client, 'localaddr'), (args.server, 'target')):
            for addr in ('127.0.0.1', '::1', '[::1]', '127.0.0.1:', 'localhost:70000'):
                with self.subTest(addr=addr):
                    self.assert_rejected(binary, {field: addr}, field)

    def test_reject_unsafe_keys_and_setting_typos(self):
        for binary in (args.client, args.server):
            for key in ('', '   ', "it's a secrect", 'PASSWORD'):
                self.assert_rejected(binary, {'key': key}, 'pre-shared key')
            self.assert_rejected(binary, {'crypt': 'aes-128-gmc'}, 'unknown crypt')
            self.assert_rejected(binary, {'mode': 'fas3'}, 'unknown mode')

    def test_missing_key_unknown_field_and_fips(self):
        for binary in (args.client, args.server):
            cases = [({}, 'pre-shared key'),
                     ({'key': 'test-secret', 'qppcount': 9}, 'qppcount')]
            # The Go runtime itself aborts before main on windows/386 in FIPS
            # mode. The Windows CI matrix exports the target architecture.
            if not (os.name == 'nt' and os.environ.get('GOARCH') == '386'):
                cases.append(({'key': 'test-secret'}, 'FIPS'))
            for fields, reason in cases:
                with self.subTest(binary=binary, reason=reason), tempfile.TemporaryDirectory() as d:
                    env = os.environ.copy()
                    env.pop('KCPTUN_KEY', None)
                    if reason == 'FIPS':
                        env['GODEBUG'] = 'fips140=only'
                    path = Path(d) / 'config.json'
                    address = ('--localaddr=127.0.0.1:0' if binary == args.client
                               else '--listen=127.0.0.1:29900')
                    path.write_text(json.dumps(fields))
                    result = subprocess.run([str(binary.resolve()), address, '-c', str(path)],
                                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                            text=True, timeout=5, env=env)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(reason, result.stdout)
                    self.assertNotIn('test-secret', result.stdout)
                    self.assertNotIn('panic:', result.stdout)
                    self.assertNotIn('listening on:', result.stdout)

    def test_tcp_prerequisites_checked_before_listening(self):
        for binary in (args.client, args.server):
            addr = ('--localaddr=127.0.0.1:0' if binary == args.client
                    else '--listen=127.0.0.1:29900')
            result = subprocess.run([str(binary.resolve()), addr, '--key=test-secret', '--tcp'],
                                    env=dict(os.environ, PATH=''), capture_output=True,
                                    text=True, timeout=3)
            output = result.stdout + result.stderr
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('--tcp:', output)
            self.assertNotIn('listening on:', output)

    def test_malformed_tunnel_addresses_fail_before_listening(self):
        for binary, setting in ((args.client, 'remoteaddr'), (args.server, 'listen')):
            for address in ('127.0.0.1:70000', '127.0.0.1:3000-2000',
                            '[::1:29900', 'bad host:29900'):
                with self.subTest(setting=setting, address=address):
                    self.assert_rejected(binary, {setting: address}, setting)
        self.assert_rejected(args.client, {'remoteaddr': ':29900'}, 'remoteaddr')

    def test_invalid_config_bytes_fail_before_listening(self):
        for binary in (args.server, args.client):
            for data, reason in ((b'null', 'expected an object'), (b'[]', 'expected an object'),
                                 (b'{"key":"private\xff"}', 'invalid UTF-8')):
                with self.subTest(binary=binary, reason=reason), tempfile.TemporaryDirectory() as d:
                    path = Path(d) / 'config.json'
                    path.write_bytes(data)
                    address = '--localaddr=127.0.0.1:0' if binary == args.client else '--listen=127.0.0.1:29900'
                    result = subprocess.run([str(binary.resolve()), address, '-c', str(path)],
                                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                            encoding='utf-8', timeout=2)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(reason, result.stdout)
                    self.assertNotIn('private', result.stdout)
                    self.assertNotIn('listening on:', result.stdout)
                    self.assertNotIn('panic:', result.stdout)

    def test_both_endpoints_reject_bad_fec(self):
        for binary in (args.client, args.server):
            for data, parity in ((-1, 3), (10, -1), (256, 1), (2147483647, 2147483647)):
                with self.subTest(binary=binary, data=data, parity=parity):
                    self.assert_rejected(binary, {'datashard': data, 'parityshard': parity}, 'FEC')
            for data, parity, field in ((2147483648, 2147483648, 'datashard'),
                                        (1, 2147483648, 'parityshard')):
                with self.subTest(binary=binary, data=data, parity=parity):
                    self.assert_rejected(binary, {'datashard': data, 'parityshard': parity},
                                         'FEC data and parity shard counts must total at most 256',
                                         overflow_field=field)

    def test_both_endpoints_reject_rate_limit_overflow(self):
        for binary in (args.client, args.server):
            for rate in (4294967296, 8589934592):
                with self.subTest(binary=binary, rate=rate):
                    self.assert_rejected(binary, {'ratelimit': rate}, 'ratelimit')

    def test_both_endpoints_reject_bad_sockbuf(self):
        for binary in (args.client, args.server):
            for size in (0, -1, 2147483648):
                with self.subTest(binary=binary, sockbuf=size):
                    self.assert_rejected(binary, {'sockbuf': size}, 'sockbuf')

    def test_both_endpoints_reject_bad_windows_and_dscp(self):
        for binary in (args.client, args.server):
            for name, limit in (('sndwnd', 4294967296), ('rcvwnd', 65536), ('dscp', 64)):
                for value in (-1, limit):
                    with self.subTest(binary=binary, parameter=name, value=value):
                        self.assert_rejected(binary, {name: value}, name)

    def test_socket_buffer_defaults(self):
        for binary, default in ((args.client, 8388608), (args.server, 4194304)):
            with self.subTest(binary=binary):
                output = subprocess.check_output([str(binary.resolve()), '--help'],
                                                 text=True, timeout=2)
                self.assertRegex(output, rf'--sockbuf\b.*\(default: {default}\)')

    def test_both_endpoints_reject_bad_mtu(self):
        for binary in (args.client, args.server):
            for mtu in (0, 40, 77, 1501):
                with self.subTest(binary=binary, mtu=mtu):
                    self.assert_rejected(binary, {'mtu': mtu}, 'MTU')

    def test_startup_errors_exit_nonzero(self):
        for binary in (args.client, args.server):
            for flag in ('--does-not-exist',):
                result = subprocess.run([str(binary.resolve()), flag], capture_output=True,
                                        text=True, timeout=2)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        result = subprocess.run([str(args.server.resolve()), '--listen=invalid'],
                                capture_output=True, text=True, timeout=2)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_client_rejects_connection_count_outside_uint16_range(self):
        for value in (-1, 0, 65536, 65537, 131072):
            with self.subTest(conn=value):
                self.assert_rejected(args.client, {'conn': value}, 'conn')

    def test_both_endpoints_reject_qpp_count_outside_uint16_range(self):
        for binary in (args.client, args.server):
            for value in (0, 65536, 65537):
                with self.subTest(binary=binary, count=value):
                    self.assert_rejected(binary, {'qpp': True, 'qpp-count': value},
                                         'QPPCount')

    def test_both_endpoints_reject_nonpositive_keepalive(self):
        for binary in (args.client, args.server):
            for value in (-1, 0):
                with self.subTest(binary=binary, keepalive=value):
                    self.assert_rejected(binary, {'keepalive': value}, 'keep-alive')


if __name__ == '__main__':
    unittest.main(argv=[__file__], verbosity=2)
