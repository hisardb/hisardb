#!/usr/bin/env python3
"""M3-07: which certificates do TLS clients accept from a server, by the key usage in them? All certificates are from the
CA that the client trusts and have the name that it asks for.

  python3 scripts/research/server_usage_probe.py <empty working directory>

The result is in docs/research/2026-12-30-nodes-on-separate-hosts.md.
"""
import pathlib
import shutil
import socket
import ssl
import subprocess
import sys
import threading

HERE = pathlib.Path(__file__).resolve().parent
USAGES = ('serverAuth', 'clientAuth', 'serverAuth,clientAuth', 'anyExtendedKeyUsage', None)


def openssl(work, *arguments):
    subprocess.run(('openssl', *arguments), cwd=work, check=True, capture_output=True, timeout=30)


def certificate(work, usage):
    (work / 'leaf.ext').write_text('subjectAltName=DNS:node-a\n' + (f'extendedKeyUsage={usage}\n' if usage else ''))
    openssl(work, 'req', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'leaf.key', '-out', 'leaf.csr', '-subj', '/CN=probe')
    openssl(work, 'x509', '-req', '-in', 'leaf.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '30',
            '-extfile', 'leaf.ext', '-out', 'leaf.crt')


def serve(listener, context):
    while True:
        try:
            connection, _ = listener.accept()
        except OSError:
            return
        try:
            connection.settimeout(10)
            context.wrap_socket(connection, server_side=True).close()
        except OSError:
            connection.close()


def python_client(work, port):
    context = ssl.create_default_context(cafile=str(work / 'ca.crt'))
    try:
        with socket.create_connection(('127.0.0.1', port), 10) as plain:
            context.wrap_socket(plain, server_hostname='node-a').close()
        return 'accepted'
    except ssl.SSLError as refused:
        return f'refused: {refused}'


def run(command):
    done = subprocess.run(command, capture_output=True, text=True, timeout=30)
    return (done.stdout.strip() or done.stderr.strip().split('\n')[0])[:150] or f'exit code {done.returncode}'


def main():
    work = pathlib.Path(sys.argv[1]).resolve()
    work.mkdir(parents=True, exist_ok=True)
    openssl(work, 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '30',
            '-subj', '/CN=probe-ca')
    print(ssl.OPENSSL_VERSION, '|', run(('curl', '--version')).split('\n')[0])
    for usage in USAGES:
        certificate(work, usage)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(work / 'leaf.crt', work / 'leaf.key')
        with socket.create_server(('127.0.0.1', 0)) as listener:
            port = listener.getsockname()[1]
            threading.Thread(target=serve, args=(listener, context), daemon=True).start()
            print(f'{usage} | Python | {python_client(work, port)}', flush=True)
            print(f'{usage} | JDK | ' + run(('java', str(HERE / 'ServerUsageProbe.java'), str(work / 'ca.crt'), str(port),
                                              'node-a')), flush=True)
            if shutil.which('curl'):
                said = run(('curl', '-sS', '-m', '10', '--cacert', str(work / 'ca.crt'), '--resolve',
                            f'node-a:{port}:127.0.0.1', f'https://node-a:{port}/'))
                print(f'{usage} | curl | {said}', flush=True)


main()
