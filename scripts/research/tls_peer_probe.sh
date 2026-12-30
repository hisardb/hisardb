#!/bin/sh
# M3-07: runs a probe with certificates that it makes for this run.
# Usage: scripts/research/tls_peer_probe.sh <empty working directory> [<option of the JVM>...]
#        renewal=early|refuse|end scripts/research/tls_peer_probe.sh <empty working directory> [<option of the JVM>...]
# The first form runs TlsPeerProbe, the second one TlsRenewalProbe.
# The question and the results are in docs/research/2026-12-30-nodes-on-separate-hosts.md.
set -eu
repository=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$1/certificates"
work=$(cd "$1" && pwd)
shift
cd "$repository"
mvn -q -B -o -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile="$work/classpath"
cd "$work/certificates"
for ca in 1 2; do
    openssl req -x509 -newkey rsa:2048 -nodes -keyout "ca-$ca.key" -out "ca-$ca.crt" -days 30 -subj "/CN=probe-ca-$ca" \
        2>/dev/null
done
cat ca-1.crt ca-2.crt > ca-both.crt

# certificate <file> <host name> <ca> <days> <extended key usage>
certificate() {
    openssl req -newkey rsa:2048 -nodes -keyout "$1.pem" -out "$1.csr" -subj "/CN=probe" 2>/dev/null
    openssl pkcs8 -topk8 -nocrypt -in "$1.pem" -out "$1.key"
    printf 'subjectAltName=DNS:%s,DNS:%s\nextendedKeyUsage=%s\n' "$2" "${2%.peers}" "$5" > "$1.ext"
    openssl x509 -req -in "$1.csr" -CA "ca-$3.crt" -CAkey "ca-$3.key" -CAcreateserial -days "$4" -extfile "$1.ext" \
        -out "$1.crt" 2>/dev/null
}
for node in node-a node-b node-c; do
    certificate "$node-1" "$node.peers" 1 30 serverAuth,clientAuth
    certificate "$node-2" "$node.peers" 2 30 serverAuth,clientAuth
    echo "127.0.0.1 $node.peers" >> "$work/hosts"
done
# Two days past its end. LibreSSL cannot sign for the past, keytool can.
certificate node-b-old node-b.peers 1 30 serverAuth,clientAuth
openssl pkcs12 -export -in ca-1.crt -inkey ca-1.key -name ca -passout pass:probe-only -out ca-1.p12
keytool -gencert -keystore ca-1.p12 -storepass probe-only -alias ca -infile node-b-old.csr -outfile node-b-old.crt \
    -rfc -startdate -3d -validity 1 -ext san=dns:node-b.peers,dns:node-b -ext eku=serverAuth,clientAuth 2>/dev/null
certificate node-b-server node-b.peers 1 30 serverAuth

# They end 25 seconds after they were made.
if [ "${renewal:-}" = end ]; then
    for node in node-a node-b node-c; do
        cp "$node-1.key" "$node-short.key"
        keytool -gencert -keystore ca-1.p12 -storepass probe-only -alias ca -infile "$node-1.csr" \
            -outfile "$node-short.crt" -rfc -startdate -1d+25S -validity 1 -ext "san=dns:$node.peers,dns:$node" \
            -ext eku=serverAuth,clientAuth 2>/dev/null
    done
fi

cd "$repository"
set -- --enable-native-access=ALL-UNNAMED -Djdk.net.hosts.file="$work/hosts" "$@" -cp "$(cat "$work/classpath")"
if [ -n "${renewal:-}" ]; then
    exec java "$@" scripts/research/TlsRenewalProbe.java "$renewal" "$work/certificates"
fi
exec java "$@" scripts/research/TlsPeerProbe.java "$work/certificates"
