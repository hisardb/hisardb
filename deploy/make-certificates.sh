#!/bin/sh
# Makes certificates to try HisarDB out, with OpenSSL. In production let your own authority make them, such as cert-manager.
#
#   make-certificates.sh <directory> <node ID>...
#
# <directory>/peers    for the connections between nodes: one certificate with the IDs of all nodes
# <directory>/serving  for the endpoint of the clients: the nodes prove themselves with it
# <directory>/client   for a client
# Each has tls.crt, tls.key and ca.crt, as a Kubernetes secret of certificates has them. <directory>/authorities has the keys of
# the three authorities. Keep it, and give it to no node. Called again, the script keeps the authorities and makes new
# certificates.
set -eu
umask 077
if [ $# -lt 2 ]; then
    sed -n '2,/^set/s/^# \{0,1\}//p' "$0" >&2
    exit 64
fi
to=$1
shift
names=
for node in "$@"; do
    names=$names${names:+,}DNS:$node
done
mkdir -p "$to/authorities" "$to/peers" "$to/serving" "$to/client"

authority() {
    [ -f "$to/authorities/$1.crt" ] && return
    printf '[req]\ndistinguished_name=n\nx509_extensions=e\nprompt=no\n[n]\nCN=HisarDB %s\n[e]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n' \
        "$1" > "$to/request"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -out "$to/authorities/$1.key" 2> /dev/null
    openssl req -new -x509 -sha256 -days 3650 -config "$to/request" -key "$to/authorities/$1.key" -out "$to/authorities/$1.crt"
}

# certificate <directory> <name> <authority> <usages> <names of the nodes or nothing> <authority that it trusts>
certificate() {
    printf '[req]\ndistinguished_name=n\nprompt=no\n[n]\nCN=%s\n' "$2" > "$to/request"
    {
        printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\n' "$4"
        [ -z "$5" ] || printf 'subjectAltName=%s\n' "$5"
    } > "$to/extensions"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -out "$to/$1/tls.key" 2> /dev/null
    openssl req -new -sha256 -config "$to/request" -key "$to/$1/tls.key" -out "$to/signing"
    openssl x509 -req -sha256 -days 365 -in "$to/signing" -CA "$to/authorities/$3.crt" -CAkey "$to/authorities/$3.key" \
        -set_serial "0x$(openssl rand -hex 16)" -extfile "$to/extensions" -out "$to/$1/tls.crt" 2> /dev/null
    cp "$to/authorities/$6.crt" "$to/$1/ca.crt"
}

authority peers
authority nodes
authority clients
certificate peers "$1" peers serverAuth,clientAuth "$names" peers
certificate serving "$1" nodes serverAuth "$names" clients
certificate client client clients clientAuth "" nodes
rm -f "$to/request" "$to/extensions" "$to/signing"
echo "The certificates are in $to, for the nodes $*"
