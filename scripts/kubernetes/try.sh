#!/bin/bash
# Runs HisarDB on a Kubernetes of kind and tries one part of what an operator meets (M3-01):
#
#   try.sh restarts   pods that stop, die and get another configuration or other certificates
#   try.sh machines   a machine that is emptied and one that fails
#   try.sh refusals   what must not start, and what the image guarantees
#   try.sh openshift  like restarts, on MicroShift with the parts of OKD, the community's OpenShift, on one machine
#
# It needs docker, kind, kubectl, helm, the image hisardb:test, the built client, and the volumes of volumes.sh. The last one
# needs podman in place of kind.
# .github/workflows/kubernetes.yml shows how it is run.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=${WORK:-$(mktemp -d)}
# The user of the image reads the map there. What is secret has its own permissions.
chmod 755 "$work"
ns=hisardb
file() { echo "/etc/hisardb/nodes/$1.yaml"; }

say() { echo; echo "=== $(date -u +%T) $*"; }
fail() { echo "FAILED: $*" >&2; exit 1; }
k() { kubectl -n "$ns" "$@"; }
node() { local pod=$1 command=$2; shift 2; k exec "$pod" -c hisardb -- hisardb "$command" "$(file "$pod")" "$@"; }
health() { kubectl get --raw "/api/v1/namespaces/$ns/pods/$1:7600/proxy/$2" 2>&1; }
place() { k get pod "$1" -o jsonpath='{.spec.nodeName} {.status.podIP}'; }
restarts() { k get pod "$1" -o jsonpath='{.status.containerStatuses[0].restartCount}'; }

# await <seconds> <what> <command...>
await() {
    local most=$1 what=$2 began=$SECONDS
    shift 2
    until "$@" > "$work/last" 2>&1; do
        [ $((SECONDS - began)) -lt "$most" ] || { cat "$work/last"; fail "no $what after $most s"; }
        sleep 1
    done
    echo "$what after $((SECONDS - began)) s"
}

diagnose() {
    local code=$?
    [ $code -eq 0 ] && return
    say "The trial failed with $code"
    k get pods,pvc,pdb -o wide || true
    kubectl get nodes,pv || true
    k get events --sort-by=.lastTimestamp | grep -v Normal | tail -30 || true
    for pod in $(k get pods -o name); do
        echo "--- $pod"
        k logs "$pod" | grep -vE "Grpc(LogAppender|ServerProtocolService|Util)" | tail -150 || true
        k logs "$pod" --previous --tail=30 2> /dev/null || true
    done
}
trap diagnose EXIT

secrets() {
    "$root/deploy/make-certificates.sh" "$work/certificates" hisardb-0 hisardb-1 hisardb-2
    for each in peers serving client; do
        k create secret generic "hisardb-$each" --dry-run=client -o yaml --from-file="$work/certificates/$each" | k apply -f -
    done
}

# volume <name> <directory> <claim>
volume() {
    kubectl apply -f - <<Y
apiVersion: v1
kind: PersistentVolume
metadata: {name: $1}
spec:
  capacity: {storage: 5Gi}
  accessModes: [ReadWriteOnce]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: hisardb
  claimRef: {namespace: $ns, name: $3}
  local: {path: /volumes/$2}
  nodeAffinity:
    required:
      nodeSelectorTerms: [{matchExpressions: [{key: kubernetes.io/os, operator: In, values: [linux]}]}]
Y
}

machines() {
    say "A cluster with four machines"
    kind create cluster --config "$here/kind.yaml" --image "${KIND_NODE:?}" --wait 120s
    kind load docker-image hisardb:test hisardb-traffic:test
}
on_machine() { docker exec "$@"; }
images=""
client_machine=kind-control-plane
more=()

openshift() {
    say "MicroShift"
    sudo podman run --privileged --rm -d --tty --volume /dev:/dev --tmpfs /dev/input --tmpfs /dev/snd --tmpfs /dev/dri \
        --volume /mnt/hisardb:/volumes -p 127.0.0.1:6443:6443 --name microshift --hostname 127.0.0.1.nip.io "${MICROSHIFT:?}"
    local config=/var/lib/microshift/resources/kubeadmin/kubeconfig
    await 300 "configuration for kubectl" sudo podman exec microshift test -s $config
    export KUBECONFIG=$work/kubeconfig
    # shellcheck disable=SC2024 # The file is to belong to the user.
    sudo podman exec microshift cat $config > "$KUBECONFIG"
    chmod 600 "$KUBECONFIG"
    await 300 "ready machine" kubectl wait --for=condition=Ready node --all --timeout=1s
    await 300 "security constraints" kubectl get scc restricted-v2
    docker save hisardb:test hisardb-traffic:test | sudo podman exec -i microshift podman load
    on_machine() { shift; sudo podman exec microshift "$@"; }
    images=localhost/
    client_machine=$(kubectl get node -o jsonpath='{.items[0].metadata.labels.kubernetes\.io/hostname}')
    more=(--set spread=preferred)
    kubectl version
}

# prepare <machines or openshift>
prepare() {
    docker build -q -t hisardb-traffic:test -f "$here/traffic.Dockerfile" "$root/client/target" > /dev/null
    "$1"
    kubectl create namespace "$ns"
    kubectl label namespace "$ns" pod-security.kubernetes.io/enforce=restricted
    kubectl apply -f - <<Y
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: hisardb}
provisioner: kubernetes.io/no-provisioner
volumeBindingMode: WaitForFirstConsumer
Y
    for i in 0 1 2; do volume "v$i" "${VOLUMES[$i]}" "data-hisardb-$i"; done
    docker run --rm hisardb:test map create --nodes hisardb-0,hisardb-1,hisardb-2 --groups 6 \
        > "$work/map.yaml" 2> "$work/created"
    cat "$work/created"
    digest=$(docker run --rm -v "$work:/work:ro" hisardb:test map digest /work/map.yaml)
    incarnation=$(sed -n 's/^incarnation: *"\{0,1\}\([0-9a-f]*\)"\{0,1\} *$/\1/p' "$work/map.yaml")
    secrets
}
VOLUMES=(v0 v1 v2)

chart() {
    helm "$@" -n "$ns" "${more[@]}" --set "image.repository=${images}hisardb,image.tag=test,image.pullPolicy=Never" \
        --set-file "map.yaml=$work/map.yaml" --set "map.digest=$digest" \
        --set tls.peersSecret=hisardb-peers,tls.clientsSecret=hisardb-serving \
        --set storage.className=hisardb,storage.size=5Gi \
        --set memory.heap=512m,memory.direct=256m \
        --set memory.blockCacheBytes=67108864,memory.memtableBytes=134217728,memory.logCacheBytes=67108864 \
        --set resources.requests.cpu=100m,resources.requests.memory=1400Mi,resources.limits.memory=1400Mi
}

phase_running() { [ "$(k get pods -l app.kubernetes.io/name=hisardb --field-selector=status.phase=Running -o name | wc -l)" -eq 3 ]; }
ready() { k wait --for=condition=Ready "pod/$1" --timeout=1s; }
all_ready() { k wait --for=condition=Ready pod -l app.kubernetes.io/name=hisardb --timeout=1s && [ "$(k get pods -l app.kubernetes.io/name=hisardb -o name | wc -l)" -eq 3 ]; }
good() { node hisardb-0 status; }
settled() { await 180 "three ready pods" all_ready; await 60 "status that ends with 0" good; }

install() {
    say "Install"
    chart install hisardb "$root/deploy/helm/hisardb"
    await 120 "three running pods" phase_running
    sleep 5
    for i in 0 1 2; do
        await 30 "answer of /live" health "hisardb-$i" live
        ! health "hisardb-$i" ready > /dev/null 2>&1 || fail "hisardb-$i is ready before the cluster is founded"
    done
    ! node hisardb-0 status > "$work/before" || fail "status ends with 0 before the cluster is founded"
    head -5 "$work/before"
    say "Found"
    node hisardb-0 found
    settled
    node hisardb-0 status | sed -n 1,12p
}

traffic() {
    k apply -f - <<Y
apiVersion: v1
kind: Pod
metadata: {name: traffic}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  # It stays when a machine is emptied or fails.
  nodeSelector: {kubernetes.io/hostname: "$client_machine"}
  tolerations: [{operator: Exists}]
  securityContext: {runAsNonRoot: true, runAsUser: 10001, fsGroup: 10001, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: traffic
      image: ${images}hisardb-traffic:test
      imagePullPolicy: Never
      args:
        - /tls
        - "$incarnation"
        - /tmp/end
        - hisardb-0=hisardb-0.$ns.svc:7500
        - hisardb-1=hisardb-1.$ns.svc:7500
        - hisardb-2=hisardb-2.$ns.svc:7500
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: tls, mountPath: /tls}]
  volumes: [{name: tls, secret: {secretName: hisardb-client}}]
Y
    await 60 "traffic" sh -c "kubectl -n $ns logs traffic | grep -q ' writes'"
    sleep 5
}

# The longest call since the given time, which is what clients noticed.
pause() {
    k logs traffic --since-time="$1" > "$work/calls"
    echo "PAUSE $2: longest call $(sed -n 's/.* slow [a-z]* \([0-9]*\) ms.*/\1/p' "$work/calls" | sort -n | tail -1 | grep . || echo 'under 500') ms," \
        "$(grep -c ' slow ' "$work/calls" || true) calls over 500 ms, $(grep -c ' failed' "$work/calls" || true) failed"
}
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

verified() {
    say "No acknowledged write is lost"
    k exec traffic -- touch /tmp/end
    await 120 "end of the traffic" sh -c "kubectl -n $ns logs traffic | grep -E ' (VERIFIED|WRONG) '"
    k logs traffic | tail -3
    k logs traffic | grep ' VERIFIED ' > /dev/null || fail "the traffic found something wrong"
    k logs traffic | grep ' failed=0 ' > /dev/null || fail "a call failed although two voters were there all the time"
}

leader() {
    for i in 0 1 2; do
        echo "$(health "hisardb-$i" metrics | grep -c '^hisardb_voter_leads{.*} 1$') hisardb-$i"
    done | sort -rn | head -1 | cut -d' ' -f2
}

restarts_part() {
    install
    say "What the process runs with"
    k exec hisardb-0 -- sh -c 'tr "\0" " " < /proc/1/cmdline; echo; id; tr "\0" "\n" < /proc/1/environ | grep -E "^(LANG|LC_ALL)="'
    k exec hisardb-0 -- sh -c 'tr "\0" "\n" < /proc/1/cmdline' | grep -x -- -XX:+ExitOnOutOfMemoryError || fail "no exit on OutOfMemoryError"
    traffic

    local pod since uid
    for how in graceful forced killed; do
        settled
        pod=$(leader) since=$(now)
        uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
        say "$how: $pod, which leads most"
        case $how in
            graceful) time k delete pod "$pod" --wait ;;
            forced) k delete pod "$pod" --grace-period=0 --force ;;
            killed)
                on_machine "$(place "$pod" | cut -d' ' -f1)" pkill -9 -f "HisarDb run $(file "$pod")"
                await 60 "restart of the container" sh -c "[ \$(kubectl -n $ns get pod $pod -o jsonpath='{.status.containerStatuses[0].restartCount}') = 1 ]"
                [ "$(k get pod "$pod" -o jsonpath='{.metadata.uid}')" = "$uid" ] || fail "the pod is another one" ;;
        esac
        await 120 "ready $pod" ready "$pod"
        sleep 3
        pause "$since" "$how"
    done

    if [ -n "$images" ]; then
        settled
        since=$(now)
        say "All processes die at once, which is possible here because they share the machine"
        on_machine any pkill -9 -f "HisarDb run"
        sleep 10
        settled
        sleep 3
        pause "$since" "all killed"
    fi

    settled
    say "Another configuration, one node after the other"
    since=$(now)
    chart upgrade hisardb "$root/deploy/helm/hisardb" --set clients.connections=300 --wait --timeout 6m
    k rollout status statefulset/hisardb --timeout=1s
    for i in 0 1 2; do
        health "hisardb-$i" metrics | grep -x 'hisardb_connections_limit{endpoint="clients"} 300' || fail "hisardb-$i has the old configuration"
    done
    pause "$since" rollout
    settled

    say "New certificates without a restart"
    since=$(now)
    local before
    before=$(node hisardb-0 status | grep '^certificate')
    sleep 1
    secrets
    renewed() { local after; after=$(node hisardb-0 status | grep '^certificate'); [ "$(echo "$after" | sort | uniq | wc -l)" -ge 6 ] && ! grep -qxFf <(echo "$before") <(echo "$after"); }
    await 180 "new certificates on all nodes" renewed
    for i in 0 1 2; do [ "$(restarts hisardb-$i)" = 0 ] || fail "hisardb-$i was restarted"; done
    pause "$since" certificates
    verified

    say "Remove the chart and install it again: the volumes stay"
    helm uninstall hisardb -n "$ns" --wait
    [ "$(k get pvc -o name | wc -l)" -eq 3 ] || fail "a volume is gone"
    chart install hisardb "$root/deploy/helm/hisardb" --wait --timeout 4m
    settled
}

machines_part() {
    install
    traffic
    local pod machine since
    pod=hisardb-1
    machine=$(place $pod | cut -d' ' -f1)
    say "Empty the machine $machine, which has $pod at $(place $pod)"
    since=$(now)
    kubectl drain "$machine" --ignore-daemonsets --delete-emptydir-data --timeout=180s
    # While one pod is away, the budget lets no other one go.
    local other
    other=$(place hisardb-2 | cut -d' ' -f1)
    if ! ready $pod > /dev/null 2>&1; then
        ! kubectl drain "$other" --ignore-daemonsets --delete-emptydir-data --timeout=1s > "$work/second" 2>&1 \
            || fail "a second machine was emptied meanwhile"
        grep -m1 "disruption budget" "$work/second" || { cat "$work/second"; fail "something else held it back"; }
        kubectl uncordon "$other"
    else
        echo "$pod was ready before the second machine was asked"
    fi
    await 180 "ready $pod" ready $pod
    echo "$pod is at $(place $pod) now"
    [ "$(place $pod | cut -d' ' -f1)" != "$machine" ] || fail "$pod did not move"
    sleep 3
    pause "$since" drain
    kubectl uncordon "$machine"
    settled

    pod=$(leader)
    machine=$(place "$pod" | cut -d' ' -f1)
    say "The machine $machine fails, which has $pod at $(place "$pod")"
    since=$(now)
    docker kill "$machine"
    await 120 "machine that is not ready" sh -c "kubectl get node $machine | grep NotReady"
    sleep 10
    echo "Without an operator, Kubernetes leaves the pod where it was: $(place "$pod")"
    [ "$(place "$pod" | cut -d' ' -f1)" = "$machine" ] || fail "$pod moved by itself"
    pause "$since" "failed machine"
    # Only for a machine that is surely off.
    kubectl taint node "$machine" node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
    moved() { [ "$(place "$pod" | cut -d' ' -f1)" != "$machine" ] && ready "$pod"; }
    await 400 "$pod on another machine" moved
    echo "$pod is at $(place "$pod") now"
    settled
    pause "$since" "failed machine, with its move"
    verified
}

openshift_part() {
    restarts_part
    say "The platform chose the user"
    for i in 0 1 2; do
        k get pod "hisardb-$i" -o jsonpath='{.metadata.name} {.metadata.annotations.openshift\.io/scc} {.spec.securityContext.fsGroup} '
        k exec "hisardb-$i" -- id | tee "$work/id"
        [ "$(k get pod "hisardb-$i" -o jsonpath='{.metadata.annotations.openshift\.io/scc}')" = restricted-v2 ] || fail "another constraint"
        ! grep -q "uid=10001[^0-9]" "$work/id" || fail "the user of the image"
    done
}

refusals_part() {
    say "What the chart refuses"
    local chart=$root/deploy/helm/hisardb
    refused() { local reason=$1; shift; ! helm template x "$chart" "$@" > "$work/out" 2>&1 || fail "the chart takes: $*"; grep -q "$reason" "$work/out" || { cat "$work/out"; fail "another reason than $reason"; }; grep -m1 "$reason" "$work/out"; }
    helm lint "$chart" --set-file "map.yaml=$work/map.yaml" --set "fullnameOverride=hisardb,map.digest=$digest,tls.peersSecret=a,tls.clientsSecret=b"
    refused "map.yaml is missing"
    refused "map.digest is missing" --set-file "map.yaml=$work/map.yaml"
    refused "The map names the node" --set-file "map.yaml=$work/map.yaml" --set "map.digest=$digest,fullnameOverride=other"
    refused "peersSecret is missing" --set-file "map.yaml=$work/map.yaml" --set "map.digest=$digest,fullnameOverride=hisardb"
    refused "replicas" --set-file "map.yaml=$work/map.yaml" --set "map.digest=$digest,replicas=2"

    say "On OpenShift the platform chooses the user"
    helm template hisardb "$chart" -a security.openshift.io/v1 --set-file "map.yaml=$work/map.yaml" \
        --set "map.digest=$digest,tls.peersSecret=a,tls.clientsSecret=b" > "$work/openshift"
    ! grep -nE "runAsUser|runAsGroup|fsGroup:" "$work/openshift" || fail "the chart sets a user on OpenShift"

    say "The locale stays, whatever a container sets (M3-03)"
    docker run --rm -e LC_ALL=tr_TR.UTF-8 -e LANG=de_DE.UTF-8 -e LC_MESSAGES=tr_TR.UTF-8 -e LANGUAGE=tr \
        -v "$here/../..:/source:ro" --tmpfs /full:size=1m,mode=1777 --entrypoint sh hisardb:test -c '
        mkdir /tmp/bin && printf "#!/bin/sh\nenv | grep -E \"^(LANG|LC_|LANGUAGE)\" | sort\n" > /tmp/bin/java && chmod +x /tmp/bin/java
        PATH=/tmp/bin:$PATH hisardb run x' | tee "$work/locale"
    [ "$(cat "$work/locale")" = "$(printf 'LANG=C.UTF-8\nLC_ALL=C.UTF-8')" ] || fail "the locale is another one"

    say "A user that the image does not know, as on OpenShift, with a file system that is read-only"
    docker run --rm --read-only --tmpfs /tmp -u 1000650000:0 --cap-drop ALL hisardb:test map create --nodes a,b,c --groups 3 > /dev/null

    say "An ext4 volume with its defaults is refused"
    chart install hisardb "$chart"
    await 120 "three running pods" phase_running
    for i in 0 1 2; do await 30 "answer of /live" health "hisardb-$i" live; done
    (node hisardb-0 found > "$work/found" 2>&1; echo "found ended with $?" >> "$work/found") &
    sleep 10
    cat "$work/found"
    await 60 "refusal in the log" sh -c "kubectl -n $ns logs hisardb-2 | grep -m1 'Mount it with dioread_lock'"
    cut -c1-400 "$work/last"
    grep -m1 "^Waits for hisardb-2: .*dioread_lock" "$work/found" || fail "found does not say what it waits for"
    ! health hisardb-2 ready > /dev/null 2>&1 || fail "hisardb-2 is ready"
    helm uninstall hisardb -n "$ns" --wait
    wait
    tail -3 "$work/found"

    say "A node whose memory is exhausted ends at once"
    chart install hisardb "$chart" --set memory.heap=9m
    await 120 "end with the code 3" sh -c "kubectl -n $ns get pod hisardb-0 -o jsonpath='{.status.containerStatuses[0]}' | grep '\"exitCode\":3'"
    k get pod hisardb-0 -o jsonpath='{.status.containerStatuses[0].lastState.terminated}{"\n"}'
}

case ${1:-} in
    restarts | machines) prepare machines; "$1_part" ;;
    openshift) prepare openshift; openshift_part ;;
    refusals) VOLUMES=(v0 v1 unsafe); prepare machines; refusals_part ;;
    *) sed -n '2,/^set/s/^# \{0,1\}//p' "$0" >&2; exit 64 ;;
esac
say "Done: $1"
