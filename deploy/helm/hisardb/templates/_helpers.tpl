{{/* The name of everything, and the beginning of the IDs of the nodes. Short enough for the labels that Kubernetes adds. */}}
{{- define "hisardb.name" -}}
{{- $chart := default .Chart.Name .Values.nameOverride -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 50 | trimSuffix "-" -}}
{{- else if contains $chart .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $chart | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "hisardb.selector" -}}
app.kubernetes.io/name: hisardb
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "hisardb.labels" -}}
{{ include "hisardb.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* Every voter of the map has to be a pod. A cluster whose map has other names could never be founded. */}}
{{- define "hisardb.requireMap" -}}
{{- $text := required "map.yaml is missing. Make it once with: hisardb map create --nodes <names of the pods> --groups <number> --output map.yaml" .Values.map.yaml -}}
{{- $digest := required "map.digest is missing. hisardb map digest map.yaml prints it" .Values.map.digest -}}
{{- $map := fromYaml $text -}}
{{- if not (kindIs "slice" $map.groups) -}}
{{- fail "map.yaml has no groups. Is it the file that hisardb map create wrote?" -}}
{{- end -}}
{{- $nodes := dict -}}
{{- range $i := until (int .Values.replicas) -}}
{{- $_ := set $nodes (printf "%s-%d" (include "hisardb.name" $) $i) true -}}
{{- end -}}
{{- range $group := $map.groups -}}
{{- range $voter := $group.voters -}}
{{- if not (hasKey $nodes $voter) -}}
{{- fail (printf "The map names the node %s, and the pods are %s" $voter (keys $nodes | sortAlpha | join ", ")) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* The configuration of one node (docs/features/running-a-node.md). */}}
{{- define "hisardb.node" -}}
{{- $root := .root -}}
{{- $name := include "hisardb.name" $root -}}
version: 1
node: {{ .node | quote }}
data: "/var/lib/hisardb/data"
map:
  file: "/etc/hisardb/map/map.yaml"
  digest: {{ $root.Values.map.digest | quote }}
peers:
  listen: "0.0.0.0:7400"
  address: "{node}.{{ $name }}.{{ $root.Release.Namespace }}.svc:7400"
  tls: {certificate: "/etc/hisardb/peers/tls.crt", key: "/etc/hisardb/peers/tls.key", ca: "/etc/hisardb/peers/ca.crt"}
clients:
  listen: "0.0.0.0:7500"
  tls: {certificate: "/etc/hisardb/clients/tls.crt", key: "/etc/hisardb/clients/tls.key", ca: "/etc/hisardb/clients/ca.crt"}
  {{- with $root.Values.clients.connections }}
  connections: {{ int64 . }}
  {{- end }}
health:
  listen: "0.0.0.0:7600"
{{- with $root.Values.storage }}
{{- if or .voters .reserveBytes .headroomBytes }}
storage:
  {{- with .voters }}
  voters: {{ int64 . }}
  {{- end }}
  {{- with .reserveBytes }}
  reserveBytes: {{ int64 . }}
  {{- end }}
  {{- with .headroomBytes }}
  headroomBytes: {{ int64 . }}
  {{- end }}
{{- end }}
{{- end }}
memory:
  blockCacheBytes: {{ int64 $root.Values.memory.blockCacheBytes }}
  memtableBytes: {{ int64 $root.Values.memory.memtableBytes }}
  logCacheBytes: {{ int64 $root.Values.memory.logCacheBytes }}
{{- end -}}
