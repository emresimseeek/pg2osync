{{- define "pg2osync.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "pg2osync.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "pg2osync.labels" -}}
app.kubernetes.io/name: {{ include "pg2osync.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "pg2osync.selectorLabels" -}}
app.kubernetes.io/name: {{ include "pg2osync.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "pg2osync.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "pg2osync.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "pg2osync.secretName" -}}
{{- if .Values.existingSecret -}}
{{- .Values.existingSecret -}}
{{- else -}}
{{- include "pg2osync.fullname" . -}}
{{- end -}}
{{- end -}}

{{/*
Validate and normalize `targetCa.mountPath` so overlap checks and the rendered
volumeMount use the exact same cleaned directory path.
*/}}
{{- define "pg2osync.targetCaMountPath" -}}
{{- $ca := .Values.targetCa | default dict -}}
{{- $raw := $ca.mountPath | default "" | toString -}}
{{- $dir := $raw | clean | trimSuffix "/" -}}
{{- if or (not $dir) (not (hasPrefix "/" $raw)) (not (hasPrefix "/" $dir)) -}}
{{- fail (printf "targetCa.mountPath must be an absolute directory path, not %q" $raw) -}}
{{- end -}}
{{- if or (eq $dir "/etc/pg2osync") (hasPrefix "/etc/pg2osync/" $dir) (hasPrefix (printf "%s/" $dir) "/etc/pg2osync") -}}
{{- fail (printf "targetCa.mountPath %q overlaps with /etc/pg2osync; choose a separate directory such as /etc/pg2osync-ca" $dir) -}}
{{- end -}}
{{- $dir -}}
{{- end -}}

{{/*
Validate `targetCa` and return the mounted PEM path, or empty when unset.
*/}}
{{- define "pg2osync.targetCaPath" -}}
{{- $ca := .Values.targetCa | default dict -}}
{{- $secret := $ca.secretName | default "" | toString -}}
{{- $cm := $ca.configMapName | default "" | toString -}}
{{- if and $secret $cm -}}
{{- fail "targetCa.secretName and targetCa.configMapName are both set: set one or the other, not both" -}}
{{- end -}}
{{- if or $secret $cm -}}
{{- $key := $ca.key | default "" | toString -}}
{{- if or (not $key) (contains "/" $key) (eq $key ".") (hasPrefix ".." $key) -}}
{{- fail (printf "targetCa.key must be a single file name not starting with '..', not %q" $key) -}}
{{- end -}}
{{- $dir := include "pg2osync.targetCaMountPath" . -}}
{{- printf "%s/%s" $dir $key -}}
{{- end -}}
{{- end -}}

{{/*
One value as TOML, on one line. JSON spells strings, numbers and booleans the way
TOML does, but not tables: a map becomes an inline table, and a list is walked
because it may hold maps. TOML has no null, so a key without a value is left out.
*/}}
{{- define "pg2osync.tomlValue" -}}
{{- if kindIs "map" . -}}
{{- $pairs := list -}}
{{- range $k, $v := . -}}
{{- if not (kindIs "invalid" $v) -}}
{{- $pairs = append $pairs (printf "%s = %s" (include "pg2osync.tomlKey" $k) (include "pg2osync.tomlValue" $v)) -}}
{{- end -}}
{{- end -}}
{{- if $pairs -}}{ {{ join ", " $pairs }} }{{- else -}}{}{{- end -}}
{{- else if kindIs "slice" . -}}
{{- $items := list -}}
{{- range . -}}
{{- $items = append $items (include "pg2osync.tomlValue" .) -}}
{{- end -}}
[{{ join "," $items }}]
{{- else -}}
{{- toJson . -}}
{{- end -}}
{{- end -}}

{{/* A key, quoted where TOML would not take it bare: a dot would nest it. */}}
{{- define "pg2osync.tomlKey" -}}
{{- if regexMatch "^[A-Za-z0-9_-]+$" . -}}{{ . }}{{- else -}}{{ toJson . }}{{- end -}}
{{- end -}}

{{/*
Render one config tree as TOML. Helm has no toToml, so tables are emitted
explicitly: [source], [target], [engine], [verify], [metrics], [api], [log] and one
[sync.<key>] per table. Anything else belongs in that tree's extraConfig.

Takes `dict "tree" <tree> "targetCaPath" <path> "extraConfig" <raw>` so one
file and one of many share the same renderer and honor per-entry `targetCa`
overrides without emitting that key into TOML.
*/}}
{{- define "pg2osync.configTree" -}}
{{- $tree := .tree -}}
{{- $targetCaPath := .targetCaPath -}}
{{- $extra := .extraConfig | default (index $tree "extraConfig") | default "" -}}
{{- $target := index $tree "target" -}}
{{- $inject := false -}}
{{- if $targetCaPath -}}
  {{- if hasKey $tree "targetCa" -}}
    {{- $inject = $tree.targetCa -}}
  {{- else -}}
    {{- $inject = true -}}
  {{- end -}}
{{- end -}}
{{- if and $inject (not $target) (regexMatch "(?m)^[[:space:]]*\\[target\\]" $extra) -}}
{{- fail "targetCa is set, but [target] comes from extraConfig; move [target] into structured values or set targetCa: false on this entry" -}}
{{- end -}}
{{- range $section := list "source" "target" "engine" "verify" "metrics" "api" "log" }}
{{- with index $tree $section }}
[{{ $section }}]
{{- range $k, $v := . }}
{{ include "pg2osync.tomlKey" $k }} = {{ include "pg2osync.tomlValue" $v }}
{{- end }}
{{- if and (eq $section "target") $inject (not (hasKey . "sslrootcert")) }}
sslrootcert = {{ toJson $targetCaPath }}
{{- end }}
{{ end }}
{{- end }}
{{- range $key, $table := (index $tree "sync") }}
[sync.{{ include "pg2osync.tomlKey" $key }}]
{{- range $k, $v := $table }}
{{- if and (ne $k "transform") (not (kindIs "invalid" $v)) }}
{{ include "pg2osync.tomlKey" $k }} = {{ include "pg2osync.tomlValue" $v }}
{{- end }}
{{- end }}
{{- with $table.transform }}

[sync.{{ include "pg2osync.tomlKey" $key }}.transform]
{{- range $col, $op := . }}
{{ include "pg2osync.tomlKey" $col }} = {{ include "pg2osync.tomlValue" $op }}
{{- end }}
{{- end }}
{{ end }}
{{- with (index $tree "extraConfig") }}
{{ . }}
{{- end }}
{{- end -}}

{{- define "pg2osync.config" -}}
{{- $targetCaPath := include "pg2osync.targetCaPath" . -}}
{{- include "pg2osync.configTree" (dict "tree" .Values.config "targetCaPath" $targetCaPath "extraConfig" (.Values.extraConfig | default "")) }}
{{- with .Values.extraConfig }}
{{ . }}
{{- end }}
{{- end -}}

{{/*
The ConfigMap's data, and what the pod's checksum is taken over: one
pg2osync.toml, or one <name>.toml per entry in `configs`. Both the ConfigMap
and the Deployment include it, so a source added to the set is a config file
and a rollout, never one without the other.
*/}}
{{- define "pg2osync.configData" -}}
{{- $targetCaPath := include "pg2osync.targetCaPath" . -}}
{{- if .Values.configs }}
{{- if .Values.config.sync }}
{{- fail "config and configs are both set: a process reads one file or one directory, not both. Move the tables under `config` into an entry of `configs`, or leave `config.sync` empty" }}
{{- end }}
{{- range $name, $tree := .Values.configs }}
{{- if not (regexMatch "^[A-Za-z0-9_-]+$" $name) }}
{{- fail (printf "configs key %q must match ^[A-Za-z0-9_-]+$ so it is a valid ConfigMap key and source name" $name) }}
{{- end }}
{{ $name }}.toml: |
  {{- include "pg2osync.configTree" (dict "tree" $tree "targetCaPath" $targetCaPath) | trim | nindent 2 }}
{{- end }}
{{- else }}
pg2osync.toml: |
  {{- include "pg2osync.config" . | trim | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
What the container runs when `args` is not overridden: one file, or the whole
mounted directory as one process.
*/}}
{{- define "pg2osync.args" -}}
{{- if .Values.configs -}}
{{- toYaml (list "run" "--config-dir" "/etc/pg2osync") -}}
{{- else -}}
{{- toYaml (list "run" "-c" "/etc/pg2osync/pg2osync.toml") -}}
{{- end -}}
{{- end -}}
