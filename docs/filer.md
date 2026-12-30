# Filer

The filer stages the files of a task. The [taskmaster](taskmaster.md) runs it
twice per task, as a Kubernetes job with the task's volume mounted: with
`inputs` before the executors, to download the inputs onto the volume, and
with `outputs` after them, to upload the outputs.

```text
filer [-d] {inputs|outputs} DATA
```

`DATA` is the task as JSON, or a gzipped JSON file if it ends with `.gz` (the
taskmaster passes `/jsoninput/JSON_INPUT.gz`, from a ConfigMap, or the JSON
in the environment variable `JSON_INPUT`). The filer processes the entries of
`inputs` or `outputs` one after another, and stops with exit code 1 at the
first that fails. Without `-d`, the filer logs only errors; `-d` turns on
debug logging of the filer's own messages, while the HTTP and S3 libraries
(`urllib3`, `botocore`, `boto3`, `s3transfer`) still log only warnings and
errors. A missing `.netrc` file is logged at debug level only. The filer's
own log messages show URLs without their query strings (e.g. the parameters
of a presigned URL) and user info (`user:password@`). Response bodies of HTTP
errors are logged in the same way, with the query values and user info of
the request (and of redirects) and `.netrc` credentials redacted wherever
they appear (values of at least 4 characters), and cut after 1000
characters.

Each entry has a `path` in the container, a `type` (`FILE` or `DIRECTORY`)
and a `url`; an input can have `content` instead of a `url`, which the filer
writes to `path`. The scheme of the URL selects the protocol.

## Task paths in the filer

The filer's pod mounts the task's paths below `/tesk/task`, not at the
task's paths themselves: the input `/data/in.txt` is
`/tesk/task/data/in.txt` in the filer, and `/data/in.txt` in the
executors, which mount the same directory of the task's volume. Task
paths therefore can't overlay the filer's own files (e.g. its program) or
its configuration (`/aws`, `/opt/home/.netrc`, `/jsoninput`, the shared
volume). Paths are normalized first, for the filer and the executors'
mounts: `..` and `.` components are resolved (`..` as far as the root, so
`/../etc` is `/tesk/task/etc`), and repeated and trailing slashes dropped,
so `/out/` and `/out` share one mount. Glob patterns of `file:` outputs
are normalized the same way, and expanded in the filer only. Log messages
of the transfers show the paths in the filer, the debug messages
"Processing file" and "Processed file" the task's. The filer pod doesn't
mount a service account token, and the image's entrypoint is the absolute
path `/usr/bin/filer`.

The taskmaster and the filer must be of the same version: with an older
taskmaster, a newer filer looks for the task's paths below `/tesk/task`,
where nothing is mounted, and the other way round. Inputs then don't reach
the executors and outputs aren't found, so tasks fail.

## Outputs with wildcards

An output whose `path` has wildcards (`*`, `?`, `[`; POSIX pattern
matching, as in TES 1.1) and a `path_prefix` is expanded in the filer, for
every scheme. Each match is uploaded to the output's `url`, a directory,
plus its path below `path_prefix`: with `path` `/data/*/out.txt`,
`path_prefix` `/data` and `url` `s3://bucket/run`, `/data/s1/out.txt` is
uploaded to `s3://bucket/run/s1/out.txt`. Matches that are directories are
uploaded with their contents. As in the shell, `*` doesn't match names
that start with `.`, while `.command.*` does. A pattern that matches
nothing uploads nothing and succeeds, so a single-file class such as
`out.tx[*t]` makes an optional output. A match that isn't below
`path_prefix` fails the output, before anything is uploaded. So do names
that the URL can't carry (see [Names in outputs](#names-in-outputs)). For
`file:` URLs, matches are copied as they are, creating the directories
below the URL. The executors and the filer mount the pattern's
deepest directory without wildcards (`/data`); a pattern with wildcards in
its first component (`/*.txt`) would need a mount at `/`, so the
taskmaster refuses it.

Outputs with wildcards but without `path_prefix` (TES 1.0) are taken as
before: `file:` outputs are expanded into the directory of the URL, and
for other schemes the path is a file name.

## Symbolic links in outputs

Outputs can't be or contain symbolic links. The filer fails an output, with
an error that names the link, if any component of its path is a link (e.g.
`/data/out` for the output `/data/out/result.txt`), or, for a directory, if
any file or directory below it is one (output paths are normalized first,
see [Task paths in the filer](#task-paths-in-the-filer)). For outputs with
wildcards, a link in any match fails the output. Links are not followed, as the filer would resolve
them in its own container rather than the executor's; nothing of such an
output is uploaded. Executors that create links in
their outputs should copy the files they point to instead (e.g. `cp -L`).
The outputs filer mounts the task's paths read-only.

## Names in outputs

S3 and FTP uploads of a `DIRECTORY` output append the name of each file
and directory below it to the output's URL, and take the URL's path as it
is, which ends at `#` and `?` and loses tabs and line breaks (and, for
FTP, ends its last segment at `;`). `s3://bucket/out/a#1` would land at
the key `out/a`, where `a#2` would overwrite it. So the filer fails such
an output, with an error that names the first file or directory whose name
has one of these characters (`#`, `?`, tab, CR and LF for S3, and `;`
too for FTP), or isn't valid UTF-8, before anything of it is uploaded; so
does a directory below it that the filer can't read, whose names it can't
check. Executors should give their output files other names. HTTP(S)
uploads escape the names (`a#1` is uploaded to `.../a%231`), and `file:`
directory outputs are copied as they are, so they keep these names. The
errors show the paths in the filer, as those about symbolic links do (see
[Task paths in the filer](#task-paths-in-the-filer)).

[Outputs with wildcards](#outputs-with-wildcards) fail likewise, before
anything is uploaded, if the path of a match below `path_prefix` has one
of these characters, for any scheme but HTTP(S) (`;` anywhere in the path,
for FTP and for URLs without a scheme, which are taken as `file:`), or,
for S3 and FTP, isn't valid UTF-8 or has a name below a matched directory
that the directory output would refuse.

The URL of an S3, FTP or `file:` output can't have `#` or `?` itself, either:
`s3://bucket/a#1` and `s3://bucket/a#2` would both be the key `a`, and so
would each file of a directory output. The filer fails such an output, with
an error that names the character, before anything of it is uploaded. For FTP
`FILE` outputs and for `FILE` and `DIRECTORY` outputs whose URL has no
scheme, `;` in the last segment counts, too, unless it starts the transfer
type of an FTP URL (e.g. `;type=i`). Escaping doesn't help, as the filer
doesn't unescape the path: `s3://bucket/a%231` is the key `a%231`. HTTP(S)
URLs aren't checked: they can have a query, and `#` in a name can be escaped
there. Nor is what follows a `*` in the last segment of the URL of a `file:`
output without `path_prefix`, as its files are copied into the URL's
directory (`file:///shared/out/*.tx?`).

## Output file logs

Once all outputs are uploaded, the outputs filer prints the uploaded files
(TES 1.1 `tesOutputFileLog`) as its last line on standard output, whatever
the log level:

```text
TESK_OUTPUT_FILE_LOGS [{"output":0,"relative":"s1/out.txt","size_bytes":"3"}]
```

The list has one entry per uploaded file: the file of a `FILE` output,
every file below a `DIRECTORY` output, and every file that the wildcards
of an output with `path_prefix` matched (or that is below a matched
directory). `output` is the index of the output in the task, `relative`
the file's path below the output's path (below `path_prefix` for
wildcards; empty for a file output) and `size_bytes` its size, as a
string. The entries come in the order of the outputs; within an output,
wildcard matches by path, and in a directory the files by name before
those of its subdirectories. The line holds no URLs, which may carry
credentials (e.g. presigned URLs), so that they don't reach the pod's log:
the taskmaster derives them from the task. Empty directories give no
entries. Wildcard outputs without `path_prefix` (TES 1.0) give none
either. The line can be long, with one entry per file; entries beyond
100,000 bytes are left out, with a warning (shown with `--debug`). If an
output fails, or the files can't be listed, the filer prints no line; the
latter is logged as an error and doesn't fail the filer. The taskmaster
reads the line from the pod's log and stores the files for the TESK API
(see [Taskmaster](taskmaster.md#what-it-does)).

## Protocols

| Scheme | Inputs | Outputs |
|---|---|---|
| `http`, `https` | Files (`GET`); not directories | Files (`PUT`), and directories file by file |
| `ftp` | Files and directories, including empty ones | Files and directories, including empty ones (creating the remote directories) |
| `s3` | Files and directories | Files and directories |
| `file` (or no scheme) | Files and directories | Files and directories (globs in file paths, also without `path_prefix`) |

### HTTP(S)

Inputs are downloaded with `GET`, streamed to disk in chunks of 1 MiB, so
that large files don't need memory of their size. A connection that breaks
off during the body, or a failed write (e.g. a full volume), fails the
input, and its partial file is removed.

Outputs are uploaded with `PUT`, as bytes, streamed from disk: a directory
is uploaded file by file (stopping at the first that fails), each to the
directory's URL plus the escaped file name (the query of the URL, e.g. a
token of a presigned URL, is kept).

Any status other than 2xx fails the transfer, as does a request error (e.g.
a failed connection or a timeout), which is logged with its type. Of the
body of an error response, only the start is read for the log.

Requests time out after `FILER_HTTP_TIMEOUT` seconds (default 300) without
progress: when connecting, and between the parts of a response or upload,
not for the whole transfer, so large files work. The taskmaster passes the
variable on from its own environment; an empty value counts as unset, and an
invalid one (not a positive number of at most 1000000) is logged once and
replaced by the default. Proxies (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`)
and a CA bundle (`REQUESTS_CA_BUNDLE`) are read from the filer's
environment, for example from an image of your own.

#### Redirects

The filer follows at most 10 redirects per transfer, to any host, but

- not from `https` to `http` (or any other scheme);
- for uploads, only those with status 307 or 308, which send the file again
  to the new URL. Others (301, 302, 303) would turn the upload into a
  request without the file, whose success would hide that nothing was
  stored.

A refused redirect fails the transfer, with an error that says why.

#### Credentials

The filer sends credentials (Basic authentication) from the first of these:

1. The entry in a mounted `.netrc` file (see
   [Credentials from `.netrc`](#credentials-from-netrc)) for the URL's host
   and port (for example `machine data.example.org:8443`), or else for its
   host, if `TESK_HTTP_HOSTS` lists the host. The `default` entry is never used:
   tasks name the hosts, so any user who may create tasks could have it
   sent to a host of their own. Write hosts in lower case. The filer reads
   only `$HOME/.netrc` (`/.netrc` if `HOME` is unset), not a file that the
   variable `NETRC` names.
2. The user information of the task's URL (`https://user:password@...`).

They go only to the scheme, host and port of the task's URL: after a
redirect to another one, the filer sends no credentials, also not those of a
`.netrc` entry for the new host, nor when a later redirect leads back.

`TESK_HTTP_HOSTS` lists the hosts that get their `.netrc` credentials over
HTTP(S), separated by commas, for example
`data.example.org,store.example.org:8443,http://files.internal:8080`. The
taskmaster passes it on to the filer. The rules of
[`TESK_FTP_HOSTS`](#ftp) for hosts, ports and invalid entries apply, except
that

- an entry stands for HTTPS, and without a port for port 443;
- an entry that starts with `http://` stands for plain HTTP instead, and
  without a port for port 80. The credentials then cross the network
  unencrypted, so use it only within a network that you trust. (`https://`
  is allowed, too, and changes nothing.)

Write internationalized host names in their ASCII form (`xn--...`), here
and in the `.netrc` file; other forms match nothing.

If `TESK_HTTP_HOSTS` doesn't list a URL's host that has an entry in the
`.netrc` file, or lists one that has none, the filer sends no `.netrc`
credentials and logs an error, once per run and host. As with FTP, every
user who may create tasks can use the credentials on the listed hosts.

### FTP

The filer connects to the URL's host and port (21 if the URL has none);
user information in the URL is ignored. A URL without a valid host or port
(e.g. `ftp://ftp.example.org:99999/data`) fails the transfer with an error.

Each input or output opens one connection and logs in once; a directory's
files and subdirectories, downloaded or uploaded, share it. A failed
transfer fails the filer's job, which Kubernetes retries up to the filer's
`backoffLimit` (`FILER_BACKOFF_LIMIT`; see
[Taskmaster](taskmaster.md#environment-variables)).

Directory downloads skip, with a warning, listing entries whose names aren't
a single path component (empty, `.`, `..`, or with `/` or `\`).

The filer logs in with the first credentials it finds:

1. The entry in a mounted `.netrc` file for the URL's host and port as
   written (e.g. `machine ftp.example.org:2121` for
   `ftp://ftp.example.org:2121/data`); for port 21 (or none), the entry for
   the host with `:21` or without a port (`machine ftp.example.org`).
   Hosts are matched as written, including case. The `default` entry is
   never used: tasks name the servers, so anyone who may create tasks could
   have it sent to a server of their own. If the file has one, the filer
   logs an error that names each server that gets no credentials.
   If `TESK_HTTP_HOSTS` names the host (with any scheme or port) or has
   invalid entries, the host's entry is used for FTP only if
   `TESK_FTP_HOSTS` lists the server, too; otherwise, the filer logs an
   error. FTP is unencrypted, and an entry
   doesn't say whether its password is meant for HTTPS only. Entries for
   other hosts need no listing: if one isn't meant for FTP, give it a port
   (for example `machine data.example.org:443`).
2. `TESK_FTP_USERNAME` and `TESK_FTP_PASSWORD`, if both are set (the user
   name not empty) and the URL's host is in `TESK_FTP_HOSTS` (see below).
3. Anonymously.

If the server refuses the credentials, the filer logs in anonymously.
TESK's Helm chart sets the credentials from a Kubernetes secret
(`ftp.classicFtpSecret`) and `TESK_FTP_HOSTS` from `ftp.hosts` (see
[Configuration](https://tesk.readthedocs.io/en/latest/configuration/) in the
TESK documentation).

The taskmaster gets the credentials in its environment. If
`TESK_FTP_SECRET_NAME` names their secret (keys `username` and `password`,
as in the secret of TESK's Helm chart), the filer's job references that
secret (`valueFrom.secretKeyRef`) and holds no credentials. The secret must
be in the namespace of the tasks and have both keys; the taskmaster doesn't
check it, and the filer's pod can't start without it
(`CreateContainerConfigError`; see
[What it does](taskmaster.md#what-it-does) for how such pods time out).
Otherwise, the
job holds them as values, readable by everyone who can read jobs in the
namespace for as long as the job is kept (see `TASK_TTL_SECONDS` in
[Taskmaster](taskmaster.md#environment-variables)), and the taskmaster logs
a warning.

`TESK_FTP_HOSTS` lists the hosts that these credentials are sent to, and
those that may get their `.netrc` entry over FTP although `TESK_HTTP_HOSTS`
names them,
separated by commas, e.g.
`ftp.example.org,data.example.org:2121,[2001:db8::1]`:

- Each entry is `host` or `host:port`; IPv6 addresses go in brackets.
  Spaces around entries are ignored.
- Hosts match exactly, ignoring case: `ftp.example.org` matches neither
  `example.org` nor `ftp.example.org.other.org`. There are no wildcards.
- An entry without a port matches the host on port 21 only (and URLs
  without a port); list other ports explicitly, e.g.
  `data.example.org:2121`.
- Entries with user information, a path, whitespace or control characters
  inside, or an empty, invalid or zero port (e.g. `ftp.example.org:`)
  match nothing;
  the filer logs an error, once per run, with their number (not their
  text).

If `TESK_FTP_USERNAME` and `TESK_FTP_PASSWORD` are set, but
`TESK_FTP_HOSTS` is not (or has no entries), the credentials are sent to no
host: the filer logs in anonymously and logs an error, once per run, that
says to set `TESK_FTP_HOSTS` or to use a `.netrc` file. Log messages contain
neither the credentials nor the user information of URLs.

### S3

`s3://<bucket>/<key>` URLs are transferred with boto3, which reads its
endpoint and credentials from `/aws/config` and `/aws/credentials`
(`AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`). The taskmaster mounts
them from the keys `config` and `credentials` of the Kubernetes secret that
`TESK_S3_SECRET_NAME` names (see [Taskmaster](taskmaster.md#environment-variables));
without it, the taskmaster gives the filer no S3 credentials (the two
variables still point at `/aws`, where no files exist). boto3 still looks
for credentials in the rest of its default chain, for example the
instance metadata of the node, as it did before when no secret was
mounted: block the instance metadata service for task pods (for example
with a network policy) unless every task may use the node's role. For
example, for an S3-compatible store:

```ini title="config"
[default]
endpoint_url = https://s3.example.org
```

```ini title="credentials"
[default]
aws_access_key_id = <key id>
aws_secret_access_key = <secret>
```

!!! warning "Every task gets the same S3 credentials"
    The filer of every task gets the secret, so every user who may create
    tasks can read and write whatever its keys reach. Give the keys only
    the buckets and rights that all of them may have, and prefer presigned
    (or otherwise per-task) HTTPS URLs in the tasks' inputs and outputs:
    they need no S3 credentials.

Directory inputs download every object below the URL's key prefix (all
pages of the listing, also beyond 1000 objects), keeping the paths below
it. Objects whose local path would not be below the input's directory (e.g.
keys with `..` segments) are skipped with a warning; keys that end with `/`
(folder markers) create their directory.

The bucket must exist. Outputs are uploaded with a `Content-Type` guessed
from the file name. Checksums are calculated and validated only where the
S3 API requires them (`AWS_REQUEST_CHECKSUM_CALCULATION` and
`AWS_RESPONSE_CHECKSUM_VALIDATION` set to `WHEN_REQUIRED`), for stores that
don't support the newer checksums.

Only `s3://` URLs use S3. The bucket is the URL's host part, taken as
written, so bucket names may contain `s3` (e.g. `s3://mys3data/out.txt`).
`http(s)://` URLs are transferred over HTTP, even if they point to an S3
endpoint (e.g. `https://mybucket.s3.amazonaws.com/file.txt`); to use S3 for
them, rewrite them as `s3://mybucket/file.txt`.

### Shared volume (`file:`)

With `file:` URLs, the filer copies files between the task's volume and a
volume shared with the nodes or other services, e.g. a PVC that a workflow
engine also mounts. The protocol is off unless the taskmaster has these
environment variables, which it passes on to the filer:

| Variable | Description |
|---|---|
| `HOST_BASE_PATH` | Absolute base path of the shared volume in the URLs. The path of every `file:` URL must be absolute and, after resolving `..` segments, be this path or below it, e.g. `/tmp/a` for `/tmp`, but not `/tmp2/a` or `/tmp/../a`. |
| `CONTAINER_BASE_PATH` | Path where the filer mounts the shared volume; neither in nor around `/tesk/task` (the taskmaster fails with an error otherwise). |
| `TRANSFER_PVC_NAME` | Name of the PVC of the shared volume. |

A URL `file://<HOST_BASE_PATH>/a/b` refers to `<CONTAINER_BASE_PATH>/a/b`
in the filer: with `HOST_BASE_PATH=/tmp` and `CONTAINER_BASE_PATH=/transfer`,
`file:///tmp/a/b` is `/transfer/a/b`. TESK's Helm chart sets these with `transfer.active` (see
[Configuration](https://tesk.readthedocs.io/en/latest/configuration/) in the
TESK documentation).

Directories are copied recursively. A directory copied to one that exists
is merged into it: subdirectories that exist on both sides are merged, and
files that exist on both sides replaced. Directories that exist keep their
own mode (their metadata isn't copied). Links in the existing directory,
and the destination itself if it is a link, are replaced by the copied file
or directory, not followed. A file that meets a directory of its name fails
the copy.

## Credentials from `.netrc`

If the taskmaster has the environment variable `NETRC_SECRET_NAME`, it mounts
the key `.netrc` of that Kubernetes secret into the filer as
`/opt/home/.netrc`, and sets `HOME` to `/opt/home`. The filer then uses it
for FTP, and for HTTP(S) with the hosts in `TESK_HTTP_HOSTS`, as described
above. TESK's Helm chart creates such a
secret with `ftp.netrcSecret`. A `.netrc` file has one entry per host, or
per host and port:

```text
machine ftp.example.org
login <user>
password <password>

machine data.example.org:2121
login <user>
password <password>
```

A `default` entry is never used.

For FTP, an entry without a port is used for port 21 only. If
`TESK_HTTP_HOSTS` names the host, its entry is used for FTP only if
`TESK_FTP_HOSTS` lists the server, too (see [FTP](#ftp)).

For HTTP(S), an entry without a port is used for every port that
`TESK_HTTP_HOSTS` lists for the host (see [Credentials](#credentials)).

## Pod security

The taskmaster runs the filer with these security settings by default,
which meet the `restricted`
[Pod Security Standard](https://kubernetes.io/docs/concepts/security/pod-security-standards/):

- Pod: `runAsNonRoot: true` (the filer image runs as user 100; a filer
  image of your own needs a numeric `USER` other than 0, or `runAsUser`)
  and the `RuntimeDefault` seccomp profile.
- Container: no privilege escalation, all capabilities dropped, and a
  read-only root filesystem; `/tmp` is a writable `emptyDir` (limited only
  by an `ephemeral-storage` limit, e.g. in `FILER_RESOURCES`; or the shared
  volume, if `CONTAINER_BASE_PATH` is `/tmp`), and the filer writes only to
  its volumes.
- No service account token (`automountServiceAccountToken: false`): the
  filer doesn't use the Kubernetes API.

The settings `FILER_POD_SECURITY_CONTEXT` and `FILER_SECURITY_CONTEXT` of
the taskmaster replace the pod's and the container's security context
(JSON objects with the fields of Kubernetes' `PodSecurityContext` and
`SecurityContext`); `{}` leaves one out. For example, to run the filer as
user 1000 with group 1000 on the task's volume, set
`FILER_POD_SECURITY_CONTEXT` to
`{"runAsNonRoot": true, "runAsUser": 1000, "fsGroup": 1000, "seccompProfile": {"type": "RuntimeDefault"}}`
(repeat the defaults that you want to keep). On OpenShift, the defaults
work with the `restricted-v2` security context constraint, which assigns
the user and the `fsGroup`.

Without an `fsGroup`, user 100 can write to the task's volume only if its
root is writable for everyone, as with the `local-path` storage of kind.
On CSI volumes whose root belongs to root (e.g., CephFS, Ceph RBD or
Cinder), the filer then fails with `PermissionError` in its log and the
task ends with `SYSTEM_ERROR`: set `FILER_POD_SECURITY_CONTEXT` to
`{"runAsNonRoot": true, "runAsUser": 100, "fsGroup": 100, "seccompProfile": {"type": "RuntimeDefault"}}`,
and give the executors' pods the same `fsGroup`, so that they can write
their outputs too. This needs a CSI driver that applies `fsGroup`
(`fsGroupPolicy: File`, e.g., Rook's CephFS driver by default). Not on
OpenShift with `restricted-v2`, which assigns them itself.

### Resources

The filer's container requests 100m CPU and 128Mi memory, and is limited
to 1 CPU and 512Mi, so that namespaces with a `ResourceQuota` on
`limits.cpu` or `limits.memory` accept its pods. The filer streams its
transfers to and from the task's volume, so its memory doesn't grow with
the size of the inputs and outputs: its peak resident memory was about
60 MiB for a 2 GiB HTTP input (measured locally for 0.12.0); S3 transfers
buffer up to some ten parts of 8 MiB more.

The taskmaster's setting `FILER_RESOURCES` replaces these resources (a
JSON object with the fields of Kubernetes' `ResourceRequirements`; repeat
the defaults that you want to keep), and `{}` leaves them out, so that a
`LimitRange` of the namespace applies, if any (as with earlier releases); see
[Taskmaster](taskmaster.md#environment-variables). For example, for a
`LimitRange` whose maximum CPU is 500m, or that limits the ratio of limits
to requests to 2, set it to
`{"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "500m", "memory": "512Mi"}}`.

Filer pods have the labels `app.kubernetes.io/component: filer` and
`app.kubernetes.io/part-of: tesk`. They need no incoming connections, and
outgoing ones only to DNS and to the storage of the tasks' inputs and
outputs. A `NetworkPolicy` (with a network plugin that enforces it) can
limit them to that. This example allows DNS to the cluster's DNS pods in
`kube-system`, and HTTPS to every IPv4 and IPv6 address outside the private
and link-local ranges (which also excludes the cluster's own networks in
most clusters); adjust the DNS pods' namespace and labels to your cluster,
and the ports and address ranges to the protocols and storage you use, e.g.
port 21 and the server's passive ports for FTP, or the address of an S3
store in the cluster:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: tesk-filer
  namespace: <namespace of the tasks>
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/component: filer
      app.kubernetes.io/part-of: tesk
  policyTypes: [Ingress, Egress]
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
          podSelector:
            matchLabels:
              k8s-app: kube-dns
      ports:
        - {protocol: UDP, port: 53}
        - {protocol: TCP, port: 53}
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except: [10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16]
        - ipBlock:
            cidr: ::/0
            except: [fc00::/7, fe80::/10]
      ports:
        - {protocol: TCP, port: 443}
```
