# Upgrading

Changes that operators must act on when they upgrade the taskmaster and the
filer. Upgrade both images together: the taskmaster passes the settings on
to the filer.

## Unreleased

### S3 secret only when named

The taskmaster mounts the S3 secret into the filer only if
`TESK_S3_SECRET_NAME` names it, and mounts the secret of that name
([#185](https://github.com/elixir-cloud-aai/tesk-core/issues/185)).
Earlier taskmasters mounted the secret `aws-secret` into the filer of every
task whenever it existed in the namespace, also one created for another
purpose. Without `TESK_S3_SECRET_NAME`, the taskmaster now gives filers no
S3 credentials, and `s3://` inputs and outputs fail (unless boto3 finds
credentials elsewhere, see [Filer](filer.md#s3)).

Tasks that started before the upgrade keep their old taskmaster, which
still mounts `aws-secret` into the filers that it creates, also into the
outputs filer at the end of the task. If such a secret exists for another
purpose, the exposure ends only when those tasks have finished: let them
finish or cancel them, and check that no filer job of theirs is left
(`kubectl get jobs` in TESK's namespace) before you remove or rename the
secret.

To keep S3, set `TESK_S3_SECRET_NAME` before you upgrade. TESK's Helm chart
sets it to `aws-secret` for `storage: s3` in the chart release after 0.5.2,
with [TESK#369](https://github.com/elixir-cloud-aai/TESK/pull/369): with
the chart, upgrade the chart to that release first, as chart 0.5.2 and older
have no value for it. Without the chart, set the TESK API's property
`tesk.api.taskmaster.environment.TESK_S3_SECRET_NAME` yourself, for example
to `aws-secret` (environment variable
`TESK_API_TASKMASTER_ENVIRONMENT_TESK_S3_SECRET_NAME`). Earlier taskmasters
ignore the variable, so it can be set first. Deployments without S3 need no
changes.

The secret stays an optional volume: if no secret of that name exists, the
filer starts with an empty `/aws`, and its `s3://` transfers fail for lack of
credentials. Check the name when you set it.

### `.netrc` credentials over HTTP(S) only for listed hosts

The filer sends credentials from the `.netrc` file (`NETRC_SECRET_NAME`)
over HTTP(S) only to the hosts in the new setting `TESK_HTTP_HOSTS`, and
never those of the file's `default` entry
([#183](https://github.com/elixir-cloud-aai/tesk-core/issues/183)). Before,
it sent the `default` entry to every HTTP(S) host without an entry of its
own, also after redirects, so any user who may create tasks could have it
sent to a host of their own. Over FTP, the `default` entry is no longer
used, either (see [the next
section](#no-default-entry-of-netrc-over-ftp)). Deployments without a
`.netrc` file need no changes.

**If your `.netrc` file has a `default` entry, treat its password as
exposed** to every user who could create tasks. First replace the entry with
entries for your HTTP(S) hosts and FTP servers, then change the password, in
this order: tasks that started before the upgrade still run earlier filers,
which would send the new password of a `default` entry, too.

If tasks use HTTP(S) with credentials from the file:

1. Give each HTTP(S) host its own `machine` entry, in lower case, also those
   that used the `default` entry.
2. Set `TESK_HTTP_HOSTS` to these hosts (see
   [Filer](filer.md#credentials)), for example
   `data.example.org,store.example.org:8443`. An entry stands for HTTPS, and
   without a port for port 443; plain HTTP needs an entry such as
   `http://files.internal:8080`. Set the TESK API's property
   `tesk.api.taskmaster.environment.TESK_HTTP_HOSTS` (environment variable
   `TESK_API_TASKMASTER_ENVIRONMENT_TESK_HTTP_HOSTS`). TESK's Helm chart has
   no value for it yet: add the variable to the TESK API's deployment
   yourself, and check that it is still there after each `helm upgrade`.
   Earlier taskmasters ignore it, so it can be set first.
3. If tasks also use one of these hosts over FTP with its entry, list it in
   `TESK_FTP_HOSTS`, too, with the port if it isn't 21 (see [the next
   section](#no-default-entry-of-netrc-over-ftp)); otherwise, its FTP logins
   become anonymous.

Without it, such transfers get no credentials, so most servers refuse them
(for example with status 401). For a host with an entry of its own, the
filer logs an error that names `TESK_HTTP_HOSTS`; for one that used the
`default` entry, it doesn't.

The filer reads the credentials for HTTP(S) only from `$HOME/.netrc`
(`/.netrc` if `HOME` is unset), as for FTP. Filer images of your own that
set the variable `NETRC`, or have a file `~/_netrc`, need the file there
instead.

Credentials now also go only to the scheme, host and port of the task's
URL. A host that is reached by a redirect no longer gets the credentials of
its own `.netrc` entry; use its URL in the task instead.

### No `default` entry of `.netrc` over FTP

The filer no longer uses the `default` entry of the `.netrc` file
(`NETRC_SECRET_NAME`) for FTP
([#188](https://github.com/elixir-cloud-aai/tesk-core/issues/188)). Before,
any FTP server without an entry of its own got it, so any user who may
create tasks could have it sent to a server of their own: treat its
password as exposed and change it, as described in the section above.

Give each FTP server that used the `default` entry its own `machine` entry,
with the host as written in the tasks' URLs, and with the port if it isn't
21 (for example `machine ftp.example.org:2121`). Without one, the filer uses
`TESK_FTP_USERNAME` and `TESK_FTP_PASSWORD` if `TESK_FTP_HOSTS` lists the
server, and otherwise logs in anonymously, so transfers that need a login
fail. While the file has a `default` entry, the filer logs an error that
names each server that gets no credentials.

If tasks use a host over both FTP and HTTP(S), with credentials from the
file, list it in both `TESK_FTP_HOSTS` and `TESK_HTTP_HOSTS`: once
`TESK_HTTP_HOSTS` names a host, its entry is sent over FTP, which is
unencrypted, only if `TESK_FTP_HOSTS` lists it, too. TESK's Helm chart sets
`TESK_FTP_HOSTS` from `ftp.hosts`. Other entries need no listing.

### Stricter HTTP(S) redirects

The filer refuses some redirects that it used to follow (see
[Redirects](filer.md#redirects)), and fails the input or output with an
error that says why:

- From `https` to `http`: use a server that stays on HTTPS, or, if you
  accept an unencrypted transfer, the `http` URL in the task.
- Uploads with status 301, 302 or 303. Such outputs were lost before, often
  while the task reported success. Use the final URL in the task, or have
  the server answer with 307 or 308.
- More than 10 in a row (before, 30).

### Tasks wait when a storage quota is full

When a `ResourceQuota` had no room for the PVC of a new task, the task ended
in `SYSTEM_ERROR` seconds after it started
([#196](https://github.com/elixir-cloud-aai/tesk-core/issues/196)). It now
waits until the quota has room, for up to `TESK_MAX_QUEUE_SECONDS`, or
forever if that isn't set; only a PVC that alone is larger than the quota
allows still ends the task at once (see
[When a storage quota is full](taskmaster.md#when-a-storage-quota-is-full)).
If you set `TESK_MAX_QUEUE_SECONDS`, check that it leaves enough time for
storage, too: finished tasks free theirs only after `TASK_TTL_SECONDS`. If
the namespace also has a quota on pods, CPU or memory, set it: the pods of
waiting tasks count against that quota, and can keep running tasks from
getting theirs. This needs no new permission.

### PVCs go with their task

The task's PVC is now owned by the taskmaster's job, like its filer and
executor jobs, so deleting that job, by hand or after `TASK_TTL_SECONDS`,
frees the PVC too, also the PVC of a taskmaster that failed unexpectedly or
that `KEEP_FAILED_PVC` keeps (see
[Deleting finished tasks](taskmaster.md#deleting-finished-tasks);
[#179](https://github.com/elixir-cloud-aai/tesk-core/issues/179)). This
needs no new permission. The PVC of a finished task still stays
`Terminating`, and counts against a storage quota, until the task's jobs
are deleted (see [What it does](taskmaster.md#what-it-does) for why, and
for `TASK_TTL_SECONDS` in namespaces with a storage quota).

With both `KEEP_FAILED_PVC` and `TASK_TTL_SECONDS` set, a kept PVC, and
its files, now go with the task after the TTL, where they used to stay
until you deleted them. To keep them longer, before the TTL has passed,
copy the files out, or delete the task's job with `kubectl delete job
<task> --cascade=orphan`, which keeps the task's jobs and PVC without an
owner, for you to delete by hand; or raise the TTL for later tasks.

PVCs of tasks that started before the upgrade have no owner, and the TTL
applies only to tasks that started with it. To list the PVCs, with
whether they are being deleted and their owner (those of tasks are named
`task-<id>-pvc`):

```bash
NAMESPACE=tesk
kubectl get pvc -n "${NAMESPACE}" -o \
  custom-columns='NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,OWNER:.metadata.ownerReferences[0].name'
```

To free the PVC of a finished task, delete the task: its taskmaster's job
(named as the PVC, without `-pvc`), the jobs labelled with the task, which
Kubernetes deletes with it unless the job is gone already, and the PVC, if
the taskmaster didn't delete it. The task disappears from the TESK API.

The commands (for Bash) skip a task whose taskmaster's job exists and
hasn't ended, as deleting a running task would stop it; for a task whose
taskmaster's job is gone already, they delete what is left:

```bash
NAMESPACE=tesk
TASK=task-0123abcd
ENDED=no
if STATE="$(kubectl get job "${TASK}" -n "${NAMESPACE}" \
  -o jsonpath='{.status.conditions[?(@.status=="True")].type}' 2>&1)"; then
  # The conditions of the taskmaster's job that hold: none while it runs
  grep -qwE 'Complete|Failed' <<<"${STATE}" && ENDED=yes
else
  # Only a job that is gone; other errors (e.g. Forbidden) skip the task
  grep -q '(NotFound)' <<<"${STATE}" && ENDED=yes
fi
if [ "${ENDED}" != yes ]; then
  echo "${TASK} is running, or its job can't be read: not deleted (${STATE})"
else
  kubectl delete job "${TASK}" -n "${NAMESPACE}" --ignore-not-found
  kubectl delete job -n "${NAMESPACE}" -l "taskmaster-name=${TASK}" --ignore-not-found
  kubectl delete pvc "${TASK}-pvc" -n "${NAMESPACE}" --ignore-not-found --wait=false
fi
```

### Output URLs with `#` or `?`

The filer fails S3, FTP and `file:` outputs (also those without a scheme)
whose URL has `#` or `?`, before anything of them is uploaded, and the task
fails ([#192](https://github.com/elixir-cloud-aai/tesk-core/issues/192); see
[Names in outputs](filer.md#names-in-outputs), also for an exception). Before,
the URL's path ended at that character: `s3://bucket/what?.txt` landed at the
key `what`, where it could overwrite another output, and the task succeeded.
For FTP `FILE` outputs and URLs without a scheme, the same goes for `;` in the
last segment, unless it starts the transfer type of an FTP URL (e.g.
`;type=i`).

Give such outputs other URLs. A query had no effect on `FILE` outputs, so
leave it out: `s3://bucket/a.txt` instead of `s3://bucket/a.txt?region=x`.
HTTP(S) outputs are taken as before.

## 0.13.0

### Tasks whose pods can't be created end

A job whose pod Kubernetes refuses to create (e.g. an invalid pod, or one
above a `LimitRange`'s maximum) used to wait forever, and its task stayed
`RUNNING` ([#169](https://github.com/elixir-cloud-aai/tesk-core/issues/169)).
The taskmaster now reads the job's `FailedCreate` events: a refusal that
waiting can't resolve ends the task at once with `SYSTEM_ERROR`, with
Kubernetes' message in the taskmaster's log (the task's system logs); other
refusals, e.g. a used-up quota, wait up to `TESK_MAX_QUEUE_SECONDS`, if
set, which now covers jobs without pods too (see [What it
does](taskmaster.md#what-it-does)).

This needs a new permission: `list` on `events` (core API group) in the
namespace of the tasks. Add it to your taskmaster role:

```yaml
- apiGroups: [""]
  resources: [events]
  verbs: [list]
```

TESK's Helm chart doesn't grant it yet. Without it, the taskmaster logs a
warning ("Can't read the events of job ...") and ends a job without pods
only after `TESK_MAX_QUEUE_SECONDS`, if set, without Kubernetes' message;
it doesn't fail otherwise. Without both, a task whose pod Kubernetes
refuses still waits forever, as before.

### Resources of the filer

The filer's pods now have resource requests (100m CPU, 128Mi memory) and
limits (1 CPU, 512Mi memory) by default, so that namespaces with a
`ResourceQuota` on `limits.cpu` or `limits.memory`, which refuse
containers without limits, accept them (see
[Resources](filer.md#resources)). Before, they had none, unless
`FILER_RESOURCES` set them, so a `LimitRange` of the namespace applied.
Settings of `FILER_RESOURCES` are kept. If a `LimitRange` of your
namespace refuses the defaults (e.g. a maximum CPU below 1, or a maximum
ratio of limit to request below 10 for CPU or 4 for memory), set
`FILER_RESOURCES` to resources that it accepts, or to `{}` for the old
behaviour. `FILER_RESOURCES` now also refuses resources that a container
can't have, quantities that aren't valid and requests above their limits,
with an error in the taskmaster's log,
and keeps the default; before, the API server refused each filer pod.
The TESK API passes its environment variable
`TESK_API_TASKMASTER_ENVIRONMENT_FILER_RESOURCES` on to the taskmaster as
`FILER_RESOURCES`; TESK's Helm chart sets it from `tesk.filer.resources`
(in the chart release after 0.4.0, with
[TESK#331](https://github.com/elixir-cloud-aai/TESK/pull/331)).

### Executors get a limit for each resource they request

An executor gets a limit for each resource that it requests without one,
also when other resources have limits; before, only an executor without
any limits got its requests as limits. The TESK API sets the CPU limit of
`cpu_cores` only, so an executor with `cpu_cores` and `ram_gb` had no
memory limit, and in a namespace with a default memory limit
(`LimitRange`) below its `ram_gb`, its pod was invalid and the task ran
forever (see [Taskmaster](taskmaster.md#what-it-does)).

**`ram_gb` is now a hard memory limit for tasks that also set
`cpu_cores`**, as it already was for tasks that set only `ram_gb`. Before,
such executors had no memory limit (or the namespace's default limit, if
it was higher), so a task that used more memory than its `ram_gb` could
still complete; now Kubernetes stops its executor when it goes over
(`OOMKilled`, exit code 137), and the task ends with `EXECUTOR_ERROR`. Tell
your users to request the memory that their tools need at their peak.
Such executors also count their memory against a `ResourceQuota` on
`limits.memory` with their request instead of the namespace's default.

To upgrade:

1. Before you switch the images, find tasks that set `cpu_cores` and
   `ram_gb` and use more memory than their `ram_gb` (e.g., the peak memory
   of their executor pods in your monitoring), and ask their users to raise
   `ram_gb` to that peak.
2. Switch the taskmaster and the filer to 0.13.0 together.
3. Afterwards, look for executors that end with `OOMKilled` (exit code 137)
   in tasks with `EXECUTOR_ERROR`, and have those tasks resubmitted with a
   higher `ram_gb`. Look regularly, before `TASK_TTL_SECONDS` (if set)
   deletes the tasks' jobs and pods. This query prints the task, the
   executor's number and the pod of each executor with a container that
   was stopped as `OOMKilled`, also if it was restarted; the labels
   `job-type`, `taskmaster-name` and `executor-no` that the TESK API sets
   are on the executors' jobs, not on their pods, so it matches the pods to
   their jobs:

    ```bash
    kubectl get jobs,pods -n <namespace> -o json | jq -r '
      (.items
        | map(select(.kind == "Job" and .metadata.labels["job-type"] == "executor"))
        | map({key: .metadata.name, value: .metadata.labels})
        | from_entries) as $executors
      | .items[]
      | select(.kind == "Pod")
      | $executors[.metadata.labels["batch.kubernetes.io/job-name"]
          // .metadata.labels["job-name"] // ""] as $job
      | select($job != null)
      | select(any(.status.containerStatuses[]?;
          .state.terminated.reason == "OOMKilled"
          or .lastState.terminated.reason == "OOMKilled"))
      | [$job["taskmaster-name"], $job["executor-no"], .metadata.name]
      | @tsv'
    ```

## 0.12.0

### Compatibility

- **TESK API with TES 1.1**: this release pairs with the TESK API release
  that implements TES 1.1 (see
  [tesk-api#137](https://github.com/elixir-cloud-aai/tesk-api/issues/137);
  not released yet), which passes `path_prefix` on outputs to the
  taskmaster. Outputs without `path_prefix` work as before, also with older
  TESK API releases.
- **Upgrade order**: the taskmaster and the filer first, both to this
  release, then the TESK API. Tasks started meanwhile by the new TESK API
  run with the old images, which fail wildcard outputs with `path_prefix`
  or put their matches in the wrong place.
- **`ignore_error`**: the taskmaster goes on after a failed executor whose
  job has the annotation `ignore-error: "true"` (see
  [Taskmaster](taskmaster.md#what-it-does)), which a TESK API release that
  accepts `executors[].ignore_error: true` sets
  ([tesk-api#159](https://github.com/elixir-cloud-aai/tesk-api/issues/159)).
  Older taskmasters ignore the annotation and stop at the failure. Upgrade
  the taskmaster before the TESK API.
- **Output file logs**: the outputs filer prints the uploaded files, and
  the taskmaster stores them as the annotation `output-file-logs` of the
  outputs filer's job (see
  [Taskmaster](taskmaster.md#what-it-does)), which a TESK API release
  reports as `logs[].outputs`
  ([tesk-api#160](https://github.com/elixir-cloud-aai/tesk-api/issues/160)).
  Both images must be of this release; with an older filer or taskmaster,
  tasks run as before, without the annotation (a new taskmaster with an
  older filer logs the warning `Can't read the output file logs` for each
  task with outputs). No new permissions are needed.
- **Labels of the filer jobs**: the inputs and outputs filers' jobs have
  the label `taskmaster-name: <task>`, as the executor jobs have (see
  [Taskmaster](taskmaster.md#what-it-does)), so that the TESK API can
  select the filer jobs of the tasks it lists
  ([tesk-api#177](https://github.com/elixir-cloud-aai/tesk-api/issues/177)).
  Jobs of tasks started by older taskmasters don't have it. The label is
  set when the job is created, so no new permissions are needed.
  Selectors on `taskmaster-name` alone now also match the filer jobs; tell
  the executor jobs apart by `job-type: executor`, which the filer jobs
  don't have.
- **Upgrade order for the filer job labels**: this taskmaster needs a
  TESK API that includes
  [tesk-api#183](https://github.com/elixir-cloud-aai/tesk-api/pull/183),
  which selects a single task's executor jobs by
  `taskmaster-name=<task>,job-type=executor`. Deploy that TESK API first,
  then this taskmaster (see "Upgrade order for filer labels" in the TESK
  API's upgrade notes): switch the taskmaster image only once no older
  TESK API replica serves requests. If the new TESK API also passes
  `path_prefix` on outputs (TES 1.1, see "Upgrade order" above), it must
  not start tasks with the old taskmaster either, so switch both in one
  deployment with the `Recreate` strategy: the old TESK API stops before
  the new one, which starts tasks with the new taskmaster only. Otherwise,
  a second deployment after the TESK API's rollout also works. Older TESK
  API releases read a single
  task's jobs (`GET /tasks/{id}` and cancel) by `taskmaster-name` alone
  and take every job without `job-type` as the outputs filer. With this
  taskmaster, that is the inputs filer until the outputs filer exists, so
  `GET /tasks/{id}` can differ from `GET /tasks`: e.g. a task whose
  ignored executor failure stopped it before the outputs filer could
  report `COMPLETE` instead of `SYSTEM_ERROR`, and a failed inputs filer
  gives `SYSTEM_ERROR` while the taskmaster still cleans up.
- **Names in directory outputs**: S3 and FTP `DIRECTORY` outputs with a
  file or directory whose name has `#`, `?`, a tab or a line break (or
  `;`, for FTP) below them now fail, uploading nothing, where older filers
  uploaded such files to truncated or changed keys or paths and reported
  success (see [Names in outputs](filer.md#names-in-outputs)). So do
  names that aren't valid UTF-8, which failed after the other files were
  uploaded, and directories below them that the filer can't read. The same
  goes for these characters in matches of outputs with wildcards (other
  than HTTP(S); before, only `#` and `?` failed them; `;` also for URLs
  without a scheme), and for such names below matched directories. Tasks
  that write such names should rename them.

### Hardened filer pods

The filer's pods now run with a restricted security context: as a non-root
user, with the `RuntimeDefault` seccomp profile, without privilege
escalation and capabilities, and with a read-only root filesystem (with a
writable `/tmp`); they also have the labels
`app.kubernetes.io/component: filer` and `app.kubernetes.io/part-of: tesk`
(see [Pod security](filer.md#pod-security)). The filer image has run as
user 100 for a long time, and it writes only to its volumes, so this needs
no change in most deployments. If filer pods fail to start (e.g.
`CreateContainerConfigError` because a policy of the cluster sets a
different user) or can't write a task's volume, set
`FILER_POD_SECURITY_CONTEXT` or `FILER_SECURITY_CONTEXT` in the
taskmaster's environment (see
[Environment variables](taskmaster.md#environment-variables)); `{}` restores
the old behaviour for one of them. `FILER_RESOURCES` newly sets the filer's
resource requests and limits. TESK's Helm chart doesn't have values for
these settings yet: the TESK API passes its environment variable
`TESK_API_TASKMASTER_ENVIRONMENT_<NAME>` on to the taskmaster as `<NAME>`.

### FTP credentials by reference

Set `TESK_FTP_SECRET_NAME` in the taskmaster's environment to the name of
the secret with the FTP credentials (keys `username` and `password`; with
TESK's Helm chart, the value of `ftp.classicFtpSecret`, or the chart's
full name followed by `-ftp` if that is null; see
`kubectl get secrets --namespace <namespace>`). The filer's jobs then reference
that secret instead of holding the credentials as values (see
[FTP](filer.md#ftp)). Without it, they hold them as before, and the
taskmaster logs a warning for each task with FTP credentials.

### Outputs with wildcards and `path_prefix`

Outputs whose `path` has wildcards and that have a `path_prefix` (TES 1.1)
are now expanded in the filer for every scheme, each match uploaded below
the output's URL (see
[Outputs with wildcards](filer.md#outputs-with-wildcards)). The taskmaster
mounts such an output at the pattern's deepest directory without wildcards,
and refuses patterns with wildcards in their first component (`/*.txt`; see
[What it does](taskmaster.md#what-it-does)). Older taskmasters and filers
fail such outputs or put their matches in the wrong place, so a TESK API
that passes `path_prefix` needs this release of both images.

### `SIGTERM` stops the jobs of a cancelled task

On `SIGTERM`, the taskmaster now checks whether its task was cancelled; if
so, it stops the task's running jobs, deletes the PVC (unless
`KEEP_FAILED_PVC` keeps it) and exits with code 0, instead of exiting with
code 143 and keeping the jobs. A taskmaster pod that started just before
the TESK API cancelled its task, and that Kubernetes then stopped (the TESK
API sets `activeDeadlineSeconds: 1` on the job), no longer leaves its
executor running (see [What it does](taskmaster.md#what-it-does)). Other
`SIGTERM`s (e.g. a node drain) keep the jobs, as before. The deployment
needs no change: the check uses the same `get` on `jobs` as the other
checks for cancellation.

## 0.11.0

### Compatibility

- **TESK API 1.2.0 or later**, which derives a task's state from all of
  its jobs and reads the conditions `Failed` and `FailureTarget` (see
  [Upgrade order](#upgrade-order)).
- **TESK's Helm chart 0.3.0 or later**, which sets the new image tags and
  the settings below, and whose taskmaster role grants every permission
  this release needs (see [Permissions](#permissions)).
- **Kubernetes 1.23 or later** (`ttlSecondsAfterFinished` of jobs, for
  `TASK_TTL_SECONDS`). Jobs that Kubernetes marks `FailureTarget` (1.31 and
  later) count as failed. CI runs the end-to-end tests on Kubernetes 1.37.
- **Upgrade order**: the TESK API first, then the taskmaster and the filer,
  both to this release (the filer image must be of the same version as the
  taskmaster's; see below).

### New image tags

**Release images are now tagged without `v`**: `0.11.0`, and `latest` for
the highest release. Up to 0.10.6, they were tagged `v0.10.6` and so on;
those tags stay, but no `v0.11.0` exists. Set the tags in TESK's Helm chart
with `tesk.taskmaster.image.tag` and `tesk.filer.image.tag` (e.g. `0.11.0`),
or use chart 0.3.0, whose defaults have the new form.

A wrong tag doesn't fail the task: a taskmaster pod that can't pull its
image is timed out neither by `--pod-timeout` nor by
`TESK_MAX_QUEUE_SECONDS`, which the taskmaster itself applies, so the task
stays `QUEUED` without an error. After the upgrade, check that new tasks
start, e.g. with `kubectl get pods --namespace <namespace>`
(`ErrImagePull` or `ImagePullBackOff` for a wrong tag). A filer image with a
wrong tag is timed out (see
[Pods that can't start time out](#pods-that-cant-start-time-out)).

### Permissions

The taskmaster's service account needs these permissions in the namespace
of the tasks; the taskmaster role of TESK's Helm chart
(`charts/tesk/templates/common/taskmaster-rbac.yaml`) grants them, and
more. Deployments with their own role must grant them too:

| Resource | Verbs | For |
|---|---|---|
| `jobs` (`batch`) | `create`, `get`, `delete` | The task's jobs, their status, cancelling and deleting them; **new**: `get` also on its own job, for early cancellation (see below). |
| `jobs` (`batch`) | `patch` | **New**: failing a job whose pod can't start, and the TTL of its own job (see below). |
| `pods` | `list` | The pods of a job, to time out pods that can't start. |
| `persistentvolumeclaims` | `create`, `get`, `delete` | The task's volume. |

Roles that already let the taskmaster run tasks have the `get`. Without
`patch` on `jobs`, the taskmaster logs an error each time and acts as up
to 0.10.6: it deletes a job whose pod can't start instead of failing and
keeping it (the TESK API then reports `SYSTEM_ERROR`, not
`EXECUTOR_ERROR`), and runs the task without a TTL.

### The filer mounts task paths below `/tesk/task`

The filer's pod used to mount the task's volumes, inputs and outputs at the
task's paths; now it mounts them below `/tesk/task` (see
[Filer](filer.md#task-paths-in-the-filer)). Executors still see the task's
paths. The taskmaster and filer images must now be of the same version.
`CONTAINER_BASE_PATH` must be outside `/tesk/task` and not contain it
(TESK's Helm chart uses `/transfer`). The filer pod no longer mounts a
service account token, and the filer image's entrypoint is the absolute
path `/usr/bin/filer`.

### Outputs can't contain symbolic links

The filer used to follow symbolic links in outputs, resolving them in its
own container. Now it fails an output whose path goes through a link, or a
directory output with a link anywhere below it, and logs why (see
[Filer](filer.md#symbolic-links-in-outputs)); the task fails. Executors
that leave links in their outputs must copy the targets instead (e.g.
`cp -L`). The outputs filer mounts the task's paths read-only.

### Tasks that can't be scheduled can time out

A task whose pod the scheduler can't place, e.g. because it asks for more
CPU or memory than any node has, waited forever as `QUEUED`. The new
setting `TESK_MAX_QUEUE_SECONDS` ends such a task after that many seconds
with `SYSTEM_ERROR`, and logs why (see
[Taskmaster](taskmaster.md#what-it-does)). It is unset by default: tasks
wait as before. An executor whose pod can't be scheduled in time has its
job deleted; the TESK API reports that as `SYSTEM_ERROR` from the release
that derives the task state from all jobs of a task
([tesk-api#104](https://github.com/elixir-cloud-aai/tesk-api/issues/104)).
TESK API 1.1 and earlier report a task whose later executor was deleted as
`COMPLETE`: set `TESK_MAX_QUEUE_SECONDS` only with a newer TESK API.

### Finished tasks can be deleted after a TTL

The taskmaster's job now owns the task's filer and executor jobs
(`ownerReferences`), so deleting it deletes them and their pods too. The
new setting `TASK_TTL_SECONDS` lets Kubernetes delete the taskmaster's job
that many seconds after it finished (see
[Taskmaster](taskmaster.md#deleting-finished-tasks)). It is unset by
default: nothing is deleted, as before. Deleted tasks disappear from the
TESK API (`ListTasks`, `GetTask`), as TESK keeps no database.

The taskmaster takes its job's name and UID from its pod's labels, and sets
the TTL with `patch` on `jobs`, which the role of TESK's Helm chart already
grants (`charts/tesk/templates/common/taskmaster-rbac.yaml`); deployments
with their own role must grant it too. Without it, the taskmaster logs an
error and runs the task without a TTL. Jobs of tasks that started before
the upgrade have no owner, and stay. The task's ConfigMap, and PVCs that
are kept, aren't deleted with the jobs; pick a TTL of hours rather than
seconds (see the linked section).

### One FTP connection per uploaded directory

The filer uploads a directory over a single FTP connection; before, it
connected and logged in again for each file and subdirectory, which FTP
servers that limit connections or logins could refuse. Nothing to change.

### Streamed HTTP downloads, S3 directory inputs, merged `file:` copies

Nothing to change:

- The filer streams HTTP(S) inputs to disk instead of holding them in
  memory whole, so the filer's memory no longer limits the size of inputs,
  and reads only the start of error responses for its log (see
  [HTTP(S)](filer.md#https)).
- S3 directory inputs skip, with a warning, objects whose keys would place
  them outside the input's directory (e.g. with `..` segments), and create
  the directories of folder markers (keys that end with `/`). They also
  download objects beyond the first 1000 of the listing, which were
  missing before (see [S3](filer.md#s3)).
- `file:` directories copied into existing ones now merge subdirectories
  that exist on both sides at any depth, instead of failing; directories
  that exist keep their mode, and links in them are replaced (see
  [Shared volume](filer.md#shared-volume-file)).

### Filers run only when they have something to stage

The taskmaster runs the inputs filer (`<task>-inputs-filer`) only for tasks
with inputs, and the outputs filer (`<task>-outputs-filer`) only for tasks
with outputs; before, both ran for every task with inputs, outputs or
volumes. Tasks have fewer jobs and pods, and start and end sooner. Nothing
to change, unless your own tools expect both filer jobs of a task.

### PVCs of failed and cancelled tasks are deleted

The taskmaster used to delete a task's PVC only after the outputs were
uploaded: tasks that failed or were cancelled left their PVC behind. Now
the taskmaster deletes the PVC whenever it stops because a job didn't
complete or the task was cancelled (see
[Taskmaster](taskmaster.md#what-it-does)). As for completed tasks,
Kubernetes frees the storage once the task's jobs are deleted. PVCs left
behind by earlier releases stay: list them with
`kubectl get pvc --namespace <namespace>`, and delete those of tasks that
have ended (`<task>-pvc`, where `<task>` is the task's ID).

To keep the earlier behaviour, e.g. to inspect the files of failed tasks,
set `KEEP_FAILED_PVC` to `true` in the taskmaster's environment: the TESK
API passes it on from its own variable
`TESK_API_TASKMASTER_ENVIRONMENT_KEEP_FAILED_PVC` (see
[Environment variables](taskmaster.md#environment-variables)), which TESK's
Helm chart will set from a value (elixir-cloud-aai/TESK#261). A PVC that the taskmaster can't delete (e.g. a role
without `delete` on `persistentvolumeclaims`) is now logged as an error,
also for a completed task, which no longer fails the taskmaster's pod.

### Early cancellation stops the task

A task cancelled while its taskmaster's pod was pending, or before the pod
existed, used to run to its end, although the TESK API reported it as
`CANCELED`: the TESK API labels only a running pod. The taskmaster now also
reads the cancel label of its own job from the Kubernetes API, and stops
before it creates any job. This needs `get` on `jobs` for the taskmaster's
service account, which the role of TESK's Helm chart grants
(`charts/tesk/templates/common/taskmaster-rbac.yaml`); deployments with their own
role must grant it too. Without it, the taskmaster logs an error ("Can't read
job ... to check for cancellation") and stops only on the pod's label, as
before. Only the label
`task-status: Cancelled` cancels a task now, not any label with the value
`Cancelled`; the TESK API sets this one.

### FTP credentials go only to configured hosts

The filer sends the FTP credentials of `TESK_FTP_USERNAME` and
`TESK_FTP_PASSWORD` only to the hosts in the new setting `TESK_FTP_HOSTS`
(see [Filer](filer.md#ftp)). Without it, it logs in to every FTP server
anonymously, and logs an error that says so.

To keep using these credentials, do one of the following before you
upgrade:

- Set `TESK_FTP_HOSTS` in the taskmaster's environment to the hosts of the
  FTP account, e.g. `ftp.example.org`. With TESK's Helm chart, set
  `ftp.hosts` (see
  [Configuration](https://tesk.readthedocs.io/en/latest/configuration/) in
  the TESK documentation).
- Or put the credentials into a `.netrc` file, with one entry per host (see
  [Credentials from `.netrc`](filer.md#credentials-from-netrc)).

Deployments without these credentials, or with a `.netrc` file, need no
change.

### HTTP(S) timeout

The filer's HTTP(S) requests now time out after 300 seconds without
progress (connecting, or waiting for the next part of a response or
upload); before, they could wait forever. Large files still work: the
timeout doesn't limit the whole transfer. For uploads, it also covers the
time a server takes to answer after the last byte (e.g., to check a large
file): raise it for such servers. To change it, set
`FILER_HTTP_TIMEOUT` (seconds) in the taskmaster's environment, e.g. with
TESK's Helm chart. Slow servers that take longer than that to start a
response now fail the transfer.

Also, HTTP error bodies in the filer's log are cut after 1000 characters,
and job manifests in the taskmaster's debug log show URLs without queries
and user info, and no FTP credentials.

### Cancellation, signals and settings

- A task cancelled before the taskmaster starts a job, between jobs, or
  before the outputs filer now also deletes the task's jobs that are still
  running, e.g. an executor that an earlier attempt of the taskmaster's pod
  started. Jobs that ended are kept. Deleting a job on cancellation times
  out (5 seconds to connect, 30 to answer, per attempt of the Kubernetes
  client), a job that is already gone is no error, and other errors are
  logged; before, they failed the taskmaster's pod and kept the PVC.
- `-p`/`--poll-interval` is now applied (before, jobs were polled every 5
  seconds regardless), and must be from 0.1 to 3600: other and
  non-numeric values now stop the taskmaster at start with a usage error
  (exit code 2). The TESK API doesn't pass it.
- On `SIGTERM`, the taskmaster logs an error, exits with code 143 and keeps
  the jobs; on `SIGINT`, it deletes the jobs it created, also when started
  through the `taskmaster` command (before, only as a script).
- The defaults of `--filer-name` and `--filer-version` are now
  `docker.io/elixircloud/tesk-core-filer` and `latest`. The TESK API
  passes both, so deployments are not affected.
- An empty `EXECUTOR_BACKOFF_LIMIT` or `FILER_BACKOFF_LIMIT` (e.g. a chart
  value left empty) now counts as unset, and an invalid one logs an error
  and is ignored; before, both stopped the taskmaster with an error.

Deployments through the TESK API need no change.

### Log levels

The taskmaster's `-d`/`--debug` (the chart value `tesk.debug`) now turns on
debug logging; before, it had no effect. Without it, the taskmaster logs
info messages, warnings and errors, as before. Its log lines, which were
the bare message, now start with a time stamp and the level (e.g.
`2026-11-09 21:05:00 INFO: ...`). The filer's time stamps now use the
24-hour clock (`2026-11-09 21:05:00` instead of `11/09/2026 09:05:00`).
Log parsers that match the start of the line may need to change.

With `-d`, the HTTP and S3 libraries (`urllib3`, `botocore`, `boto3`,
`s3transfer`) still log only warnings and errors, so that the debug log
shows the filer's own messages, which leave out URL queries and user info.
A missing `.netrc` file, the default, is no longer logged as an error for
every input and output. Nothing to change.

### FTP URLs with a port

The filer now connects to FTP URLs with a port (e.g.
`ftp://ftp.example.org:2121/data`); before, these failed. Credentials go to
such a URL (with a port other than 21) only from an entry with that port:
`machine ftp.example.org:2121` in `.netrc`, or `ftp.example.org:2121` in
`TESK_FTP_HOSTS`. A `.netrc` entry without a port (`machine
ftp.example.org`), as in existing files, and an entry of `TESK_FTP_HOSTS`
without a port are used for port 21 only; the `default` entry of `.netrc` is
used for every host and port. URLs without a port work as before. If your
tasks use FTP URLs with other ports, add entries with those ports.

### `.netrc` and the env credentials together

With a `.netrc` file, the filer used to ignore `TESK_FTP_USERNAME` and
`TESK_FTP_PASSWORD`, and logged in anonymously to hosts without an entry.
Now it uses them for hosts without an entry that are in `TESK_FTP_HOSTS`
(see [Filer](filer.md#ftp)). Entries of the `.netrc` file still win: one
for the host and port or for the host, and also a `default` entry, which
applies to every host. No change is needed, unless you listed hosts in
`TESK_FTP_HOSTS` that must still be accessed anonymously.

If the env credentials are set as well, but `TESK_FTP_HOSTS` is not, the
filer now logs an error about `TESK_FTP_HOSTS` when it logs in to a host
without an entry. Set `TESK_FTP_HOSTS`, or remove the env credentials if
the `.netrc` file has all you need. An empty `TESK_FTP_USERNAME` counts as
no credentials, with or without `.netrc`.

### Pods that can't start time out

Pending pods now time out (`--pod-timeout`) for more reasons than
`ImagePullBackOff`: also `ErrImagePull`, `InvalidImageName` and
`CreateContainerConfigError`, for init containers too, and also before the
pod has started (measured from its creation). Their job fails and is kept,
as described below. Pods that are pending for other reasons, e.g. waiting to
be scheduled, still wait; the taskmaster checks their pods once a minute.
No change is needed.

### Failed jobs are kept

- The taskmaster no longer deletes a job that
  failed. A job whose pod can't pull its image for longer than
  `--pod-timeout` is marked `Failed` (reason `DeadlineExceeded`) instead of
  being deleted, and a job with the condition `FailureTarget` (Kubernetes
  1.31 and later) counts as failed. The TESK API can then report the
  executor as failed (`EXECUTOR_ERROR`) and show its logs. Clean-up of
  finished jobs is up to the deployment, as before for jobs that failed.
- **Executors aren't retried by default.** Executor jobs get
  `backoffLimit: 0` unless the job or `EXECUTOR_BACKOFF_LIMIT` sets a limit.
  Before, Kubernetes' default of 6 retries applied. TESK's Helm chart sets
  `EXECUTOR_BACKOFF_LIMIT` from `tesk.executorRetries` (2 by default), so chart
  deployments keep that limit; set it to 0 for single runs. Without retries,
  an executor whose pod is evicted (e.g., from a drained node) fails.
- **Permissions.** The taskmaster now patches jobs (to fail them). The
  taskmaster role of TESK's Helm chart already allows `patch` on `jobs`; if
  you use your own role, add it. Without it, the taskmaster deletes such jobs,
  as before.

#### Upgrade order

Upgrade the TESK API first, to the release that derives the task state from
all jobs of a task ([tesk-api#104](https://github.com/elixir-cloud-aai/tesk-api/issues/104)),
then the taskmaster. That release reads the conditions `Failed` and
`FailureTarget` and checks that every executor of a task ran. Tasks running
during the upgrade keep the taskmaster they were started with.

While only one of them is upgraded:

- An older TESK API with this taskmaster sees a failed executor's job, as it
  is kept, and reports `EXECUTOR_ERROR`. For a few seconds after Kubernetes
  sets `FailureTarget` and before it counts the failed pod, the older TESK
  API can report `QUEUED` or `SYSTEM_ERROR` for such a task.
- The newer TESK API with an older taskmaster reports a task whose last
  executor's job the taskmaster deleted as `SYSTEM_ERROR`, since an executor
  is missing.
