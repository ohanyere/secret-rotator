# secret-rotator

A Kubernetes controller that rotates a Secret and waits for its workloads to become available before retiring the old PostgreSQL login.

## Motivation

Manual credential changes put deployment timing in the operator's hands. Disabling a password too early can strand old pods and interrupt requests.

## Features

Declare a rotation once. The controller schedules future changes, checks the rollout and keeps the previous login available through the grace period.

```yaml
apiVersion: platform.ohanyere.cv/v1alpha1
kind: SecretRotation
metadata:
  namespace: apps
  name: demo
  labels:
    platform.ohanyere.cv/owner-type: human
    platform.ohanyere.cv/owner-id: demo-owner
spec:
  secretRef: {name: demo-db}
  type: postgres
  postgres: {mode: dual-user}
  schedule: "0 3 * * 0"
  gracePeriod: 10m
  rolloutTargets:
    - {kind: Deployment, name: demo}
```

The local [random provider replay test](docs/evidence/random.txt) produced the following output. Cluster output is pending.

```text
=== RUN   TestRandomReplay
--- PASS: TestRandomReplay (0.00s)
PASS
ok  	command-line-arguments	0.009s
```

## Architecture and trade-offs

The elected manager reconciles SecretRotation resources. A restricted recovery Secret serializes writers and stores the rollback snapshot. A provider verifies the candidate before publication. The rollout reconciler tracks every declared target through a continuous healthy grace period. This reduces cutover risk at the cost of temporarily keeping two valid logins and sensitive recovery state.

## Quick start

For an offline introduction with Go 1.25.5, run the provider tests. They create fresh values in memory, exercise the same candidate twice and check recovery from lost or conflicting writes.

```sh
export GOMAXPROCS=2
go test -p 1 -v internal/provider/provider.go internal/provider/random.go internal/provider/random_test.go
```

For the Kubernetes fixtures and both binaries, install Go with a C compiler for race detection, Make and the module dependencies, then run the following.

```sh
go mod download
make build test
go test -p 1 -v -run '^TestOneStaleWorkload$' ./cmd/secret-rotator-report
```

The report fixture has one current Deployment and one stale StatefulSet. It requires no cluster.

## Usage

Use a disposable cluster first. Install the manifests only after checking your provisioner against the integration requirements below. The example watches `apps` and stores recovery data in `rotation-system`. Restrict the latter namespace to operators. Keep credentials out of manifests and command arguments.

1. Build and load the image. These commands assume a new kind fixture named `secret-rotator` and a kubeconfig dedicated to it.

   ```sh
   docker build -t secret-rotator:local .
   kind load docker-image secret-rotator:local --name secret-rotator
   kubectl --context kind-secret-rotator create namespace rotation-system
   kubectl --context kind-secret-rotator create namespace apps
   kubectl --context kind-secret-rotator apply -f config/crd.yaml
   kubectl --context kind-secret-rotator wait --for=condition=Established crd/secretrotations.platform.ohanyere.cv
   ```

2. Have db-provisioner create the database, both existing roles `<db>_a` and `<db>_b`, and the `apps/demo-db` Secret. Wait for `status.phase=Ready` and `status.credentialsPublished=true` on the DatabaseRequest. Use `status.credentialsSecretRef.name` for the rotation's `spec.secretRef.name`. Check the label `platform.ohanyere.cv/rotatable=postgres`, annotation `platform.ohanyere.cv/db-request=apps/<request-name>`, and controller owner reference to the live `DatabaseRequest` UID.

   The Secret must contain `username`, `password`, `url`, `database`, `host` and `port`. The database must match the request's `spec.name`. The application URL must agree with those fields and the trusted endpoint. Supported URL options are `sslmode` and `application_name`, each at most once. Rotation preserves the endpoint fields. The controller checks the actual PostgreSQL session user and database.

3. In the restricted namespace, mount operator-managed Secret `rotation-bindings` with one key per verified request UID. Each value is an admin PostgreSQL URL for that database with permission to alter only the expected roles and read session counts. Supply files named by UID from a protected directory outside the repository. The request annotation is a locator only. Restrict who can change rotation resources, owner references, workloads and database requests. Keep bindings until recovery finishes.

   ```sh
   kubectl --context kind-secret-rotator -n rotation-system create secret generic rotation-bindings --from-file="$BINDING_DIR"
   kubectl --context kind-secret-rotator apply -f config/manager.yaml
   kubectl --context kind-secret-rotator -n rotation-system rollout status deployment/rotator
   ```

4. Ensure each target reads the referenced Secret, can roll without dropping capacity, has meaningful readiness probes, and starts healthy. Use rolling updates with surge capacity and zero unavailable replicas where possible. List **every** consuming Deployment or StatefulSet in the Secret's namespace. Avoid simultaneous template edits during a rotation. Apply [examples/postgres.yaml](examples/postgres.yaml) after deploying the workload.

   ```sh
   docker build --target demo -t secret-rotator-demo:local .
   kind load docker-image secret-rotator-demo:local --name secret-rotator
   kubectl --context kind-secret-rotator apply -f examples/demo.yaml
   kubectl --context kind-secret-rotator -n apps rollout status deployment/demo
   kubectl --context kind-secret-rotator apply -f examples/postgres.yaml
   kubectl --context kind-secret-rotator -n apps get secretrotation demo
   kubectl --context kind-secret-rotator -n rotation-system exec deployment/rotator -- /app/secret-rotator-report --namespace apps
   ```

   The report lists mismatched pod templates and counts sessions using the opposite slot in `pg_stat_activity`. It omits values and hash strings. For random passwords, use [examples/random.yaml](examples/random.yaml) with an existing `password` key. Random mode validates a staged 32-byte random value and preserves every other key. Retirement checks that the surviving credential is live in the Secret before cleanup. Random mode cannot invalidate copies in an external authentication service.

Specify `spec.owner` with `type` (`human` or `agent`) and a nonempty `id`, or use the paired `platform.ohanyere.cv/owner-type` and `platform.ohanyere.cv/owner-id` labels. If both forms are present they must agree.

Use either a five-field UTC cron schedule or a positive Go interval, measured from creation or the last success. Missed schedules trigger one rotation. The manager accepts `--namespace` and `--operator-namespace` or `TARGET_NAMESPACE` and `POD_NAMESPACE`. It exposes `/healthz`, `/readyz` and `/metrics` on port 8080. Inspect phase Events and `secretrot_rotations_total{result}`, `secretrot_rotation_duration_seconds`, `secretrot_last_success_timestamp` and `secretrot_rollouts_blocked`.

### Rotation report

Run `secret-rotator-report --namespace apps` from the manager container as shown above. The CLI also accepts `TARGET_NAMESPACE`. It reads the selected namespace without changing any resources. For each rotation it compares the current Secret with the annotation on each declared pod template. Missing and outdated annotations both count as stale.

The expected stdout for the one-stale-workload unit fixture is

```text
demo/app stale StatefulSet/app
```

Each PostgreSQL rotation also produces a row of the form `<namespace>/<rotation> old-role <role> connections=<count>`, including zero. The old role is the slot opposite the current Secret, including after rollback. The query counts open client sessions in the same database, including idle sessions. The trusted binding needs visibility into the other role's client backends in `pg_stat_activity`.

Rows are sorted. Exit 0 means the inspection succeeded, including when it found drift. A random rotation with current templates produces no rows. Exit 1 indicates an inspection or output error. Retry if a Secret changed during the check. Read failures suppress the report so a partial result cannot be mistaken for a clean namespace. Exit 2 indicates invalid usage.

### Leader election

The example runs two manager replicas. Both watch SecretRotation resources and become ready once their caches sync. Only the holder of the `secret-rotator.apps` Lease reconciles rotations. Keep every manager watching the same target namespace in the same operator namespace so they share the Lease and recovery Secrets. Check the holder and renewal time separately from pod readiness.

```sh
kubectl --context kind-secret-rotator -n rotation-system get lease secret-rotator.apps \
  -o custom-columns=HOLDER:.spec.holderIdentity,RENEWED:.spec.renewTime,TRANSITIONS:.spec.leaseTransitions
```

If the leader stops renewing, the next holder resumes from persisted status and recovery data after Lease expiry. Allow time for the election. Metrics are local to each manager process, so scrape both pods.

### Metrics, Events and redaction

| Prometheus metric | Interpretation |
|---|---|
| `secretrot_rotations_total{result}` | Counts completed rotations after cleanup, split into `success` and `failed`. Retried reconciles do not count as rotations. |
| `secretrot_rotation_duration_seconds` | Histogram from the start of a rotation through cleanup, including grace or recovery. |
| `secretrot_last_success_timestamp` | Latest successful Unix timestamp observed by this process. A new leader rebuilds this from existing rotation statuses. Zero means no observed success. |
| `secretrot_rollouts_blocked{namespace,rotation}` | One while waiting for a rollout or rollback, zero during healthy grace and after recovery. Deleting a rotation removes its series. |

The counter and histogram reset on process restart. A crash between a status write and recording a metric or Event can leave a gap. Use the resource status to check the current phase.

After a phase change is saved, the controller emits a Normal Event for `Idle`, `Rotating` or `Verifying` and a Warning Event for `RollingBack` or `Failed`. Phase logs use the rotation ID. Keep manual request IDs and resource names free of sensitive values. The manager and report CLI suppress Kubernetes warning headers because admission tooling may echo request data. Treat workload template annotations as sensitive because they contain a digest of Secret data.

```sh
kubectl --context kind-secret-rotator -n apps get events --field-selector involvedObject.kind=SecretRotation
kubectl --context kind-secret-rotator -n apps get secretrotation demo -o jsonpath='{.status.phase}{"\n"}{.status.lastError}{"\n"}'
```

### Rotate on demand

Keep the schedule or interval in the spec. To rotate early, annotate the existing resource with a fresh, non-secret request ID. The example uses a lowercase DNS label of at most 63 characters.

```sh
kubectl --context kind-secret-rotator -n apps annotate secretrotation demo \
  "platform.ohanyere.cv/rotate-now=manual-$(date -u +%Y%m%d%H%M%S)" --overwrite
kubectl --context kind-secret-rotator -n apps get secretrotation demo -w \
  -o custom-columns=REQUEST:.status.lastManualRequest,ROTATION:.status.rotationID,PHASE:.status.phase
```

The controller saves the accepted request ID and rotation ID together. Reapplying the latest accepted request ID has no effect. If a rotation is already active, the controller reads the latest request after cleanup. Multiple edits while busy collapse to the last value. Manual rotations use the same lock, verification, grace and rollback as scheduled work. A successful manual rotation restarts an interval. Cron rotations still follow the UTC schedule.

The inspected `platformctl` adapter can read the namespaced resource with `platformctl secret status demo --namespace apps`. Its current `secret rotate` command creates a resource with a single string reference and owner. It cannot supply the nested Secret reference, provider, schedule or workload targets. Its wait loop expects `Ready`. Use the annotation above for manual requests. A compatible waiter must first observe the requested ID in `status.lastManualRequest`, then follow that rotation ID through cleanup to `Idle` with a new success time or `Failed`.

## How it behaves when things fail

The controller creates an immutable recovery Secret keyed by the target namespace and name. It contains both credentials and healthy template snapshots. A second rotation waits for the lock. The record must fit the Kubernetes Secret size limit. A missing or unchanged password, a mismatch between credential fields and the URL, or a failed preparation or login prevents publication. A connection timeout during the inactive login check triggers a retry. Before switching, the controller checks that the saved workloads still have the same UIDs and healthy templates. If an unrelated deployment changed a template during preparation, restore the baseline or delete the rotation and wait for its finalizer before starting over. Only an authentication rejection causes a password change. Publication and rollback each write the username, password and URL together using the Secret’s resource version, preserving unrelated data and metadata. Metadata conflicts cause a fresh read. If a concurrent writer restores the exact previous Secret data before retirement, the controller verifies that login and rolls back the workloads. Unrecognized data, replaced objects or a change to the active credential after the retirement decision require operator investigation.

### Restart and retry

The manager resumes the rotation ID and phase recorded in status. Both providers activate a verified candidate by updating the target Secret and reading the result back. If the API server accepted the write but its reply was lost, the next reconcile recognizes the same staged data and skips publication. The controller patches only templates that still differ. It rechecks the rotation and target resource versions before preparation, publication and revocation.

If the manager exits after PostgreSQL disables a role, the retry sees `NOLOGIN` and leaves that role alone. Once status records cleanup, an absent recovery Secret means deletion succeeded. Before cleanup, losing a staged recovery Secret or finding an inconsistent checkpoint blocks further changes. Preserve both roles and investigate the status and restricted Secret before intervening.

### Database deletion

Stop and delete the associated SecretRotation resources before removing their DatabaseRequest. Wait for their finalizers to clear. If the request enters deletion first, the provisioner must retain the request, publication status, Secret, both roles and operator binding while rotations settle. A matching staged rotation can then discard an unpublished candidate or roll back a published credential. Once retirement has started it finishes that decision. Only the provisioner applies the database's `retain` or `delete` policy.

Verify publication and deletion coordination with [db-provisioner](https://github.com/ohanyere/db-provisioner) before adoption. The provisioner does not create the operator binding.

### Automatic rollback

After publication the controller verifies the new login before patching any workloads, including when it resumes after a restart. An explicit PostgreSQL authentication rejection before retirement starts rollback immediately. If the database cannot be reached, the controller pauses patching and retries verification. A rejection during preparation leaves the original Secret untouched.

Each template receives `platform.ohanyere.cv/secret-hash`, the lowercase SHA-256 of the Secret data encoded as Go JSON with sorted keys and base64 values. A patch error is retried. A Deployment replica failure or missed progress deadline starts recovery. The initial rollout has a 15-minute deadline from publication. After it becomes healthy, a loss of readiness or login starts a separate 15-minute timeout at `status.blockedSince`. Recovery proceeds under the same rotation ID.

1. The controller records `RollingBack` and checks the previous login. If verification fails, it retains the recovery Secret and retries without disabling either role.
2. It restores the full original credential in one version-checked write. It then restores each saved pod template and the matching Secret hash. A conflict or patch failure resumes from the persisted state.
3. It waits for every restored workload to become available and rechecks the surviving login and Secret version before disabling the failed slot.
4. It removes the recovery Secret, records `Failed` and emits a warning Event. The last successful rotation time stays unchanged.

If recovery stalls, preserve the recovery Secret and repair workload capacity or database access. After recovery, correct the cause and submit a new manual request ID or change the spec to retry.

With several workloads, each patch is retried independently. A successful patch needs a fresh status observation. All desired replicas must be updated, ready and available at the observed generation. A StatefulSet must also report matching current and update revisions. The controller refuses to patch a terminating workload or a replacement with a different UID.

### Grace period

Set `spec.gracePeriod` to a nonnegative Go duration. The default is `10m`. The controller freezes this value when it stages the recovery Secret. Edits apply to the next rotation. With `0s`, the controller still verifies all workloads and the new login before retiring the old role.

The grace clock starts after every target has converged and the new login works. `status.graceEndsAt` records the earliest retirement time in UTC. The controller rechecks at most five seconds apart while healthy and requests a final check at the deadline. Inspect the current window with the following command.

```sh
kubectl --context kind-secret-rotator -n apps get secretrotation demo \
  -o custom-columns=PHASE:.status.phase,HEALTHY:.status.healthySince,DEADLINE:.status.graceEndsAt,BLOCKED:.status.blockedSince
```

The controller records each workload generation in `status.healthyGenerations` in the order captured at the start of the rotation. If a generation changes, a target loses readiness, or a check fails, the controller waits for a new full grace period after recovery. A manager restart preserves the checkpoint.

The controller records the decision to retire the old slot before revocation. After that checkpoint it retries retirement, even after a crash. On both retirement and rollback it checks the surviving login, then reads every target again to confirm readiness, generation, UID and template hash. A changed target postpones revocation. PostgreSQL checks the login flag inside the role-change transaction. Disabling login prevents new sessions. Existing sessions may persist. Deletion waits for active work to settle through a finalizer.

## Results

The disposable [k6 job](examples/load.yaml) requires more than 100 requests with zero failures over three minutes. It runs once across leader replacement and once across a bad-image rollback. These are acceptance thresholds. No live measurements have been collected.

The [isolated activation checks](docs/evidence/activation.txt) passed for replay, provider failure handling, validation and seven publication cases. The test uses in-memory read and write functions. Live Kubernetes updates and PostgreSQL authentication remain pending.

The [provider checks](docs/evidence/provider.txt) passed for replay, unavailable logins, preparation and activation errors, candidate mismatch and successful activation. Those checks used an isolated test runner. The isolated replay test passed on Linux amd64 with Go 1.25.5 and `GOMAXPROCS=2` using the first quick-start command. See [raw output](docs/evidence/random.txt). Load, failure recovery, session reporting and restart results are pending the disposable-cluster verification.

## Limitations

No secret-store implementation, UI, multi-cluster coordination, encryption layer or TLS certificate rotation. Configure Kubernetes encryption and access controls in the cluster.

## Testing

Run `make lint test build fixtures` for unit tests, race checks and drill compilation. The PostgreSQL drill needs an isolated cluster with the bindings and demo above. It deliberately stops the leader and breaks a rollout. Never point it at production.
