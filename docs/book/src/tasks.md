# Tasks

> Breaking upgrade: existing lease-owned stores must stop all workers and writers
> and apply the destructive task-reset and node-schema migrations before restart.
> Old tasks and their results are deleted. See [upgrading](#upgrading-existing-task-stores).

Vyuh tasks combine typed background work and durable workflow orchestration in
one runtime. A task has one of two kinds: **Work** handlers are asynchronous and perform effects; **Flow**
definitions are immutable and advance synchronously to the next durable transition. Both return
typed results and use the same task records, lanes, ownership, recovery, and
cancellation mechanisms.

Use them for emails, imports, report generation, webhook retries, approvals,
sequential or nested child workflows, and parallel work joined with `all`.
Database-backed stores preserve committed progress across process restarts;
the in-memory store is for development and tests.

Tasks are part of the same runtime model as routes, commands, signals, emitters,
and services. They are registered through bundles, submitted by input type, and
inspected through the task store and console APIs.

Start with [registration](#registration) and [Work and Flow](#work-and-flow).
For orchestration, see [spawn](#spawning-and-waiting-for-a-child),
[`all`](#parallel-children-with-all), and [external resume](#suspend-and-resume).
[Handler batching](#local-handler-batching) and [lane ownership](#durable-lane-ownership)
are independent execution controls, not requirements for workflows.

## Runner deployment mode

```rust
use std::time::Duration;
use vyuh::tasks::{TaskConf, TaskMode};

// Default: multiple runners may share the store.
let clustered = TaskConf::default()
    .mode(TaskMode::Clustered)
    .heartbeat_interval(Duration::from_secs(12));

// Deployment MUST prevent overlapping runners, including during restarts.
let standalone = TaskConf::default().mode(TaskMode::Standalone);
```

All runners register their fresh UUID before claiming. Clustered runners
periodically update their node row with database time, even while idle. The interval is independent of task
polling and must be between one millisecond and seven days. Heartbeats use the
existing database concurrency budget, not handler concurrency. No node query is
added to submission, claims, or flushes. Standalone performs one node-registration
insert at startup and no periodic heartbeat or retirement queries. In both modes,
six heartbeat intervals also set the database-contact watchdog described below.
Standalone worker startup
returns all retained running tasks to pending with one database update, after
ordinary worker setup and before registration and claims. The previous runner must have stopped.
Clustered startup never resets another incarnation's claims.

Each runner gets a fresh UUID in both modes. A shared store with multiple
runners is clustered even if each runner serves different lanes. Mode changes
require stopped runners and a coordinated deployment; Vyuh does not enforce
standalone exclusivity or detect mixed modes.

Each successful clustered heartbeat performs two separately committed statements:
refresh its own node, then delete stale peers. The self-update releases its lock
before peer cleanup begins. A clustered runner deletes peers older than **six
heartbeat intervals** (72 seconds by default). All clustered runners must use the
same interval. The task ownership FK clears deleted nodes' `node_id` values;
ordinary claims reclaim eligible ownerless Running tasks without a recovery scan.
Counters, checkpoints, resume input and cancellation intent are preserved.
Task and lane fencing still reject stale outputs; external effects can repeat.

A heartbeat matching no node aborts task/hook futures and **exits that runner**,
without flushing, giving back claims, or registering again. Other application
services are not terminated. Already-issued SQL may still finish server-side.
Transient database errors recover at normal poll boundaries; permanent errors
stop the runner. Heartbeats
continue during graceful draining; node rows remain after shutdown until a peer
retires them. Standalone does no periodic cleanup. Stalled DB calls, FK cleanup,
polling and lane gates can delay recovery beyond the cutoff. Existing lane-lock
coordination remains independent. Per-query timeouts remain deferred; the
database-contact watchdog can still exit a runner with a stalled operation.

## When To Use Tasks

Use tasks when work needs one or more of these properties:

- Durability across process restarts.
- Retry after transient failures.
- Delayed execution.
- Continuation over multiple attempts.
- Waiting for an external decision before continuing.
- Waiting for one child or all children, with typed success/failure results.
- Controlled background concurrency.

Use [signals](signals.md) for in-process notifications. Use
[emitters](emitters.md) to produce scheduled or external events; cron and
periodic emitters can atomically enqueue a registered task when scheduled
creation must survive replica races and restarts. Use
[services](services.md) for site-lifetime clients, caches, and workers.

## Mental Model

A task is one durable handler backed by one task record. It may run, save state,
sleep, suspend, resume, retry, and eventually complete or fail.

Each task record stores:

- `input`: immutable submitted data.
- `state`: private continuation state saved by the handler.
- `resume_input`: optional input supplied when a suspended task is resumed.
- `last_result`: the latest JSON success or failure envelope, not an attempt log.
- `status` and `cancelled`: authoritative lifecycle status and a persisted cancellation marker.
- `attempts` and `step_attempts`: lifetime and current-step invocation counts.
- `parent_id` and `root_id`: nullable lineage assigned to spawned children.
- `kind`: `work` or `flow`, inferred from the registered handler.

Ordinary submission leaves lineage unset. `spawn` and `all` derive lineage in the
accepting store transaction. Kind is a registration capability boundary, with no
public setter or separate scheduling/recovery policy.

Each accepted claim supplies an immutable snapshot to the handler:

```text
input + state + resume_input -> handler -> Output | WorkState<Output> | FlowState<Output>
```

Work can return a serializable value directly, or `WorkState<T>` for completion,
sleep, or suspension. Use `Result<_, WorkError>` for explicit failure/retry decisions.
Flow factories build once per site; each invocation calls the definition's
`advance` method, returning `Result<FlowState<T>, FlowError>`.
Infrastructure APIs return `TaskRuntimeError`; these are not handler decisions.
Task persistence is framework-owned; applications compose work through
`site.tasks()` rather than implementing a scheduler store.

Use Flow outcomes for dependent work: `spawn` waits for one child and `all` waits
for a homogeneous group. Use ordinary submission for independent work. Keep
large artifacts in application records or object storage and return references.

Execution is at least once. Submission idempotency prevents duplicate durable
intents; it cannot make an external email, payment, or HTTP request exactly
once. Use a transactional outbox or a domain-owned idempotency key around those
effects.

Manual workflows use explicit Flow state transitions; `all` waits for every member
rather than selecting a winner. The optional `pravah` feature adds declarative
graphs through the same durable continuation boundary, not a second task scheduler.

The durable execution boundary is always:

```text
store claim/insertion -> lane queue -> handler -> shared output buffer -> atomic store commit
```

Returning a value or constructing an outcome is not a commit. Only the store
mutates authoritative task state. New children and resumed parents become eligible
when the output transaction commits. Immediately ready submissions/children and
matching cached scalar Flow resumptions can enter a local lane queue after commit
acknowledgement without another claim. Other work uses independently poll-paced
claims. Nothing executes synchronously from a parent or child handler. Another worker may claim ownerless committed work afterward;
there is no cluster-wide poll counter. Crashes before commit can replay a step.

## Registration

The `work`, `work_batch`, and `flow` macros are sugar over their corresponding
direct bundle registration functions. They do not unlock
capabilities that direct registration cannot express.

Macro registration:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct SendEmailJob {
    to: String,
    subject: String,
}

#[bundles::work(name = "send_email")]
async fn send_email(input: Data<SendEmailJob>) {
    println!("sending email to {}", input.to);
}

let bundle = bundles::bundle! {
    send_email,
};
```

Equivalent direct registration:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;
use vyuh::bundles;
use vyuh::bundles::IntoBundle;
use vyuh::tasks::TaskDefinition;

let bundle = bundles::bundle([bundles::work(
    send_email,
    TaskDefinition::new("send_email"),
)]);
```

Task names are used for registration, storage, diagnostics, logs, and console
inspection. Submission is typed: `site.tasks().submit(...)` finds the registered
handler by the submitted data type. Vyuh enforces one handler per task input
type.

Task handlers may extract their canonical operation identity before `Data<T>`:

```rust
#[bundles::work]
async fn send_email(
    operation_id: OperationId,
    site: Site,
    Data(job): Data<SendEmail>,
) {
    let _metadata = site.operations().find(operation_id);
    // process job
}
```

The ID identifies the currently registered task operation and is not persisted
as part of the task record.

## Handler Shapes

Unit-completion Work handlers can return nothing:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[bundles::work]
async fn send_email(input: Data<SendEmailJob>) {
    println!("sending email to {}", input.to);
}
```

Fallible unit-completion handlers can return `Result<(), WorkError>`:

```rust
use vyuh::prelude::*;

#[bundles::work]
async fn process_data(input: Data<ProcessingJob>) -> Result<(), WorkError> {
    println!("processing {}", input.data);
    Ok(())
}
```

Direct-output Work handlers declare their persisted successful type:

```rust,ignore
#[bundles::work]
async fn calculate(input: Data<Input>) -> Output { calculate_output(&input) }

#[bundles::work]
async fn charge(input: Data<Charge>) -> Result<Receipt, WorkError> {
    Ok(payments.charge(&input).await?)
}
```

Output needs `Serialize + 'static`, not `Clone`, `Sync`, `Deserialize` or a schema.
Only `Result<_, WorkError>` represents Work error decisions. A serializable
`Result<T, E>` with another error type is an ordinary persisted value.
Use explicit `WorkError::retry` for retries; automatic `?` conversions are terminal.

## Work And Flow

Single-item Work handlers are asynchronous and can complete, suspend, sleep,
fail, or explicitly retry.
Flow handlers are synchronous and can complete, fail, suspend, sleep, spawn, or
join an ordered group of same- or mixed-type children with `all`.
Both use the same statuses, lanes, lane locks, node ownership, attempt counters,
cancellation, and atomic outcome flushes. Work concurrency and rate limits do not
apply to synchronous Flow advancement. Neither executes a child or resumed parent
recursively; committed input delivery or an ordinary claim schedules its invocation.

### Task placement and Flow caching

Ordinary lanes default to `sticky(true)`: prefer local child delivery and cached
Flow resumption when capacity is available. Stickiness never pins waiting work
to a node. Only Running tasks have execution owners; retries, sleeps, suspended
checkpoints and overflow children are ownerless.

Immediately ready children may be persisted as Running and delivered locally
after commit acknowledgement. Otherwise, any eligible node may claim them.
Work still obeys its concurrency and rate limits. Locked lanes retain their
existing exclusive lane-owner gates and never bypass them through local delivery.

```rust
TaskLaneConf::new(CHECKOUT, 8)
    .sticky(true)
    .flow_cache_bytes(8 * 1024 * 1024);
```

Use `.sticky(false)` to disable local child/cache preference. Zero cache bytes
disables Flow caching without disabling local child delivery. The lane-local byte
LRU contains immutable snapshots only; eviction neither loses work nor requires
a database update. Cache presence is not execution ownership. A cached scalar
resume must match the authoritative parent's suspended checkpoint and attempt;
the store establishes fresh Running ownership in the child-completion transaction.
A missing/stale cache or exhausted delivery capacity leaves an ownerless Pending parent.

External resumes, scheduled sleeps, `all` result assembly and coordinated lanes
retain normal claiming. Claims select ownerless Pending tasks and abandoned
ownerless Running tasks. Outcome fencing still reads authoritative store state;
caching is not a promise of completely read-free workflows. Flow advancement
remains bounded by queue/output pressure and must be short and non-blocking.
Node retirement clears abandoned Running ownership through the existing FK.
Upgrades from durable affinity require stopped workers/writers and the
`0017_local_sticky` migration; no checkpoints, results or attempts are rewritten.

PostgreSQL runners subscribe to advisory generic and node-specific wakeups using
Vyuh's LISTEN/NOTIFY transport. Committed pending submissions, actual parent
readiness, external resumption, explicit wakes, and stale-node retirement wake normal polling.
Ownerless pending work uses generic hints; directly admitted Running work needs
no readiness notification. Notifications contain only a lane name (or a broad
rescan hint), never task data.
They are emitted inside the existing write statement and delivered after commit;
they neither bypass readiness/rate/lane gates nor acknowledge task execution.
Intermediate `all` completions do not wake the parent.

Each PostgreSQL runner needs one additional dedicated, session-capable database
connection; producer-only sites need none. The configured connection endpoint must
support session-level LISTEN; a transaction-only pooling endpoint is insufficient.
Reconnection triggers a rescan, and fallback polling remains the
correctness path when hints are missed. Other backends retain polling and benefit
from sticky child placement without PostgreSQL dependencies. Stickiness reduces
cross-node handoffs but can concentrate work; use non-sticky child lanes when
cross-node distribution is more important than locality.

Immediate submission reserves bounded local delivery before committing ownership.
Full/closed channels, producer-only sites and pre-start task handles use Pending
insertion. A caller dropped during commit, or a lost submission acknowledgement,
may leave undelivered owned work for the existing node/startup recovery path.

| Capability | Work | Flow | Work batch |
|---|---|---|---|
| Registration | `work` | `flow` | `work_batch` |
| Function | `async fn` | one-time synchronous factory; synchronous `Flow::advance` | `async fn` |
| Success | Direct `T` or `WorkState<T>` | `FlowState<T>` | Unit, uniform state, or ordered states |
| Handler error | `WorkError` (`Retry` or `Fail`) | `FlowError` (terminal) | `WorkError`, uniform or per item |
| External suspension | Yes, with `Continuation<S, R>` | Yes, with `Continuation<S, R>` | No |
| Sleep | Yes | Yes | No |
| Spawn, `all` | No | Yes | No |
| Site/service extraction | Yes | No | Yes |

Use `Result<Success, HandlerError>` for fallible forms. `WorkState<T>` and
`FlowState<T>` default `T` to `()`. Their `complete(value)` accepts exactly `T`
and returns the state directly, without `?`; the framework validates serialization
and result size after the handler returns. `suspend`, `sleep`, `spawn`, and `all`
can fail during request preparation and therefore still use `?`.

Use `#[bundles::flow]` or the equivalent
`bundles::flow(factory, FlowConf::new("handler"))`. Both accept the same
name, lane, and idempotency definition as Work. Registration uses Rust trait
bounds, not recognition of argument type spelling. Submission remains
`tasks.submit(input).await?` for either kind.

For associated functions, use direct registration, for example
`bundles::flow(Checkout::build, FlowConf::new("checkout"))`.

Factories return an immutable implementation of `Flow`, optionally inside
`Result<_, FlowError>`. A manual factory takes no arguments or a build-time
`PartialSite`. It never receives submitted input or continuation. `PartialSite`
only exposes the configured database handle: no runtime services or task facade.
Factories and dispatcher construction must not perform blocking I/O.

`Flow::advance` receives read-only `TaskId`, `Data<Self::Input>`, and
`Continuation<Self::Checkpoint, Self::Resume>`. It does not receive site/services
or operation identity. Work can also extract
`Continuation<S, R>`, suspend, and sleep, but cannot spawn. There is no Flow
batch registration.

A synchronous signature is not a purity sandbox. Flow code must be short,
deterministic, bounded, and non-blocking; put I/O and expensive computation in
Work children. Globals and captured effects cannot be prevented by Rust's type
system. A non-yielding function cannot be preempted mid-call.

Flow cannot request retry, but an uncommitted execution is recovered with exactly
the same node-ownership, retry-budget, and backoff rules as Work. A returned error or panic
is terminal, except an explicit Work `WorkError::Retry`. Shared lanes also mean
shared contention; configure a separate lane for isolation when needed.

## Input, State, And Resume Data

`Data<T>` is the immutable submitted input. It stays the same for the lifetime
of the task.

`Continuation<S, R>` is a Work extractor and an argument to `Flow::advance` for tasks that save state,
sleep, suspend, or resume. Initial execution has neither value, sleeping work
has state only, and resumed work has state plus a `Result<R, TaskFailure>`. Its accessors
borrow values, so continuation types do not need `Clone`.

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ApprovalRequest {
    document_id: i64,
    title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ApprovalDecision {
    Approved { approver: String },
    Rejected { approver: String, reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingApproval {
    document_id: i64,
    title: String,
}

#[bundles::flow(name = "approve_document")]
fn approve_document() -> ApprovalFlow { ApprovalFlow }

struct ApprovalFlow;
impl Flow for ApprovalFlow {
    type Input = ApprovalRequest;
    type Output = ApprovalDecision;
    type Checkpoint = PendingApproval;
    type Resume = ApprovalDecision;

fn advance(&self, _: TaskId,
    input: Data<ApprovalRequest>,
    continuation: Continuation<PendingApproval, ApprovalDecision>,
) -> Result<FlowState<ApprovalDecision>, FlowError> {
    if let Some(Ok(decision)) = continuation.resume() {
        return Ok(FlowState::complete(decision.clone()));
    }
    if let Some(Err(failure)) = continuation.resume() {
        return Err(FlowError::fail(failure.message()));
    }

    let state = PendingApproval {
        document_id: input.document_id,
        title: input.title.clone(),
    };

    Ok(FlowState::suspend(state)?)
}
}
```

`R` is the successful resume value type. A failure carries a safe message and an
optional originating task ID. Initial execution has no result; `Ok(())` is a
successful unit result, not an absent input. Retrying a step preserves its resume
result so the next attempt sees the same input.

## Spawning And Waiting For A Child

Return a spawn outcome directly from the parent handler; no `Site` argument is needed:

```rust,ignore
#[bundles::flow]
fn build_report() -> ReportFlow { ReportFlow }

struct ReportFlow;
impl Flow for ReportFlow {
    type Input = ReportRequest;
    type Output = ReportData;
    type Checkpoint = ReportCheckpoint;
    type Resume = ReportData;

fn advance(&self, _: TaskId,
    input: Data<ReportRequest>,
    continuation: Continuation<ReportCheckpoint, ReportData>,
) -> Result<FlowState<ReportData>, FlowError> {
    match continuation.resume() {
        Some(Ok(data)) => Ok(FlowState::complete(data.clone())),
        Some(Err(failure)) => Err(FlowError::fail(failure.message())),
        None => Ok(FlowState::spawn(
            FetchReport { source: input.source.clone() },
            ReportCheckpoint { report_id: input.report_id },
        )?),
    }
}
}

#[bundles::work]
async fn fetch_report(input: Data<FetchReport>) -> Result<ReportData, WorkError> {
    Ok(fetch_data(&input.source).await?)
}
```

The equivalent parent registration is `bundles::flow(build_report,
FlowConf::new("build_report"))`. Spawning adds no macro syntax.

`FlowState::spawn(input, state)` and `FlowState::spawn_with(input, state, options)`
construct an outcome, not a submission. They serialize the checkpoint and reject
invalid options immediately. After the handler returns, the runtime resolves the
child through the executing site's registry, validates any lane override, and
serializes the input within configured payload limits. Preparation errors fail
the parent without creating a child. Batch handlers cannot spawn children.

The accepted outcome atomically checkpoints and suspends the parent and inserts
its child. The child inherits the parent's root ID and records the parent's ID.
It uses its handler's default lane unless you pass
`TaskOptions::new().lane(GPU)` to `spawn_with`. The selected lane's policies
and any requested submission delay still apply.
A child key already held by another task fails this spawn; it never adopts
that task. Discarding an outcome creates no
child. The site task facade has no public spawn operation.

The child's successful output becomes `Ok(value)` in the parent continuation;
plain `()`/`complete(())` becomes `Ok(())`. Terminal failure, including exhausted
retries or abandoned executions, becomes `Err(TaskFailure)` with the child's ID. A retry,
sleep, or suspension is not terminal and does not resume the parent. The child's
result is retained on its task row and copied to the parent atomically.
Applications own any archive that must outlive task cleanup.

Child insertion and terminal-child parent resumption commit in the same
transaction as the originating outcome. New children and resumed parents are
eligible through an independently poll-paced claim after commit, never synchronous
invocation. An already-eligible concurrent claim may observe the committed work;
claims and flushes do not share a scheduler transaction or a wave barrier.

Single-child `spawn` supports sequential and nested workflows; use `all` below
when a parent needs to wait for several children at once.
**Do not externally resume a parent waiting for its child.** This is a caller
contract, not a runtime waiting-on guard. Missing or no-longer-suspended parents
do not receive a child's result. Value-only batch handlers cannot spawn children.

### When a spoke needs its own hub

A spoke is a child from its parent’s point of view. Use Work for a leaf effect;
register the spoke as a Flow if it must choose and await children of its own.
The outer hub uses the same `FlowState::spawn` either way. It knows the spoke’s
input and final result, not its internal branches.

For example, `ProduceFilm` spawns `RenderScene` and expects a `SceneResult`.
If only inspection can determine what the scene needs, the `RenderScene` Flow
spawns `InspectScene` Work. That Work returns a private decision:
`Ready(scene)` or `NeedsLipSync(job)`. On resumption, `RenderScene` either
completes with the scene or spawns the `LipSync` Flow and later returns its
result. Each Flow checkpoints its own next step; `ProduceFilm` never routes
lip-sync jobs.

Don’t imitate a child spawn by submitting from Work and then polling or
suspending for the result. Submission and waiting are separate operations:
a crash can leave a detached child, or an early wakeup can be missed.

## Wait for one child with `select`

A manual Flow can return `FlowState::select((fetch, timer), checkpoint)?`. Use
`Continuation<Checkpoint, (usize, Result<R, TaskFailure>)>`: the index identifies
the winning branch, and the inner result distinguishes child success from failure
or cancellation. For different output shapes, use `serde_json::Value` for `R`
and decode the winner by index. If several results are available together, the
lowest index wins; separate transactions need not finish in declaration order.

Winning does **not** cancel the other children. To keep waiting for an existing
child, return another select with the same handler and idempotency key. It keeps
its original input, lane, and deadline; an already offered result is not offered
again. Unkeyed inputs always start new work. When the parent commits its next
decision, unfinished branches it omits are cancelled atomically. Cancellation
cannot undo external effects. Switching to `spawn` or `all` does not adopt old
branches: their held keys can still reject the replacement.

Use one to 32 unshared branches (or the configured `max_all_children`, if
smaller). Don't externally resume a parent waiting for children. Stop old
workers before using select; don't downgrade with open select groups.

For clustered selects, prefer PostgreSQL. Use SQLite with a single worker
process. MySQL support remains experimental; on MariaDB, clustered selects
that continually replace branches can make slow progress under concurrent writes.

## Parallel Children With `all`

`FlowState::all(children, checkpoint)` atomically checkpoints a Flow and creates
an ordered group of children. It accepts a homogeneous `Vec<I>`, a heterogeneous
tuple of one through sixteen inputs, or a dynamic `FlowAllIn`. It never submits
work while constructing the outcome. Use the same `#[bundles::flow]` registration, or the
equivalent direct registration shown after this example:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
struct Item { value: u32 }

#[derive(Serialize, Deserialize, JsonSchema)]
struct Collection { items: Vec<Item> }

#[bundles::work]
async fn process_item(input: Data<Item>) -> u32 {
    input.value.saturating_mul(2)
}

#[bundles::flow]
fn collect() -> CollectFlow { CollectFlow }

struct CollectFlow;
impl Flow for CollectFlow {
    type Input = Collection;
    type Output = Vec<u32>;
    type Checkpoint = ();
    type Resume = Vec<Result<u32, TaskFailure>>;

fn advance(&self, _: TaskId,
    input: Data<Collection>,
    continuation: Continuation<(), Vec<Result<u32, TaskFailure>>>,
) -> Result<FlowState<Vec<u32>>, FlowError> {
    if let (_, Some(results)) = continuation.into_parts() {
        let values = results?.into_iter().collect::<Result<Vec<_>, _>>()?;
        return Ok(FlowState::complete(values));
    }
    Ok(FlowState::all(input.items.clone(), ())?)
}
}

let bundle = bundles::bundle! { process_item, collect };
```

The equivalent direct bundle uses `bundles::work(process_item,
TaskDefinition::new("process_item"))` and `bundles::flow(collect,
FlowConf::new("collect"))`; import `TaskDefinition` from `vyuh::tasks`.
Submit `Collection { items: vec![Item { value: 2 }, Item { value: 5 }] }`
through `site.tasks().submit(...)`. Its successful result is `[4, 10]`.
This handler chooses to fail the Flow if any child failed; it could instead
inspect every inner `Result` and retain partial successes.

Results are in **input order**, not completion order. The outer result describes
whether the join could be assembled; each inner result describes one child.
Failures and cancellations count as completed members. Retrying, sleeping, and
suspended children do not. No sibling is cancelled and no failure resumes the
parent early. An empty group resumes on a later poll with `Ok([])`.

Set `TaskConf::max_all_children(n)` to limit fan-out (default 256; valid 1–10,000).
This is separate from concurrency, lane claim sizes, and `commit_batch_size`. The full combined
resume JSON envelope must fit `max_payload_bytes` (1 MiB by default), even when individual child results
fit. Overflow or missing/malformed member results become an outer failure for
the parent; children keep their own results. Prefer application-owned artifact
references for large outputs. Decoding into the requested child output type still happens through
the normal continuation extractor.

The store groups accepted terminal child completions by parent and bulk-updates
their durable counters. Completion does not read join membership or sibling
results. It collects results only when the satisfied parent is actually claimed,
persists `resume_input`,
and clears the wait atomically. Crash recovery then reuses that persisted input.
Groups use normal lanes, scheduling, node ownership, retries, and cancellation;
Work children obey Work rates and concurrency, while Flow advancement is exempt.
Cancellation of a parent does not cancel its children.

Do not externally resume a parent awaiting `all`. Duplicate/conflicting child
idempotency keys reject the entire group without adopting existing tasks, even
across lanes. Children use default scheduling; only the lane can be overridden
per child. Work and batch handlers cannot return `all`.

### Mixed Children and Lanes

Pass a tuple for a fixed group, or use `FlowAllIn` when choosing children dynamically:

```rust,ignore
// Tuple children use their registered handlers and default lanes.
FlowState::all((RenderImage { /* ... */ }, FetchDocument { /* ... */ }), checkpoint)?;

let mut children = FlowAllIn::new().with_in_lane(RenderImage { /* ... */ }, GPU);
children.push(FetchDocument { /* ... */ });
FlowState::all(children, checkpoint)?;
```

Register each actual child normally, using macros or equivalent direct APIs:

```rust,ignore
#[bundles::work(lane = GPU)]
async fn render(input: Data<RenderImage>) -> ImageResult { /* ... */ }

#[bundles::work(lane = NETWORK)]
async fn fetch(input: Data<FetchDocument>) -> DocumentResult { /* ... */ }

// Equivalent registrations:
bundles::work(render, TaskDefinition::new("render").lane(GPU));
bundles::work(fetch, TaskDefinition::new("fetch").lane(NETWORK));
```

There is no wrapper task or manual dispatcher. Concrete input identity selects
the registration, including its kind and idempotency rule. Set a configured
destination with `with_in_lane` or `push_in_lane`; an unknown lane fails
preparation for the whole group. Work admission still obeys each child's
selected lane's rates, concurrency, and lock controls.
Every tuple element or `push` is one child; nested tuples are not recursively
flattened. An application enum used to choose which input to push is not itself
submitted. Existing homogeneous vectors remain supported. With the generic
constructor, use `collect::<Vec<_>>()` when a bare `collect()` is ambiguous;
explicit generic calls now name the collection, such as `all::<Vec<Item>, _>`.

### Mixed Result Extraction

For a fixed group, declare a typed tuple as the parent Flow's resume type:

```rust,ignore
type Resume = (
    Result<ImageResult, TaskFailure>,
    Result<DocumentResult, TaskFailure>,
);
// In advance, after checking the checkpoint and presence of resume input:
let (image, document) = continuation.into_parts().1
    .ok_or_else(|| FlowError::fail("Missing child results"))??;
```

The outer result still reports join assembly failure. Tuple members retain
individual child outcomes, ordered by the original input, not completion time.
Tuple extraction decodes directly through the existing continuation machinery.
Wrong arity or incompatible output types fail continuation decoding; the tuple
does not establish a compile-time input/output association.

For dynamic heterogeneous groups, use `type Resume = FlowAllOut`:

```rust,ignore
let outputs = continuation.into_parts().1
    .ok_or_else(|| FlowError::fail("Missing child results"))??;
let image: ImageResult = outputs.decode(0)??;
let document: DocumentResult = outputs.decode(1)??;
```

The first `?` on `decode` handles an invalid index or incompatible successful
JSON; the second propagates the child's `TaskFailure`. Match the inner result
instead when retaining partial failures. `len()` and `is_empty()` support dynamic
groups; keep ordered job descriptors in your checkpoint when result types vary
by invocation. Empty groups use `FlowAllIn::new()` or `Vec::<I>::new()` and can
resume into `FlowAllOut` or a vector, not the unit type `()`.

`FlowAllOut` owns raw successful JSON and decodes only requested values. It
preserves numeric precision, but requires owned buffers and reparses a value on
each `decode` call. Prefer direct typed tuples or vectors when the result shape
is known. These views change neither persisted results nor the aggregate configured payload
limit, and they perform no database calls. Neither collection provides result
names, per-child callbacks, or automatic output-type inference.

Completed tasks remain stored; this feature adds no retention policy. Any future
deletion feature must preserve results still needed by active joins. Upgrade using
the coordinated task-protocol templates before starting new workers or writers.

## Optional Pravah Graphs

Enable `vyuh`'s non-default `pravah` feature and import the matching API from
`vyuh::pravah`. It does not enable Pravah's testing or MCP features. Manual Flow
definitions do not require Pravah.

The runnable `pravah_tasks` example demonstrates explicit Work routing with a
stub provider: `cargo run -p vyuh --example pravah_tasks --features pravah`.

```rust,ignore
use vyuh::{bundles, pravah, PartialSite};
use vyuh::tasks::{FlowConf, FlowError, PravahDispatcher, WorkRequest};

#[bundles::flow(dispatch = AppDispatcher)]
fn checkout(root: pravah::Flow<Checkout>) -> pravah::Flow<Confirmation> {
    build_checkout(root)
}

// Equivalent direct registration:
bundles::flow(checkout, FlowConf::new("checkout")
    .dispatch::<AppDispatcher>().step_limit(256));
```

Factories receive symbolic roots, optionally preceded by `PartialSite`, never
submitted input. The framework compiles once; factories may also return an
already compiled definition. Each invocation creates an isolated temporary VM
and restores its snapshot from the ordinary task continuation. Factory or dispatcher
errors/panics prevent site construction. A pure graph can omit dispatch; ordinary
external suspension also works without a dispatcher.

Opaque returns must expose the matching preparation bound: `impl IntoFlow<Input>`
without dispatch, or `impl IntoFlow<Input, AppDispatcher>` with that dispatcher. A manual
factory may return `impl Flow<Input = Input>`.

A reusable dispatcher **routes requests, not results**:

```rust,ignore
#[derive(Serialize, Deserialize, schemars::JsonSchema)]
struct AgentJob {
    #[schemars(with = "serde_json::Value")]
    request: pravah::AgentRequest,
}

struct AppDispatcher;
impl PravahDispatcher for AppDispatcher {
    fn build(_: &PartialSite) -> Result<Self, FlowError> { Ok(Self) }

    fn agent(&self, request: &pravah::AgentRequest) -> Result<WorkRequest, FlowError> {
        Ok(WorkRequest::new(AgentJob {
            request: request.clone(),
        }))
    }
}
```

The dispatcher is constructed once per selected type per site and shared across
definitions. `suspend(&Suspension)` may return `Some(WorkRequest)` or defer to
external waiting with `None` (the default). `WorkRequest::options(...)` accepts a
configured lane override through `TaskOptions::lane` and rejects conflict
adoption. Targets must be registered
Work, never Flow. Construction and routing cannot submit work: the snapshot and
child are committed through the existing atomic spawn path.

To route a Pravah suspension to a [task topic](#wait-for-a-shared-event),
override `PravahDispatcher::wait_topic(&Suspension)`. The graph still uses
`.suspend::<R>()`. Derive the topic from an explicit application payload in
`Suspension::payload()`. A Work request from `suspend` takes precedence; only
when it returns `None` does the adapter call `wait_topic`. Returning
`Ok(Some(topic))` waits for `tasks.publish(topic, value)` with the graph's
declared resume type. The default `Ok(None)` keeps direct resume by task ID.
An invalid topic or a routing error fails the Flow. Existing checkpoints and
Pravah's typed resume validation are unchanged.

Missing dispatch for a statically declared Agent fails site construction, including
nested graphs. A dynamically encountered Agent without dispatch returns
`FlowError::MissingDispatcher`.

Register a Work handler accepting `Data<AgentJob>` and returning the **entire
`AgentResponse`** from an explicitly configured `AgentExecutor`. Its context and
handler registry must match the graph. When building that registry separately,
use the same symbolic root as the factory: `checkout(pravah::Flow::root()).finish::<Checkout>()`.
`pravah::compile(checkout)` chooses a different root name and can produce different
handler keys. Build registries once, not per task. Vyuh installs no universal executor.
The schema annotation above permits a typed request wrapper without weakening
`DataValue`; protocol validation still occurs in Pravah.

An Agent response containing an inner `AgentError` is still a successful Work
output: return it unchanged, including history/compaction acknowledgements from
stages that succeeded before the error. Do not flatten it into `WorkError`, which
would discard that evidence. A terminal Work failure instead becomes an Agent
response with code `vyuh_task_failure`, the safe diagnostic, and optional originating
task ID in details. Suspension Work must return its
declared resume type; failed suspension Work or failed external resume terminates
the parent. There are no result-conversion callbacks. Only Vyuh's outer persisted
`Result` is unwrapped: a successfully returned domain `Result` remains data.
Malformed or schema-incompatible values fail the Flow explicitly.

Use typed suspensions for ordinary application/network work, rather than encoding
it as an Agent request. Agent configuration, controller and tool callbacks execute
in Work through the selected executor, not during synchronous Flow advancement.

`PravahDispatcher::history_policy()` defaults to `HistoryPolicy::default()` (all
flags disabled). Override it to opt into `persist`, `load`, or `compact`, and provide
the required store/compactor on the Work executor. Vyuh applies the policy only
when starting an execution; restored snapshots retain their saved policy. History
I/O belongs to Work. Missing required services fail explicitly; Vyuh creates no
history manager or archive. Large loaded history and acknowledgements must still
fit the task result/resume limit.

Agent/suspension boundaries checkpoint immediately. Pure instructions run locally
up to `step_limit` (default 256, valid 1–10,000); exhaustion checkpoints through
zero-delay sleep and resumes on a later poll. A boundary emitted by the final
instruction is handled before yielding. The limit cannot preempt one blocking
instruction. Graph parallelism is not automatically translated to task `all`.

Snapshots obey the existing checkpoint limit; final results and resume envelopes
use the same configured payload limit. Snapshots and Agent payloads can contain
credentials or sensitive data: apply the same storage/access controls as inputs.

The runtime does not compute or verify a deployment fingerprint; unused Flow revision and compatibility APIs have been removed.
Keep worker configurations consistent and stop incompatible workers and writers
before changing persisted checkpoint representations. Retained manual checkpoints
must match the new implementation; they are never reinterpreted as Pravah snapshots.
Pravah's own snapshot checks remain. Version-based task admission is not implemented.

The integration uses the published Pravah 0.4.25 crate (snapshot format 16 and
JSON wire format 12). Checkpoints from Pravah 0.4.24 and earlier, including
Fetch-based snapshots, are incompatible. Drain existing Pravah executions before
upgrading and stop incompatible workers and writers; there is no automatic
checkpoint conversion, task deletion, or task-table migration.

## Retained Results

`WorkState::complete(value)` and `FlowState::complete(value)` retain typed values
until the handler returns. The framework serializes a successful value and stores it as
`{"Ok": value}` on the completed task. Ordinary unit-return handlers retain
`{"Ok": null}`. Retrying and terminal failures retain `{"Err": TaskFailure}`;
the task status distinguishes a retry from terminal failure. Successful suspend,
sleep, spawn, and all checkpoints clear the previous result. Claims preserve it. This is the latest result, not an attempt history.

Inspect results with `task.last_result::<Output>()?`, which returns
`Option<Result<Output, TaskFailure>>`, or borrow their JSON using
`task.last_result_json()`. A decoding error is an inspection error, not a task
failure. Old rows without retained outputs have no result, even if succeeded.
Results disappear when their task records are deleted.

Fetch the read-only `TaskInfo` through `site.tasks().get(receipt.id()).await?`.
`None` from `get` means the task is absent; `None` from `last_result` means it
has no recorded result. Inspect `status()` as well: a pending retry may still
carry its last failure. `list(TaskFilter::new().idempotency_key(key))` provides
bounded lookup by idempotency key; submission receipts are identities, not
futures awaiting handler output.

`TaskConf::max_payload_bytes` bounds each serialized input, checkpoint, result and
resume input. The default is **1 MiB (1,048,576 bytes)**; for results and resumes,
the entire JSON envelope, including escaping, must fit. Serialization failures and oversized
successful outputs terminally fail the affected task; they are never truncated.
External resume rejects oversized envelopes with `TaskRuntimeError::ResultTooLarge`
and leaves the task unchanged. Error diagnostics may be shortened to fit.
Store large artifacts elsewhere and return their identifiers.

The console exposes results in task details, not routine list responses. Task
search matches names, lanes, and idempotency keys, not result payloads. Treat
results as application data and return only values appropriate for task viewers.

## Local Handler Batching

A handler can consume matching tasks already present in its process-local lane
queue in one call by accepting `Data<Batch<T>>`:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;

#[derive(Serialize, Deserialize, JsonSchema)]
struct NormalizeText { text: String }

#[bundles::work_batch]
async fn normalize_texts(Data(items): Data<Batch<NormalizeText>>) -> Batch<WorkState<String>> {
    items.iter()
        .map(|item| WorkState::complete(item.text.trim().to_owned()))
        .collect()
}

let bundle = bundles::bundle! { normalize_texts };
```

The distinct macro selects the reduced value-only batch contract without inspecting
or resolving the handler's argument syntax. The equivalent direct registration is
`bundles::work_batch(normalize_texts, TaskDefinition::new("normalize_texts"))`.
The submitted type remains `T`: every call to `submit(T)` creates its own
durable task row, attempt count, execution owner, retry policy, and terminal outcome.

Batching never waits for more rows and adds no store query. At dispatch, Vyuh
groups all currently eligible queued rows for the same registered handler while
leaving other task names in their existing relative order. One batch call uses
one local handler-concurrency slot; rate permits and durable lifecycle remain
per task.

Return `()` for uniform unit completion, `WorkState<T>` for uniform output, or
`Result<_, WorkError>` for uniform failure/retry. Ordered outcomes use
`Batch<WorkState<T>>` or `Batch<Result<WorkState<T>, WorkError>>`, with exactly one
item per valid input. An outer `Result<_, WorkError>` remains supported.
Uniform output is serialized once; ordered serialization failures affect only
that item. Cardinality mismatch fails the valid invocation. Bare `Batch<T>` is
not a shorthand for per-item outputs. Invalid historical inputs fail individually.
Batch handlers do not expose `TaskId`, `Continuation`, state, or resume input.
A returned suspension terminally fails that item; sleep and spawn remain unavailable.

Local batching and `TaskLaneLock` are orthogonal. An ordinary lane can batch;
a locked lane may also batch the matching task names inside a claimed cohort.
The lock controls when a cohort reaches the local queue, not the handler type.

## Complete, Suspend, Sleep, Retry, And Fail

Use `WorkState` for Work outcomes and `FlowState` for Flow outcomes:

```rust
use vyuh::prelude::*;
use std::time::Duration;
use vyuh::tasks::WorkState;

let done = WorkState::complete(());
let suspended = WorkState::<()>::suspend(state)?;
let sleeping = WorkState::<()>::sleep(state, Duration::from_secs(30))?;
let retry = WorkError::retry("try again using the lane's backoff policy");
let failed = WorkError::fail("permanent failure");
```

Use `?` to convert framework errors into the handler's `WorkError` or `FlowError`.
These conversions log the underlying error and produce a safe terminal diagnostic;
no raw framework/database error is copied into persisted results. A runtime error
becomes `Task operation failed`; a framework error becomes `Task handler failed`. Messages passed explicitly to `WorkError::retry` and `WorkError::fail`
are application-owned durable summaries and must not contain secrets.
Retry is never inferred from `ErrorKind`; return `WorkError::retry(...)` when
the task should be tried again later. Handlers cannot choose retry timing or
attempt limits; the selected task lane owns both.

## Suspend And Resume

External responses must be durably retried when `resume` returns `false` because
suspension has not committed yet. Vyuh does not buffer early resume responses.

Suspension is the lifecycle state for tasks that cannot continue until something else happens:
approval, payment confirmation, a webhook, a file upload, or another application
event.

When a task suspends, it stores private `state`. The task becomes durable and
inactive. It does not consume a worker slot or keep a Rust future alive.

Resume targets a specific task ID:

```rust
let receipt = site.tasks().submit(ApprovalRequest {
    document_id: 101,
    title: "Budget".into(),
}).await?;

let resumed = site
    .tasks()
    .resume(receipt.id(), ApprovalDecision::Approved {
        approver: "carol".into(),
    })
    .await?;
```

`resume` stores the input inside `{"Ok": value}`, moves the suspended task back to
pending, notifies the local worker, and returns `true` when it changed the task.
It returns `false` when the ID is absent, cancelled, or no longer suspended.

Use `resume_failed(id, TaskFailure::new(None, "safe explanation"))` to deliver an
external failure instead. These remain independent operations; child completion
does not call either method. Neither method may be used to interrupt a child wait.

### Wait for a shared event

Single-item Work and Flow handlers can return `WorkState::wait(topic, state)?`
or `FlowState::wait(topic, state)?` to wait once for the same named event.
The task checkpoints and suspends without occupying an execution slot.

```rust
let publication = site.tasks().publish("order:123:approval:7", approval).await?;
// publication.resumed: the number made ready in this transaction (at most 128).
// publication.more: an additional waiter was observed.
```

Topics match exactly and must be nonblank, NUL-free, and at most 256 UTF-8
bytes. The payload uses the same successful resume envelope and configured byte limit
as direct resume. Direct `resume` and `resume_failed` cannot consume a topic
wait. Child completion and sleep/wake are separate.

Publications are not retained for future waiters. A wait must commit before
it can receive one. Larger payloads reach fewer waiters per call to bound the bytes copied. Vyuh never repeats a publication automatically; a caller
may publish again when `more` is true, but that call may reach new waiters.
Use a different topic for each event occurrence when late duplicate
publications must not release a later wait. A missing acknowledgement does
not prove rollback. Keep must-not-miss events in application storage and
use sleep/polling as a fallback.

## Cancellation

```rust
site.tasks().cancel(receipt.id()).await?;
```

`cancel` returns `Result<(), TaskRuntimeError>` after the store transaction has
acknowledged terminal cancellation. Pending, suspended, or running tasks become
`Failed`, retain `cancelled = true`, and store `Err(TaskFailure)` with the task ID
and message `Task cancelled`. Missing and already-terminal tasks are idempotent
no-ops. `TaskInfo::cancelled()` distinguishes a cancelled failure from other failures.

Cancellation uses the same atomic commit machinery as handler outputs; there is
no intermediate intent update or later cancellation flush. It does not wait for
lane polling, rates, or lifecycle hooks. Once cancellation commits, later handler
outputs are stale and cannot complete, retry, checkpoint, or spawn from that task.
If terminal completion commits first, cancellation does nothing. Cancelled tasks
cannot be resumed.

On SQLite, if a concurrent write invalidates the snapshot before commit
(`SQLITE_BUSY_SNAPSHOT`, 517), Vyuh retries that cancellation batch once in a
fresh transaction. This applies to `cancel` and each batch in `cancel_tree`,
not to caller-owned `cancel_tx` transactions. A second failure, any other store
error or an uncertain commit acknowledgement is returned to the caller.
An acknowledgement error can occur after the database committed; retrying
cancellation is safe and idempotent. Successful cancellation does **not**
acknowledge that an already-running handler has stopped.

A cancelled single child delivers its failure to its suspended `spawn` parent
atomically; the parent continues through committed input delivery or a later claim. Within `all`, cancellation
counts as one terminal child, but the parent still waits for every other member
before receiving the ordered results.
Using `cancel(id)` on a parent does not cancel its children, and their later results cannot
revive it. Normal terminal cleanup applies to the cancelled task.

Use `site.tasks().cancel_tree(root_id).await?` to cancel a top-level Flow and
its active descendants, including nested Flows. A missing ID is a no-op; a
Work or nested Flow ID is rejected. Each batch commits independently. A
successful call found no active descendants on its final scan. If interrupted
or a database error occurs, call it again with the same ID, even if the root
is terminal. There is no background worker. This does not cancel independent
submissions, change already-terminal results, or undo external effects.

For long-running single Work, request `Cancellation` next to `Data<T>` and
call `cancellation.is_cancelled().await?` between expensive operations.
Extraction is free of I/O; **each call** reads the task's committed flag. A
false result is not a guarantee against cancellation immediately afterward.
Flow and batch Work do not expose this extractor.

After acknowledgement, the submitting dispatcher sends a best-effort local
notification. A runner removes matching items still in its lane queues without
creating another output or changing uncommitted accounting. Other queued items
keep their order; no execution permit is needed for a skipped item. There is no
retained cancellation cache or per-task lookup on the execution hot path.

**Cancellation never interrupts a running handler**, single or batch. Its later
output is rejected as stale. Batch siblings complete normally;
cancelling one member does not deliberately replay the others. Execution permits
remain held until completion collection, just as for ordinary work. A hung
handler can delay lane idle and graceful shutdown, but not durable cancellation
or parent delivery. A resumed parent may therefore run before its cancelled
child's external effects finish. Ownership loss and runner termination retain
their separate abort behavior.

Notifications are local and bounded, not cluster broadcasts. A task on another
runner, a claim response still in flight, or notification lag can therefore
allow already-claimed work to execute. Its output cannot overwrite the terminal
row. Cancellation cannot undo external effects. Parent execution remains subject
to ordinary polling, rates, concurrency, batch thresholds, and lane hooks; there
is no cancellation scan or watcher.

Use `tasks.cancel_tx(&mut tx, task_id)` to cancel a task and update application
data in the same database transaction. Use the site's task database and schema.
Cancellation and any parent update commit or roll back together. Vyuh leaves
commit and rollback to the caller and does not send the local queue-eviction
notification, so already-claimed work may still execute. If the call errors or
is dropped, roll back the transaction or a savepoint created before the call.
Keep the transaction short: the existing cancellation locks are held until it
ends, alongside any application locks.

Task snapshots held by runners and handlers remain immutable. All authoritative
mutations, including cancellation resolution, happen inside the store. Existing
deployments must follow the [coordinated task-store upgrade](#upgrading-existing-task-stores)
with workers and writers stopped.

## Sleep And Continuation

Sleep is a durable checkpoint for single-item Work and Flow. The handler saves
state and chooses a delay before the task becomes eligible for another claim:

```rust
WorkState::sleep(state, Duration::from_secs(30))?
```

Flow uses the equivalent `FlowState::sleep` when coordinating Work children.
Use Work sleep to poll an external system or process another chunk later.
On the next invocation, `Continuation::state()` contains the checkpoint and
there is no resume value. Sleep starts a new step; it does not consume the old
step's retry budget. Use `WorkError::retry` for a transient failure within a step.

Sleep is durable. If the process exits while a task is sleeping, the task
remains pending with a future `ready_at` time and can be claimed after that
time when workers are running again.

### Wake a pending task early

`site.tasks().wake(task_id).await?` advances a future `ready_at` on a Pending,
ownerless, non-cancelled task and returns `true` if it changed the timer. It
works for sleep, delayed submission, or retry backoff. Already-due, missing,
running, suspended, and terminal tasks are not changed. Wake doesn't carry a
resume value or make the handler run inline. Existing notifications prompt a
poll; lane gates still apply.

For webhook-assisted polling, persist the external result first, then call
`wake`. The next Work invocation checks the result for the operation in its
checkpoint. A stale webhook can trigger an early check, but cannot supply a
result to the wrong wait. Wakes while a task is running aren't buffered; the
next scheduled check is the fallback. Keep an absolute deadline in the
checkpoint if an early check shouldn't extend the wait.

## Submit Tasks

Submit by registered data type:

```rust
let receipt = site.tasks().submit(SendEmailJob {
    to: "user@example.com".into(),
    subject: "Welcome".into(),
}).await?;
```

The receipt is `Queued(id)` for a newly inserted task or `KeyHeld` when a
handler-scoped key prevented insertion. `.id()` returns a task ID only for
`Queued`. `KeyHeld` does not identify the previous task or promise that the key
is still held when the receipt arrives.

Use `submit_many` to enqueue up to 10,000 inputs in one store transaction,
independently of claim, commit, and ingress sizes. Larger batches are rejected
before any input is written. A full ingress channel falls back to durable Pending
insertion rather than rejecting a submission. Use
`submit_many_with` for a shared lane and initial delay:

```rust
use vyuh::prelude::*;
use std::time::Duration;
use vyuh::tasks::TaskOptions;

let receipts = site.tasks()
    .submit_many_with(
        jobs,
        TaskOptions::new()
            .lane(EMAIL)
            .delay(Duration::from_secs(300)),
    )
    .await?;
```

Submission is durable before it returns. Eligible tasks may enter local ingress
after commit; others remain Pending for polling. A bounded bulk submission
is atomic and its receipts preserve input order. A held key skips just that
input; a real validation or store failure rolls back the whole batch.
Within a batch the first occurrence of a key is tried. An empty batch succeeds
with no receipts.

Both `submit_with` and `submit_many_with` accept `TaskOptions::lane` to route new
tasks to an existing configured lane instead of the handler's default.
The input type still selects the handler, and every input in a bulk call uses
the same lane. Unknown lanes fail submission rather than falling back.
Retries, sleep, and resumption keep the stored lane. `spawn_with` and
Pravah dispatcher Work requests accept the same option. For `all`, use
`FlowAllIn` to choose lanes per child. Transaction-owned submissions and
schedules continue using the registered lane.

Option builders are infallible. The submission call reports invalid inputs,
generated keys, lanes, or durations.

Idempotency belongs to the static task definition, not a particular submission:

```rust
fn email_key(job: &SendEmailJob) -> String {
    format!("welcome:{}", job.to)
}

let definition = TaskDefinition::new("send_email")
    .lane(EMAIL)
    .idempotency(TaskIdempotency::new("email-v1", email_key));
```

Reusing a held key returns `KeyHeld` whether the payload matches or differs.
Routing a new submission to a different lane does not change key identity or move
the task that holds it. Retention comes from the task's stored lane when it becomes
terminal. With no positive retention, that same commit releases the key. Positive
retention is a minimum: periodic maintenance releases the hold after the deadline.
Submitting again does not release an overdue hold or delete task history.

### Release retained keys early

`tasks.release_idempotency(&task_ids).await?` explicitly overrides retention
for terminal tasks. It returns the number of holds removed, up to 10,000 input
IDs per call. Missing IDs, duplicates, nonterminal tasks, and tasks that no
longer hold a key do not affect the count. An empty slice returns zero.

Release keeps the task, its result, and its original retention deadline for
inspection. Reusing a released key creates a new task; repeating release by the
old task ID cannot affect the new owner. For shared Work, existing subscribers
keep their results, but future submissions no longer join the released publisher.

### Share the result of keyed Work

Use `TaskOptions::new().shared()` with `submit_with`, `submit_many_with`,
or `FlowState::spawn_with`. In an ordered `all`, opt in separately for each child:

```rust,ignore
FlowState::all(
    FlowAllIn::new()
        .with_options(render, TaskOptions::new().shared())
        .with(load_preferences),
    checkpoint,
)?
```

The first shared request for a free key executes normally. A matching request
gets a separate durable task ID and the same persisted result, without another
handler invocation. It waits while the publisher is live. If the publisher has finished and still
holds its key, late subscribers receive its retained result immediately up to
the transaction’s copy budget; an internal drainer delivers the rest.
Sharing matches only the handler and idempotency key. If inputs differ, the first
publisher's input, lane and schedule win. Encode tenant or execution-affecting
options in the key if they must not share. An ordinary key holder still rejects
a subscriber. There is no 32-subscriber admission cap. A contended shared
submission can return a serialization conflict; that attempt rolled back and can be
retried, unlike an unknown commit acknowledgement.

Sharing uses private task-ID topics. Public `wait`, `publish`, and `resume`
cannot resolve these subscribers. Cancelling a subscriber leaves the publisher
and its other subscribers alone. A cancelled publisher delivers its terminal
failure by the same mechanism as success. Up to 32 waiting subscribers finish
with the publisher. On overflow Vyuh creates one internal Work task in the
publisher's lane. It delivers subsequent pages of up to 32; each page, its
parent updates and its checkpoint or completion commit atomically. The
publisher can be terminal while an earlier subscriber is still waiting.

The drainer is visible in the task list, but its ID is never a submission
receipt or workflow child. It uses normal lane limits and retry rules. If an
operator cancels it, or crashes exhaust its attempts before the next page
commits, already-delivered results stand and remaining waits can stay suspended.
Releasing the key does not redirect old waits to a newer publisher.
On SQLite, large writes can also delay work in other lanes.
For large artifacts, return a small reference to the stored artifact instead
of copying the artifact into every task result.

Sharing does not make external effects exactly once: the publisher follows the
normal retry and recovery rules.

A single-item Work handler can opt in to `IdempotencyKey` before its `Data<T>`
argument. The extractor works with `#[bundles::work]` and direct `bundles::work`
registration:

```rust
async fn send_email(key: IdempotencyKey, Data(job): Data<SendEmailJob>) -> Result<(), WorkError> {
    send_to_provider(&job, key.as_deref()).await
}
```

In a manual `Flow::advance`, use `continuation.idempotency_key()`. Both accessors
return `Option<&str>`: `None` means the task has no key. They read the stored key
without querying the store or recomputing the rule. A child uses its own key, not
its parent's. Batch handlers do not expose a single key for the invocation.
Vyuh scopes keys to the registered task; namespace them if a downstream provider
uses a wider scope.

Initial delayed execution is `TaskOptions::delay`, timed continuation is
`WorkState::sleep` or `FlowState::sleep`, and recurring creation belongs in emitters. A
task-targeted cron or periodic emitter stores one durable `vyuh_schedules`
cursor and coalesces missed occurrences after restart. Recurring creation belongs
to that emitter; orchestration within each occurrence belongs to Flow.

### Submit inside an application transaction

Use `submit_tx` or `submit_many_tx` to commit application changes and task
submission together. Both use default options and the same typed registration
and idempotency rules as ordinary submission.

```rust
let pool = site.db();
let mut tx = pool.begin().await?;
// Write the order using &mut tx, then stage its receipt task.
let receipt = site.tasks().submit_tx(&mut tx, SendReceipt { order_id }).await?;
tx.commit().await?;
let task_id = receipt.id();
```

These methods require a database backend and a transaction targeting the site's
task database and schema. Vyuh does not begin, commit, roll back, or retry the
transaction. A new receipt is provisional until commit. On submission error or
cancellation, roll back the transaction or a savepoint created before submission
before continuing; an idempotency reservation may have been written.

Workers can claim newly submitted tasks only after commit. PostgreSQL's existing
wake notification is delivered on commit. Without a wake hint, an idle worker
discovers the task on its next fallback poll (`fallback_poll_interval`, five
minutes by default). Transactional submissions do not use immediate local
delivery. Submit near the end of the transaction and commit promptly, since inserts and
idempotency checks hold their database locks until the transaction ends.
Ordinary `submit` and `submit_many` still commit independently.

## Lanes, Throughput, And Rate Limits

Named lanes isolate slow work without introducing priority. Each lane owns a
bounded local queue and per-worker Work concurrency quota. One dispatcher rotates
the lanes fairly. Work concurrency bounds effectful invocations; shared resident
input/output accounting also bounds Flow advancement.

These controls have different jobs:

| Control | What it bounds or groups |
|---|---|
| `TaskConf::concurrency(n)` | Work invocations through collection of their outcomes into the shared buffer |
| `TaskConf::db_concurrency(n)` | Runner-managed database operations through application of their responses; default 1 |
| `TaskLaneConf::new(lane, n)` | Per-runner lane Work concurrency and ordinary Work refill capacity |
| `TaskLaneConf::claim_batch_size(n)` | Maximum rows per lane claim; default 1,024 |
| `TaskConf::commit_batch_size(n)` | Maximum outcomes per shared flush; default 1,024, not output-buffer capacity |
| `TaskConf::ingress_capacity(n)` | Direct-submission channel capacity; default 4,096 |
| `#[bundles::work_batch]` | Matching, eligible inputs already queued locally; never waits |
| `TaskLaneLock::new(n).deadline(duration)` | Owner-held accumulation threshold before claiming a cohort |
| `TaskConf::max_all_children(n)` | Maximum fan-out per `all`, not execution concurrency |

All three size settings accept 1–10,000. A lane lock's cohort size must fit that
lane's claim batch size. Database bulk writes are chunked internally for backend
parameter limits; channel capacity does not control SQL chunk size.

Increasing a claim batch size does not override concurrency, rates, poll gates,
or the availability of ready work. Ordinary lanes keep independent input queues;
all lanes share the outcome buffer. Fan-out flushes additionally bound expanded
child writes without splitting an `all` group across transactions.

Work-only queue prefetch uses a fixed hysteresis rule: Vyuh refills a lane only when its
queued work is below half of that lane's concurrency quota, then claims up to
the lane's normal free capacity. Refill capacity subtracts running invocations,
queued tasks, and completed-but-uncommitted task outcomes from the lane quota.
This applies to every outcome, not just fan-out. Batch completion counts every
item until its outcome is acknowledged, although execution uses one handler slot.
Claims, flushes, and lane coordination are independent database operations.
A lane with no refill capacity is skipped without querying it. Pending claims
reserve capacity; buffered and in-flight outputs retain refill pressure until acknowledged.

Execution and completion collection continue while database calls are pending.
The process-local pipeline is:

```text
DB claim → lane queue → execution → completion channel → shared output buffer → DB commit
```

Work completion messages carry their global and lane permits; the collector releases
them only after buffering all accepted outcomes. Database permits are separate,
and external submissions and inspections do not consume that runner budget.

One FIFO output buffer serves all lanes. Its normal flush interval is independent
of input-lane idle and rate deadlines. With `db_concurrency` above one, eligible
claims and flushes can overlap. FIFO describes admission, not transaction commit
order. A flush never recursively executes a child or forces an immediate claim.
`commit_batch_size` is an upper bound, not a minimum: a due flush can send a partial
batch. It does not wait for every lane or for a full buffer.

Transient database errors retain their request and retry no earlier than the next
poll interval. An uncertain commit is reconciled using its retained batch and
current ownership/attempts before anything is dispatched or acknowledged.
Permanent database and internal protocol errors stop the runner.
Graceful shutdown stops new claims
and queued dispatch, lets executing handlers finish, and persists their outputs.
After all admitted database operations settle, one update returns this node's
remaining running claims to pending. Transient give-back failures retry on poll
boundaries; successful shutdown is reported only after acknowledgement.

A death watchdog applies while database operations are executing or unresolved.
It expires after six heartbeat intervals without a successful runner database
operation (72 seconds by default). Any acknowledged operation, including a
heartbeat, resets it. Idle standalone runners have no armed watchdog and perform
no extra liveness SQL. A successful heartbeat does not resolve another failed
operation or conceal its degraded health.

Expiry or a confirmed missing node stops the task runner, not the whole
application. Local work is discarded as unacknowledged; there is no automatic
re-registration. Already-issued SQL and external effects may still finish.
Ordinary successful operations gain no recovery queries. Error-path current
reads can wait for database locks, while the runner continues execution,
collection and independent operations.

Startup reclaim and shutdown give-back preserve checkpoints, resume input,
results, cancellation intent, join state, and retry counters. They clear task
ownership and advance Running tasks' internal readiness timer using database time.
Waiting Flow checkpoints retain their status and scheduled readiness. Returned
queued tasks retain their already-charged claim attempt; the next ordinary claim
still enforces retry exhaustion and cancellation. These boundary updates add no
hot-path queries and do not release or bypass durable lane locks: existing
token-fenced coordination and lease expiry still apply. External effects are not
undone. Clustered abandonment is handled by heartbeat retirement and ordinary
claims. Recovery preserves the same ownership fencing and atomic workflow writes.

```rust
use vyuh::prelude::*;
use std::time::Duration;
use vyuh::tasks::{TaskConf, TaskLane, TaskLaneConf, TaskRate,
    TaskRetry, DEFAULT_TASK_LANE};

const EMAIL: TaskLane = TaskLane::new("email");
const EXPORTS: TaskLane = TaskLane::new("exports");

let tasks = TaskConf::default()
    .concurrency(10)
    .commit_batch_size(100)
    .ingress_capacity(250)
    .poll_interval(Duration::from_secs(1))
    .fallback_poll_interval(Duration::from_secs(300))
    .lease_duration(Duration::from_secs(300))
    .lane(TaskLaneConf::new(DEFAULT_TASK_LANE, 6).claim_batch_size(100))
    .lane(TaskLaneConf::new(EMAIL, 2)
            .retry(
                TaskRetry::exponential(5, Duration::from_secs(10))
                    .max_delay(Duration::from_secs(300)),
            )
            .rate_limit(TaskRate::per_second(10).burst(5))
            .global_rate_limit(TaskRate::per_minute(60).burst(10))
            .idempotency_retention(Duration::from_secs(30 * 24 * 60 * 60)))
    .lane(TaskLaneConf::new(EXPORTS, 2));
let conf = SiteConf::default().tasks(tasks);
```

A site may configure at most 32 lanes. Names are stable lowercase descriptors,
quotas must be positive, and their sum cannot exceed global concurrency.
Each lane also owns its retry limit and exponential backoff. The default is
five handler attempts per continuation step, beginning at one second and capped at five
minutes. A retry after attempt `n` waits `initial_delay * 2^(n - 1)`, bounded
by `max_delay`. This policy cannot be overridden by a submission or handler.
`TaskInfo::attempts()` counts lifetime attempts; `step_attempts()` counts attempts
on the current step, not attempts remaining. Single-item Work handlers can request
`attempt: StepAttempt` before `Data<T>`. Use `attempt.number()` for the current
attempt and `attempt.is_last()` to tell whether requesting a retry would exhaust
the budget. This uses the task's actual lane, including submission-time routing
overrides. With a one-attempt policy, the first attempt is already the last.
Flows read the attempt number with `continuation.step_attempts()`. The first claim
of each step sees 1; retries and abandoned-task reclaims advance it. A committed
`suspend`, `sleep`, `spawn`, or `all` resets it for the next step.
Both rate controls apply to Work, not Flow advancement. `rate_limit` is an
inexpensive in-memory token bucket owned by the local site runner.
`global_rate_limit` coordinates Work starts across workers sharing a durable
task store. Configure either one independently, or configure both when each
start must satisfy local smoothing and a shared external quota. Global permits
are reserved with claimed rows in the same transaction and in batches, so a
high-throughput lane does not require one rate-state write per task. The memory
store coordinates a global limit only among runners sharing that in-process
store. Restarting a runner restores its local burst, and adding processes
multiplies a local-only limit.

### Tuning Fan-Out And Batching

`all` is durable fan-out, not a single bulk handler call. A parent that creates
`N` one-step, non-batched children and then completes normally needs `N + 2` invocations,
before retries or additional checkpoints. Child insertion, result persistence,
parent counters, and claim-time result collection all have a cost. Completion
updates are batched by parent; there is no required SQL statement per child.

Tune the actual child lane before increasing `max_all_children` or `commit_batch_size`:

- Lane and global concurrency, rate permits, and uncommitted outcomes constrain
  refill capacity. A large claim bound cannot override those limits.
- `db_concurrency` permits overlapping eligible operations, but also increases
  demand on the database pool and database locks. Leave capacity for application
  queries; increasing it is not a guaranteed throughput improvement.
- A shorter poll interval reduces scheduling delay but can create more partial
  claims and flushes. Measure completed workflows as well as individual tasks.
- Use `work_batch` when the effect itself benefits from processing queued inputs
  together. Each item still has its own result, retry policy, and durable record;
  batching does not bypass the join or its combined resume-size limit.

For diagnosis, compare handler duration with queue and commit latency, actual
claim/flush sizes, and database contention. Keep parent and child lane capacity
visible separately. No setting removes the cost of persisting each child.

## Durable Lane Ownership

A lane can opt into cluster-safe ownership when external capacity has a real
idle cost, such as a GPU process or compute server:

```rust
use std::time::Duration;
use vyuh::{Error, Service};
use vyuh::tasks::{TaskLaneContext, TaskLaneLock};

async fn stop_gpu(
    gpu: Service<GpuManager>,
    lane: TaskLaneContext,
) -> Result<(), Error> {
    gpu.stop(lane.lane()).await
}

async fn start_gpu(
    gpu: Service<GpuManager>,
    lane: TaskLaneContext,
) -> Result<(), Error> {
    gpu.ensure_running(lane.lane()).await
}

let gpu = TaskLaneConf::new(GPU, 8).lock(
    TaskLaneLock::new(32)
        .deadline(Duration::from_secs(2))
        .idle_after(Duration::from_secs(30))
        .on_idle(stop_gpu)
        .on_busy(start_gpu),
);
```

`TaskLaneLock::new(32)` is a scheduling threshold, not a batch-handler API.
Candidates remain pending until 32 ready rows have accumulated or the oldest
ready row reaches the optional `deadline`. Vyuh then claims a bounded cohort
and invokes ordinary handlers per task or explicitly batch-registered handlers
over matching rows already in that local cohort. Task durability, retry, rate,
and owner fencing remain per row.

One worker owns the lane through accumulation, execution, and commit. Ownership
uses a renewable store-time lease and an opaque token. A replacement can take
over after expiry, while the token prevents a stale worker from renewing lane ownership,
committing outcomes, applying hook results, or releasing the replacement's
lease. Handler and hook execution never holds a database transaction.
`TaskConf::lease_duration` controls this lane lease only; individual tasks use
node ownership and heartbeat-based abandonment recovery instead.

`idle_after` is continuous-empty debounce. Scheduled future work does not keep
the lane busy; its readiness time becomes a wake deadline. Ready work resets the
debounce. After the lane drains, `on_idle` runs before ownership is released.
When work later becomes ready, `on_busy` must succeed before any task in that
lane can be claimed.

Lifecycle hooks are extracted Vyuh callables, not durable tasks. They run in
independently spawned futures, do not consume `TaskConf::concurrency` or lane
task concurrency, and do not block polling, commits, or other lanes. Configure
both hooks or neither. Prefer function items as shown above and obtain mutable
configuration through site services; captured process-local closures are not a
cluster-stable configuration identity. Hooks must remain asynchronous and must
delegate blocking integration work with `spawn_blocking` or to an external
service.

Hook calls are at least once and must reconcile the desired external state.
An idle-hook failure releases ownership and fails open, but another idle attempt
is suppressed until real work runs and drains. A busy-hook failure releases
ownership, leaves work pending, and fails closed until a later normal poll
retries it. Panics become bounded failures. A hung hook holds only its lane in a
transition while the owner lease continues renewing; shutdown or ownership loss
aborts the local future.

Only locked lanes use the lane-lock table and bounded owner coordination query.
Ordinary lanes retain their existing claim query, and task submission never
reads or writes lane ownership state.

Lane lease renewal uses the central database-work pipeline and its semaphore.
The scheduler includes normal polling, useful-work, fallback, and half-lane-lease
deadlines; there is no separate per-lane poller or task-lease renewal stream.

Reusable bundles can contribute a complete default for a named lane without
changing `bundle!` syntax:

```rust
let bundle = bundles::bundle! { send_email }
    .with_conf(bundles::conf().task_lane(TaskLaneConf::new(EMAIL, 2)));
```

The application remains authoritative: `TaskConf::lane(...)` replaces that
contributed definition by name. A task that declares an unavailable lane uses
`default` with a startup warning by default. Use
`TaskConf::missing_lane(TaskLanePolicy::RequireConfigured)` to make that a
site-construction error instead:

```rust
use vyuh::tasks::TaskLanePolicy;

let tasks = TaskConf::default()
    .missing_lane(TaskLanePolicy::RequireConfigured);
```

Bundle defaults cannot configure `default`, and duplicate contributed lane
names are rejected.

Removing a configured lane never silently moves its work. Non-terminal orphaned
tasks prevent worker startup. After running work drains, explicitly call
`site.tasks().reassign_lane(OLD, NEW)` before deploying the configuration that
removes the old lane. This is an administrative migration, not part of normal
submission. It leaves completed tasks and their existing key expiry untouched.

## Adaptive Polling And Ownership

`poll_interval` is the short backlog interval. A lane whose candidate query
fills its requested batch is revisited after this interval when it has capacity.
`fallback_poll_interval` is the maximum idle recheck interval. Future
`ready_at`, lane-lease expiry, and rate-token deadlines wake the runner at their
store-relative database time when they are earlier. Deadlines are tracked per
lane, so activity in one lane does not force an idle or rate-limited lane to
query early.

Local submission, cancellation, resume, handler completion, and outcome commit mark the local
runner for its next eligible operation; they never create an early background store
query. PostgreSQL also supplies generic and owner-specific committed wake hints
through LISTEN/NOTIFY. These shorten discovery without bypassing the normal poll
gate. On other backends, or when a hint is missed, work submitted by another process
may wait until fallback polling; choose that interval accordingly.

Individual tasks have node ownership, not timed leases. Node retirement clears
ownership, after which ordinary claims can reclaim abandoned Running tasks.
Standalone startup instead returns prior running claims under its singleton
deployment contract. Reclaiming consumes another attempt and, for Work, a rate permit.
A stale node or attempt cannot commit an outcome.

When observability is enabled, Vyuh exports bounded-label task counters for
submission receipts and conflicts, claims and abandoned-task reclaims, handler starts
and lifecycle outcomes, node heartbeats, lane ownership loss, and store failures.
Batch handlers additionally expose invocation and item counters by registered
handler name.
Queue, handler, and outcome-commit durations are exported without dynamic
application-data labels. Handler and lane labels come only from the immutable
site registries.

## Runtime Health

Building a site configures its task store without querying task tables. This
keeps migration commands and producer-only sites independent of worker startup.
Submission does not lazily initialize workers. Starting the site runtime validates
retained task registrations and prepares rate/lane coordination rows, reclaims
standalone tasks, then registers the node before claims begin in both modes.
Startup failure prevents the worker from starting.

Task runtime health is updated from initialization and acknowledged runner database
operations; readiness checks never issue an additional task-store query. The default
requires successful task initialization and then tolerates transient operation
failures while recovery is pending:

```rust
use vyuh::tasks::{TaskConf, TaskReadiness};

let tasks = TaskConf::default()
    .readiness(TaskReadiness::startup_only());
```

For task-critical sites, make readiness fail after a consecutive failure
threshold. A successful database operation restores healthy status only once no
request remains awaiting retry or undergoing recovery:

```rust
let tasks = TaskConf::default()
    .readiness(TaskReadiness::after_failures(3));
```

`TaskReadiness::disabled()` keeps task health visible in metrics and the
console but excludes it from `/readyz`. Metrics expose the current readiness
gauge, consecutive store failures, and the last healthy database acknowledgement.
A successful heartbeat can reset the contact watchdog without clearing unresolved
operation failures. Terminal runner faults, retirement, and watchdog expiry mark
task health unhealthy even under `startup_only`; they do not restart the runner.
The console exposes only safe state and failure-class diagnostics.

## Stores

With a database backend feature enabled, Vyuh stores tasks durably:

- `postgres`: `vyuh_tasks`
- `mysql`: `vyuh_tasks`
- `sqlite`: `vyuh_tasks`

Durable stores use framework-owned tables for task lifecycle records,
node registrations (`vyuh_task_nodes`), idempotency ownership, per-lane rate
buckets, opt-in lane-owner leases, and durable schedule cursors.
The runtime has no runtime-policy table, deployment fingerprint checks,
or policy-row locks. Submission validation and task/lane ownership fencing remain.
Deployments are responsible for compatible worker configuration; version-based
admission is deferred. The lane-owner table has one primary-key row per configured locked lane and no foreign keys or secondary
indexes.

Claims and output flushes are independently paced, batched transactions.
Ordinary lanes never consult lane-lock storage. Optional rates, lane ownership,
and workflow transitions require additional bounded statements. Eligible ordinary
PostgreSQL claims combine selection, ownership assignment, returned snapshots,
and wake hints into one data statement inside a transaction. This is not a promise
of one statement for global-rate, locked-lane, or join-materialization paths, and
excludes transaction control. SQLite uses its transactional claim path.
Flushes apply transitions in Rust with batched Mool writes in one transaction;
they retain task ownership locks but do not read deployment policy.
Periodic maintenance releases due retained keys. A key can remain held beyond its
retention deadline until maintenance commits. Task renewal is replaced by node ownership;
the ownership FK adds engine-level validation and locking, not a per-claim node query.

Persistent task tables are migration-owned. Apply the application's Mool/Gaman
migrations before starting task workers; `Site::build` never creates or alters
task tables. This makes schema changes reviewable and prevents a replica from
changing production DDL during startup.

### Upgrading Existing Task Stores

PostgreSQL and SQLite databases that already hold task keys in a separate owner
table apply the offline, non-destructive `0018_task_key_holds` template after
`0017_local_sticky` before starting workers with the new receipt API. See the
[task-protocol upgrade notes](https://github.com/vivsh/vyuh/tree/main/vyuh/migrations/task_protocol).
Do not use the legacy reset below for that upgrade. The old table remains
intact but stops tracking writes; old and new writers cannot share the store.

Stop all workers and writers, back up, and integrate the backend-specific
[task-protocol templates](https://github.com/vivsh/vyuh/tree/main/vyuh/migrations/task_protocol)
`0013_reset_tasks` and `0014_node_pipeline` into the application's Gaman ledger.
This is a **destructive upgrade**: every old task, result, continuation, join and
idempotency reservation is deleted. Schedule cursors, rate balances and lane
lifecycle state are preserved. Existing lane ownership expires normally.

The schema migration replaces string task owners with nullable UUID node
ownership and its FK, and removes individual task lease columns and deployment
fingerprint storage. SQLite requires Gaman's predecessor-aware rebuild with FK
enforcement enabled; MySQL/MariaDB DDL is non-atomic. Both steps require offline
schema locks. Review application-specific foreign keys and indexes before applying.

There is no automatic downgrade, mixed-version operation, startup migration or
retained-task compatibility layer. Backups are the only recovery path for deleted
old tasks. Fresh installations generate only the current desired schema.

Public cancellation now returns `Result<(), TaskRuntimeError>` after terminal
persistence or an idempotent no-op; it never acknowledges stopped execution.
Task inspection exposes `node_id()` instead of an individual task lease deadline.
`FlowConf::revision` and `Flow::compatibility` have been removed because they
provided no admission guarantee. Keep workers' handler, checkpoint and lane
configuration compatible through coordinated deployments.

### Runtime And Backend Selection

Claims, commits, runner queues, and persistence records remain internal. The
ordinary task API exposes typed submission, cancellation, resumption, reassignment, and
read-only inspection.

Task workers start only in the serving runtime. Commands can submit durable
tasks, but they do not claim or execute them themselves.

With no backend feature enabled, Vyuh uses `MemoryTaskStore`. This is good for
quick starts, local experiments, docs, and tests that do not need durability. It
is not a production durable queue. A production site with registered tasks and
no durable backend is rejected during site construction. Database rate limits
configured with `global_rate_limit` are store-wide; the memory store coordinates
them only within its process. `rate_limit` always remains local to one site
runner regardless of backend.

Use Postgres for production multi-worker deployments by default. SQLite is for
embedded, local, and single-process durable execution. MySQL/MariaDB implement
the same task-store contract and have backend-specific migration templates, but
remain experimental; validate migration and concurrent-worker behavior against
your application's workload before production use.

## Examples

The canonical runnable task example is:

```sh
cargo run -p vyuh --example tasks
```

It covers:

- Unit and typed-output Work handlers.
- Fallible task handlers, lane retry/rate configuration, and bulk submission.
- Atomic single-child spawning and result delivery to a Flow.
- Synchronous Flow suspend/resume with `Continuation<S, R>` and `FlowState`.

This chapter also shows equivalent direct registration, ordered batch outcomes,
and a complete `all` handler pair above.

## Failure Modes

- Unregistered task data types return `TaskRuntimeError::TaskNotFound`.
- Work `WorkError::Fail`, Flow `FlowError`, and panics become terminal failures.
  Work `WorkError::Retry` requests lane-controlled retry. Using `?` on a
  `vyuh::Error` or `TaskRuntimeError` converts it to the handler's terminal error;
  `Result<_, vyuh::Error>` is not the task-handler decision contract.
- Stale workers cannot overwrite tasks they no longer own.
- Stale lane owners cannot renew lane ownership, commit outcomes, or apply lifecycle
  results after another owner takes over.
- Lane lifecycle hooks may repeat after lease recovery and therefore must be
  idempotent reconcilers rather than one-shot external effects.
- Clustered abandoned tasks become reclaimable after node retirement; lane gates
  and polling can delay execution. Standalone recovery requires the prior runner
  to have stopped. Reclaimed attempts may repeat external effects.
- Retried tasks become failed when their lane's per-step attempt budget is exhausted;
  lifetime invocation count is not that budget.
- A held key skips that submission input; other valid inputs retain their original
  receipt order. A held child key instead rejects its entire workflow group.
- An unavailable declared lane falls back to `default` with a warning unless
  `RequireConfigured` is selected. Persisted nonterminal work in a removed lane
  blocks startup until it is explicitly reassigned.
- `resume` returns `false` for absent, non-suspended, or cancelled tasks. Responses
  arriving before suspension commits must be retried by the application.

## Current Limitations

- No exactly-once guarantee.
- No retained topic events.
- No durable per-attempt audit history.
- Manual Flow supports sequential, nested, and homogeneous or mixed-type parallel
  `all` joins.
  Optional Pravah graphs use the same runtime; graph parallelism is not automatically
  converted into durable `all` groups.
- First-completion `select` is a manual Flow operation; it cannot adopt shared Work.
- Child input types are registered, but their output types are not associated at
  compile time; a mismatched continuation result type fails decoding at runtime.
- Result and resume envelopes are bounded by `max_payload_bytes`, including all joined results.
- External resume cannot safely interrupt a parent waiting for its children.
- `MemoryTaskStore` is not durable and is not for production task queues.
- SQLite is intended for embedded, local, and single-process task execution.
