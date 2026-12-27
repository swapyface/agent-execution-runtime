# Policy enforcement and human approvals (v0.5)

SecurityPolicy is an opt-in guard on DurableRuntime. The legacy in-memory and
unguarded durable paths remain for trusted offline examples; they do not provide
authorization. Production integrations must instantiate the guarded path and
not expose raw tools, unguarded runtimes, database access or review APIs to the model.

## Identity and rules

The application supplies a trusted Principal (tenant, subject, roles). The
runtime does not authenticate users, issue tokens, validate JWTs or look up
roles from an identity provider. Bind these objects using an authenticated
application boundary; never derive roles from tool arguments or prompt text.

Each named tool needs an explicit ToolRule. Rules check role intersection,
optional exact tenant argument equality, and an optional nonnegative integer
ceiling. No rule means deny. A rule can require a separate reviewer with
explicit reviewer roles in the same tenant. Tool argument shape/type validation
precedes authorization. Rules are evaluated again immediately before dispatch.
Identity, rule metadata and TTL are bound into the run's configuration hash.
Changing identity or policy configuration invalidates resume rather than silently
granting new permissions. Existing approval requests are not migrated to a
new policy; an operator must start a new run. Configuration hashes are not
code signatures. The operator still versions trusted handler behavior.

## Example: transactional approval

```python
from agent_runtime import (
    DurableRuntime, Finish, Principal, SecurityPolicy, ToolCall,
    ToolRule, TransactionalTool
)

agent = Principal("tenant-a", "agent", frozenset({"operator"}))
reviewer = Principal("tenant-a", "human", frozenset({"reviewer"}))
rule = ToolRule("credit", frozenset({"operator"}), tenant_arg="tenant",
                max_int=("amount", 100), approver_roles=frozenset({"reviewer"}))

def credit(conn, key, tenant, amount):
    conn.execute("CREATE TABLE IF NOT EXISTS credits (key TEXT PRIMARY KEY, amount INTEGER)")
    conn.execute("INSERT INTO credits VALUES (?,?)", (key, amount))
    return amount

def decide(view):
    return Finish("done") if view.observations else ToolCall(
        "credit", {"tenant": "tenant-a", "amount": 5})

runtime = DurableRuntime(
    "runtime.sqlite", [TransactionalTool("credit", {"tenant": str, "amount": int}, credit)],
    deployment_id="credit-v1", security=SecurityPolicy(agent, [rule]))
rid = runtime.start("review credit", policy_id="policy-v1")
waiting = runtime.resume(rid, decide, policy_id="policy-v1")
assert waiting.status.value == "waiting_approval"
request = runtime.approval_request(rid)

# Trusted application displays tool, exact arguments_json, digest and expiry
# to the authenticated human; the following call represents their decision.
runtime.review(rid, request["approval_id"], reviewer=reviewer,
               digest=request["digest"], approve=True)
result = runtime.resume(rid, decide, policy_id="policy-v1")
assert result.observations[0].ok
```

## Approval state machine

```mermaid
flowchart TD
    A[Typed tool proposal] --> B{Rule evaluation}
    B -->|Deny| C[Reject without dispatch]
    B -->|Allow| G[Persist effect intent]
    B -->|Approval required| D[Persist approval and pause]
    D --> E{Authenticated separate reviewer}
    E -->|Deny or expire| F[Terminal failure]
    E -->|Approve exact digest| G
    G --> H{Reauthorize at dispatch}
    H -->|Allow| I[Invoke handler]
    H -->|Deny or expire| F
    I --> J[Commit result]
```

Pending approval is durable: resume returns WAITING_APPROVAL without consuming
more policy steps, planning an effect or invoking a handler. The approval is
bound to the run, step, tool, canonical argument digest, policy configuration and
expiry. Approval is one-time, review requires the exact digest and different
subject with the correct tenant/reviewer role. A second review is rejected.
Approval consumption and effect intent creation share a SQLite transaction.
The reviewed arguments, not a new model proposal, are dispatched. A later
proposal needs a new approval. A consumed local transactional effect may be
retried under the same authorization while nonexpired; if it expires before
dispatch, execution fails closed. External ambiguity continues to fail closed
without redelivery under the v0.2 contract. No asynchronous UI or actual external
identity integration is provided. The wall clock controls expiry; the host
must maintain a reliable clock.

## Audit and trust boundary

Run events include rule decisions, generic reason codes, argument digests,
requested/reviewed/consumed approval markers, and dispatch authorization.
The approval table retains reviewer identity and exact arguments for a trusted
application review surface. Secure run inspection, ledger and review access
require the bound configuration; the application must still authenticate and
authorize its callers, and protect the runtime object and database. Audit
events are not cryptographically signed or tamper-evident. A low-entropy
argument hash is not secret or anonymized. Data persists unencrypted in SQLite.

Prompt injection resistance is at the side-effect boundary: untrusted task
content cannot alter the trusted identity/rule configuration; unauthorized
tool proposals do not dispatch. It does not prevent an agent from generating
bad text or selecting a permitted but undesirable action. There is no general
prompt injection classifier or security sandbox. Trusted Python policy/handler
code can bypass this boundary if exposed improperly. Rules cannot infer
business-resource ownership beyond explicit argument constraints; handlers
must enforce actual resource authorization as well. Direct external effects
are not exactly-once. No comprehensive security or penetration-test claim.

## Benchmark

```bash
python -m pip install -e .
python benchmarks/security_bench.py --iterations 100
```

[Reference JSON](../benchmarks/security-reference.json) measures 100 iterations
plus five warmups of unguarded, direct allow, denied cross-tenant and approved
local transactional operations. Review uses a scripted trusted principal, not
a real human or IdP. Approval latency excludes human waiting time. The
benchmark verifies allowed committed rows and zero dispatched denied effects.
Tests separately cover wrong role, tenant, argument range, missing rule,
reviewer separation, digest mismatch, cross-run replay, expiry, denial,
restart, changed proposals, policy mismatch, and ambiguous external outcomes.
