# Proposal for agent permissions and isolation

**Status** — Proposed. [Authentication and agent profiles](AUTH.md) describes what runs today. The resource examples below require API changes. The current kind installation assumes trusted users and a trusted cluster network.

Consider two sessions in Team A. Alice starts an interactive developer with read access to one repository. An alert starts a debugger that can query Team A's production logs. Alice can grant her developer temporary write access within her own permissions. On-call engineers can continue the investigation without borrowing Alice's identity or expanding the debugger's role.

## Three authorization decisions

| Decision | Who or what is checked | Where to enforce it |
| --- | --- | --- |
| Launch | May this human, automation or parent agent create a session from this profile in this namespace? | Agenty API at creation |
| Execution | May this running agent perform this action on this downstream resource? | Permission broker and downstream service or gateway |
| Session access | May this caller discover, read, continue or manage this session? | Agenty API on each operation and throughout subscriptions |

Record the authenticated launcher, launch source (human, workflow or alert), acting principal, namespace and session access policy separately. Derive the source from the authenticated entry point. An alert payload cannot choose a principal, team or access policy. Record the person who requested each follow-up as well.

## Namespaces and configuration

Use an Agenty namespace as the administrative boundary. Initially map each to one dedicated Kubernetes worker namespace, such as `agenty-team-a`. Keep the coordinator, databases and control credentials in `agenty-system`. A shared `personal` namespace still requires owner checks and isolation between individual workers.

| Proposed resource | Responsibility |
| --- | --- |
| `AgentNamespace` | Stable ID, worker namespace mapping, administrators, quotas and permitted downstream roles |
| `AgentProfile` | Launchers, execution identity, permission references, session access policy, mode and CLI approval settings |
| `PermissionSet` | Reusable reference to centrally managed resource and action limits |
| `SessionAccessPolicy` | Map owners, groups and automation identities to session actions |

Only platform administrators can bind worker namespaces and set the maximum roles available to a team. Team administrators can compose profiles within that boundary. Resolve references locally and reject missing or cross-namespace references. Namespace administrators in Agenty should not automatically receive Kubernetes access to pods, Secrets or PVCs.

Store namespace IDs on sessions and scope queries, subscriptions, profile lookup and creation retry keys accordingly. Bind to stable IDs so deleting and recreating a namespace or profile name cannot transfer access. Keep runtime grants, permission requests, revocations and audit records in control PostgreSQL. Keep transcripts in history PostgreSQL.

## Agent identity and central authorization

Prefer a central authorization service for downstream permissions. A [Zanzibar-style model](https://research.google/pubs/zanzibar-googles-consistent-global-authorization-system/) is a candidate. Agenty would reference permission sets managed there and supply the authenticated identity and delegation context. The service or its gateway must enforce the decision on the actual resource. Start with one agent per session.

| Identity | Example | Lifetime |
| --- | --- | --- |
| Agent instance | `agent:prod.ns7.s42` | One session, including stops, restarts and follow-ups |
| Authority for delegated work | `user:u17` | Stable mapping of the owner's OIDC issuer and subject |
| Authority for static work | `agent_role:prod.ns7.r9` | Dedicated Team A debugger role, shared across its sessions |
| Runtime identity | Run ID and verified Kubernetes pod UID | One worker lifetime |

The examples abbreviate opaque IDs. Construct the agent ID from a stable Agenty installation ID, immutable namespace ID and the existing [session ID](../orchestrator/internal/session/service.go). Bind these at creation. A new session gets a new ID even when it uses the same profile and workspace settings. A replacement pod keeps the agent ID and gets a new [run ID](../orchestrator/internal/session/model.go). If a session later hosts multiple independent agents, allocate a separate ID per instance then.

The broker authenticates the workload and derives the agent ID and authority from the active run. An ID alone proves nothing. Workers cannot supply an arbitrary user or role. Agenty can use one trusted integration with the authorization service without registering each agent as an OAuth client.

For example, a gateway evaluating a log read could use [relationship checks](https://openfga.dev/docs/concepts) like these. Both examples require a current run and must satisfy the captured limits and current revocation checks.

- **Static** — Record `agent:prod.ns7.s42` as the actor. Check whether `agent_role:prod.ns7.r9` can read `logset:team-a-prod`. Provision the relationship once for the role. A second debugger has a distinct audit trail and uses the same role.
- **Delegated** — Record `agent:prod.ns7.s43` as the actor. Check whether `user:u17` can read that log set and whether the agent's current grant permits that read. Never make the agent a member of all the user's groups.

This keeps permanent downstream relationships proportional to users and roles. Store per-run grants and agent-to-authority bindings in Agenty. A future integration can use the agent ID as a direct authorization subject if it needs instance-specific relationships.

### How a worker proves its identity

Use Kubernetes as the workload identity issuer. Agenty maps the authenticated workload to an agent. The authorization service decides which resources that agent can use. The same flow works when an agent [calls Agenty to run a child](CHILD_AGENTS.md).

1. Keep [automatic token mounting](../orchestrator/internal/runtime/kubernetes/pod.go) disabled. Project a short-lived, pod-bound ServiceAccount token specifically for the Agenty audience. Give the worker ServiceAccount no general Kubernetes API permissions. A trusted worker component should handle credentials and expose narrow tools to the model.
2. Send the token over TLS to Agenty's internal listener. Verify the signature against a configured cluster's signing keys, issuer, audience, validity period and expected ServiceAccount. Require the signed namespace and pod UID. A ServiceAccount may be shared by several workers. Its subject alone cannot identify the calling agent.
3. Match the verified cluster, namespace, ServiceAccount and pod UID to the active run in control PostgreSQL. Derive the session, acting authority and agent ID from that binding. Reject missing, stopped, replaced or revoked bindings. Never trust a caller-supplied agent ID, pod UID header or delegation claim as proof.
4. Check the specific operation and resource. Record the agent, run and authority in the audit log. Never pass the parent's credential or the human's login token to another agent.

[Offline validation with Kubernetes signing keys](https://kubernetes.io/docs/reference/access-authn-authz/service-accounts-admin/#schema-for-service-account-private-claims) avoids a Kubernetes API call per request. It cannot detect a deleted pod before token expiry. Agenty's active binding check narrows that window but can lag Kubernetes. Use TokenReview with the expected audience when current pod existence matters, especially before issuing sensitive grants. A copied bearer token is replayable while valid. Isolate it from tool processes and consider sender-bound credentials for stronger assurance.

### When to issue a second token

| Approach | Best fit | Trade-off |
| --- | --- | --- |
| Verify the projected token directly | Calls to Agenty or a single gateway with its own audience | Each verifier needs cluster trust and a way to resolve the active agent binding. |
| Agenty issues a short-lived agent JWT | Multiple downstream services need an independently verifiable agent ID | Agenty must protect and rotate signing keys, publish verification keys and bound the revocation window. |
| Keycloak issues an OAuth access token | Downstream services already trust the realm | Preserving the individual agent and run requires a trusted mapping beyond the shared ServiceAccount. |

Start with direct validation for calls to Agenty. For independent downstream verifiers, prefer an Agenty-issued token with the agent ID as subject, a single target audience, run ID, namespace ID, expiry and a reference to the acting authority. Keep current permissions in the authorization service. A valid signature alone cannot establish that a run is still active.

[Keycloak federated client authentication](https://www.keycloak.org/2026/01/federated-client-authentication) can use a Kubernetes assertion targeted at the Keycloak realm instead of a stored client secret. Its [Kubernetes identity provider](https://www.keycloak.org/docs/latest/server_admin/index.html#_kubernetes_identity_provider) maps the namespace and ServiceAccount name to a client. Two pods using that account authenticate as the same client. [Standard token exchange](https://www.keycloak.org/securing-apps/token-exchange) exchanges existing Keycloak tokens within a realm. Neither step by itself establishes the Agenty session ID or the human's delegation. Avoid provisioning an OAuth client per ephemeral worker.

## Execution permissions

These two illustrative profile specs use the same namespace. Execution identity is independent of interactive versus one-shot mode. CLI approval settings govern tool prompts separately.

```yaml
# AgentProfile/team-a-developer
spec:
  displayName: Team A developer
  allowedGroups: [team-a]
  identity: delegated
  permissions:
    default: developer-readonly
    maximum: developer-standard
    allowElevation: true
  sessionAccess: private
---
# AgentProfile/debugger
spec:
  displayName: Team A debugger
  allowedGroups: [team-a-oncall]
  allowedWorkloads: [team-a-alerts]
  identity: static
  permissions:
    principal: team-a-debugger
    permissionSet: debug-readonly
  sessionAccess: team-incident
```

**Delegated** — Intersect the owner's current downstream rights, the session's captured maximum and its active grants. Start with the default grant. A request for additional access must identify the resource, action, reason and expiry. The owner can approve a single operation or a time-limited grant within both limits. Bind temporary grants to the run and invalidate them on stop, replacement or revocation. Recheck the owner's current rights before resuming. Dex sign-in establishes identity and groups. A downstream authority must supply the user's actual entitlements.

**Static** — Intersect the dedicated principal's current permissions with the captured permission set. Every authorized launcher gets the same execution limits. For example, `debug-readonly` could allow pod status and log reads in `team-a-production`, searches of Team A's log indices and queries through a team-scoped metrics endpoint. The launcher cannot elevate this role. A central policy change can remove access across all systems without editing every profile.

**Snapshot and revocation** — Capture immutable, versioned limits and identity at creation. Keep membership, entitlement checks, access rules and revocation live. Editing a profile affects future launches. Broadening a role cannot silently widen existing sessions. Revocation must block new grants and downstream requests, close affected streams and support stopping active runs. Already issued credentials may remain usable until expiry unless the downstream service enforces revocation. Use short lifetimes and document that window.

## Session access

Keep delegated sessions owner-only initially. Someone who can prompt an agent can exercise its permissions. Switching the acting principal also leaves earlier conversation content, files and provider state in the session. Consider a separate, sanitized copy for future sharing.

Example policy for a static Team A incident session, regardless of whether an authorized human or an alert launched it.

| Action | Team member | On-call engineer | Team administrator |
| --- | :---: | :---: | :---: |
| Discover session | Yes | Yes | Yes |
| Read saved history | Yes | Yes | Yes |
| Follow live conversation | Yes | Yes | Yes |
| Continue with a prompt | — | Yes | Yes |
| Answer questions or approve tools | — | Yes | Yes |
| Interrupt, start or stop | — | Yes | Yes |
| Rename or delete | — | — | Yes |
| Grant additional execution permissions | — | — | — |

Treat each action independently. Require read access for conversation follow-ups and live content. An automation identity with launch access gets no implicit history access. A team administrator can manage profiles without automatically seeing private delegated conversations.

- Replace the current [single access check](../orchestrator/internal/api/router.go) with action checks. Apply them to list queries, direct URLs, history, run metadata, live events and mutations. Return allowed actions to the UI for rendering controls.
- Treat prompt-derived titles as sensitive. Discovery alone should return minimal metadata. Separate pending approvals from the [history snapshot](../orchestrator/internal/api/history.go) for readers. Filter intermediate text, tool details and pending inputs before forwarding events to viewers. Preserve the existing worker stream.
- Remove newly inaccessible sessions from open lists, close affected streams and clear cached content. Today's groups refresh at login. Shared access needs an explicit membership refresh and revocation mechanism. Deny new privileged operations when required policy or identity data is unavailable.

## Permission broker

Start with an independent Go package and an internal coordinator endpoint. Keep its authorization interface independent of the identity provider and downstream integrations.

1. Authenticate the workload using a short-lived [pod-bound identity](https://kubernetes.io/docs/concepts/security/service-accounts/). Verify the intended audience and match the namespace, service account and pod UID to the current session and run. Keep general Kubernetes API token automount disabled.
2. Resolve the acting principal and permission limits from trusted session records. Check the requested action and resource with the central authorization service.
3. Prefer a gateway that authorizes each operation. Where a service requires direct access, issue a short-lived credential scoped to that service and grant. [OAuth token exchange](https://www.rfc-editor.org/rfc/rfc8693.html) is one option when supported.
4. Audit the launcher, requesting user or automation, actor, session, run, grant, action, resource and outcome. Exclude credentials and prompt bodies.

## Network isolation

Assume tools can execute arbitrary code. Start worker namespaces with default-deny ingress and egress, including traffic between workers in the same namespace. Install and verify policies before allowing launches. Permit only the following flows.

| Initiator | Destination | Purpose and restrictions |
| --- | --- | --- |
| Agenty API | Current worker on TCP 8080 | Authenticated chat, checkpoint, approvals, interrupt and event stream |
| Controller | Current worker on TCP 8080 | Authenticated one-shot dispatch only |
| Worker | Dedicated internal coordinator listener | Submit history and turn reports for its own session and run |
| Authorized parent worker | Agent API on the internal coordinator listener | Launch an approved child, check its status, retrieve its final result or request cancellation |
| Worker | Permission broker and approved downstream gateway | Authenticate the workload and authorize each requested operation |
| Worker | Model egress proxy | Reach approved provider endpoints for the selected model |
| Worker | Approved DNS resolver over UDP/TCP 53 | Resolve necessary service names, with restricted external resolution |

Keep browser traffic on Envoy and the public API. Deny direct worker access to peers, databases, the Kubernetes API, administrative endpoints, the local registry and unrestricted internet destinations. Node image pulls are separate from worker egress. Account for kubelet health checks. Protect node services and cloud metadata separately because standard NetworkPolicy has node traffic exceptions.

[Kubernetes NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/) controls network connections. Rules are additive. Use namespace and pod selectors together, restrict who can change labels and policies, and verify the selected network plugin enforces both directions. HTTP paths, per-session identity and provider hostnames require additional enforcement. An approved model connection can still carry sensitive data, so provider selection and access to shared credentials also need policy.

### Changes needed in Agenty

- The [current API](../orchestrator/api.go) serves internal writes and browser requests on the same listener. Give worker callbacks a dedicated listener or authenticated proxy. A second Service pointing to the same port cannot isolate paths. Authenticate both directions, for example with mutual TLS. The existing worker UID header only detects routing mistakes.
- The [runtime](../orchestrator/internal/runtime/kubernetes/runtime.go) assumes one namespace. Scope watches, pod and PVC operations and controller RoleBindings to managed worker namespaces. Use namespace-qualified callback addresses. Replace the API Service owner reference with namespace-local ownership or explicit cleanup because [cross-namespace owner references are invalid](https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/).
- Keep the [local credential setup](../orchestrator/internal/runtime/kubernetes/providers.go) confined to trusted development. Before shared use, remove host credential mounts, isolate provider credentials from agent commands and enforce [pod security restrictions](https://kubernetes.io/docs/concepts/security/pod-security-standards/). Network isolation cannot protect secrets already readable inside the worker.
- The [kind configuration](../../kind/config.yaml.in) currently relies on default networking. Test enforcement on the actual cluster. If needed, select a policy-capable network plugin. Use stronger runtime or cluster separation for mutually untrusted tenants.

## Rollout and acceptance checks

1. Add namespace-aware storage and action checks. Keep current owner-only behavior as the default. Test two users, two teams, direct URLs, list updates and stream revocation.
2. Establish worker identity and network isolation before enabling shared or privileged agents. Verify permitted flows and denied destinations using controlled test workloads, including same-team peers, other teams and replacement pods.
3. Introduce the broker with one read-only downstream integration. Verify that removing user rights or disabling a static role blocks new access and that a stale run cannot obtain a grant.
4. Enable a static incident debugger. Verify an alert can launch, a teammate can read, an on-call engineer can continue and an unrelated user cannot discover the session.
5. Add delegated elevation. Test expiry, single-use grants, restart, explicit revocation and unavailable authorization services.

## Decisions still open

- Should a human-launched debugger start private while an alert-launched debugger is team-visible? If so, bind a policy based on authenticated launch source at creation.
- Which central authorization service and identity source supply current entitlements and group membership, and what maximum revocation delay is acceptable?
- Which integrations require direct credentials? Which can use a gateway exclusively?
- Which teams need dedicated runtime or cluster isolation beyond a namespace?
