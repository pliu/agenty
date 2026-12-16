# Authentication and agent profiles

Agenty uses OpenID Connect (OIDC) for human sign-in. The API decides which profiles a person may launch and which sessions they may access. The default profile is `interactive-developer`. It records the signed-in user as the principal for delegated work. **Downstream delegation is still a design.** Workers do not receive user access tokens or automatically inherit access to Kubernetes, Git, logs or other services.

## Local sign-in

[Shared Dex](../../kind/README.md#shared-login-with-dex) provides the local accounts and groups. Open the URL printed by Make and choose **Sign in**. Agenty is one client of the cluster's provider. The default Make installation copies just the `dex-client-agenty` Secret into the coordinator namespace and configures the API to read it. The coordinator chart does not manage Dex.

Use the loopback origin printed by Make consistently. The hostname and port are part of the issuer. Switching from `127.0.0.1` to `localhost` or changing the port changes the identity namespace.

To check isolation, start a session as `test1` and copy its URL. Open a private window, sign in as `test2` and paste the URL. Only `test2`'s sessions should appear. A direct `GET /api/sessions/{id}` for the first session should return 404. Sign back in as `test1` to resume it.

## Managing agent profiles

Each namespaced `agenty.local/v1alpha1` `AgentProfile` has a stable ID (`metadata.name`) and a display name. Add an entry under `profiles` in [values.yaml](../orchestrator/helm/values.yaml) or save a separate overlay such as `profiles.yaml`. Helm merges the map with the default `interactive-developer` entry.

```yaml
profiles:
  team-a:
    displayName: Team A developer
    allowedGroups: [team-a]
```

Run `make coordinator_upgrade AGENTY_PROFILE_VALUES=profiles.yaml` from the repository root. Pass the overlay on subsequent installs and upgrades to keep these Helm-managed profiles. With local Dex, `test1` sees both choices and `test2` sees only the default. For external OIDC, profiles can also go in the same file as `auth` under `AGENTY_VALUES`. Move any previous `auth.interactiveGroups` setting to `profiles.interactive-developer.allowedGroups`.

The key becomes `metadata.name` and its contents become `spec`. Supply a nonblank `displayName` and an explicit `allowedGroups` list. Kubernetes defaults `identity`, `mode` and `policy` to `delegated`, `interactive` and `ask`. These are the only supported settings in this API version. The API uses `defaultProfile` for requests without a profile ID. It rejects the request if that profile is missing or inaccessible.

Administrators can also create profiles directly without a Helm release or a pod restart. Use distinct names for resources managed outside Helm.

```sh
kubectl -n agenty apply -f - <<'EOF'
apiVersion: agenty.local/v1alpha1
kind: AgentProfile
metadata:
  name: team-b
spec:
  displayName: Team B developer
  allowedGroups: [team-b]
EOF
kubectl -n agenty get agentprofiles
```

Each API replica [lists and watches](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes) all profiles in its namespace. Restrict write access to trusted administrators. The first successful list makes the replica ready. Each relist replaces the launch rules before the next watch connects. A failed sync disables new launches until recovery. The API sends updated profile choices over the session stream without interrupting chats. Replicas learn about edits asynchronously. Group membership refreshes at login.

After initial sync, `GET /api/me` and the `profiles` event use `null` while the watch is unavailable. The UI shows a temporary outage and keeps existing sessions accessible. An empty list (`[]`) means the catalog is current and the account has no eligible profiles. A successful relist updates the picker automatically.

**A profile controls creation.** PostgreSQL records the owner's issuer and subject, profile ID, identity type, mode and tool policy when the session is created. The allowed groups decide who may launch a new session. An existing session keeps its recorded permissions across stops, restarts, pod replacements and new logins by its owner.

For example, removing a developer from the launch group prevents new launches after their next sign-in. They can still read, restart or delete their own sessions. Editing, deleting or reusing a profile name has the same scope. Profile deletion cannot revoke an existing session. The current API has no separate administrative revocation operation for a session.

## Launch and access decisions

| Decision | Current rule |
| --- | --- |
| Who can launch? | A signed-in person in any group listed in the profile’s `spec.allowedGroups`. The default is `developers`. An empty list admits every authenticated user. |
| What can they choose? | The profile, an enabled model provider and an optional model and title. The server enforces interactive mode and the `ask` tool policy. |
| Who owns a session? | The verified issuer and subject (`iss`, `sub`) at creation. Names and group memberships can change. The owner and profile remain fixed when a pod is replaced or a session resumes. |
| Who can see or control it? | Only the signed-in owner of a delegated interactive session can access it. Sharing a group grants no access to colleagues' sessions. This applies to lists, updates, history, worker messages, decisions, lifecycle controls and deletion. |
| What happens on logout? | Agenty revokes the browser session. Workers keep their current state. The user can sign in again. An external identity provider may still have its own SSO session. |

The session table indexes creation keys by owner and profile. Two people can retry the same key independently. List queries are scoped in PostgreSQL. A live subscription checks each update and sends deletion IDs only for sessions it has shown. The API returns 404 for inaccessible IDs before contacting a worker. Owner identifiers stay out of session JSON.

The coordinator retains the one-shot lifecycle internally. No human profile grants one-shot or bypass access. Sessions without verified owners remain hidden.

## Login flow

1. The static UI checks `GET /api/me`. A 401 displays the sign-in page. An authenticated response includes a display name, a stable account key for browser retry state and the profiles available to that user.
2. `GET /agenty/auth/login` creates a five-minute, single-use authorization flow bound to a random browser cookie and OAuth state. The API redirects to the identity provider with a nonce and PKCE S256 challenge. See [OAuth security best practices](https://www.rfc-editor.org/rfc/rfc9700.html).
3. The provider redirects to `/agenty/auth/callback`. Any API replica can consume the flow atomically, exchange the code and [verify the ID token](https://openid.net/specs/openid-connect-core-1_0.html#IDTokenValidation), including its signature, issuer, audience, expiration and nonce.
4. The browser gets an opaque HttpOnly, SameSite=Lax cookie. HTTPS uses a Secure cookie with a `__Host-` prefix. PostgreSQL stores the cookie digest, principal, display name, groups and expiry. Agenty discards the provider tokens. The login lasts until ID token expiry or eight hours, whichever comes first. Group changes take effect at the next login.
5. The API requires the configured `Origin` on mutations, including `POST /agenty/auth/logout`. Open streams end at login expiry and recheck revocation every 15 seconds. Logout deletes the database entry and expires the cookie. No load balancer affinity is required.

## External OIDC

Register a confidential authorization-code client with the exact redirect URI `https://agenty.example.org/agenty/auth/callback`. Configure the provider to emit the [groups claim](https://dexidp.io/docs/configuration/custom-scopes-claims-clients/) in the ID token. For Keycloak, map group membership to a string array and use the exact group names emitted by the mapper. Disable `requestGroups` if the provider supplies the claim without a separate `groups` scope.

Create a Secret named `agenty-oidc` with a `client-secret` key in the release namespace. Use a Helm values file such as the following.

```yaml
auth:
  publicURL: https://agenty.example.org
  issuer: https://login.example.org/realms/engineering
  clientID: agenty
  existingSecret: agenty-oidc
  requestGroups: false
```

Set `AGENTY_VALUES` to the file path on each Make installation or upgrade. Configure a dedicated HTTPS origin and matching gateway listener separately. The API uses discovery at the configured issuer. For local kind only, Envoy routes `/agenty-idp` to Dex and the API reaches the token and signing-key endpoints over the internal Dex Service. Only the API deployment reads the OAuth client secret from the environment.

## Trust boundaries

The kind chart is for trusted local development. Local accounts can spend the shared [Claude and Codex credentials](../README.md#credentials). Keep the gateway on loopback. Other applications on the same origin can make browser requests with the user's cookie. Cookies also span ports on a host. Avoid logging cookies, authorization codes or tokens.

The API enforces access through Agenty. Direct pod traffic still trusts the cluster network. A worker UID guards against address reuse. It does not authenticate callers. Before admitting untrusted users, isolate workers from each other and internal services, authenticate worker traffic, restrict egress, protect model credentials and use separate origins for the UI and administrative tools. CLI approval prompts cannot enforce resource permissions.

## Downstream design

Keep the **launcher**, the **acting principal** and the **viewer** separate. Launch authority, permission to send follow-ups and permission to read history are distinct decisions.

| Profile type | Acting principal | Downstream authorization |
| --- | --- | --- |
| Delegated interactive | Human owner with the session as actor | Intersect the user's current rights, the profile limits recorded at session creation and the session's active grants. A user can approve additional time-limited grants within both limits. |
| Static team debugger | Dedicated principal for a team role | Centrally managed fixed role bindings for that team. An authorized human or automation may trigger it. The launcher cannot increase its rights. |

A future broker can verify a [pod-bound workload identity](https://kubernetes.io/docs/reference/access-authn-authz/service-accounts-admin/#bound-service-account-tokens), match the pod UID to the current session and run, then evaluate each requested resource and action. Bind grant expiry and revocation to the run. Where services require OAuth, issue short-lived audience-specific credentials. A gateway can enforce a shared authorization model for services it fronts if workers cannot bypass it. Record the launcher, actor, resource, action and authorization result without storing bearer tokens.

### Open question about job visibility

Revisit who can see a job after launch based on **who or what launched it**. Consider the same debugging profile started by a person, a team workflow or an automated alert. Which launch details should Agenty record, and should later changes in team membership or launch permissions affect access to existing jobs and their history?

Decide separately who can list the job, read its history, send follow-ups and stop or restart it. For example, a team could read an alert-triggered debugger's history while only responders control it. Private interactive sessions remain owner-only under the current policy.
