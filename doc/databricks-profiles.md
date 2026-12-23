# Databricks profiles in the daemon

Status: configuration and credential handling are implemented (CWDI-294). The daemon does not call Databricks yet; the
Databricks launch strategy (CWDI-292) will use these profiles.

## What an administrator configures

Each profile is a named workspace in the daemon's `application.properties`:

```properties
databricks.profiles.prod.host=https://dbc-12345678-abcd.cloud.databricks.com
databricks.profiles.prod.authType=OAUTH_M2M
databricks.profiles.prod.clientId=<service principal application ID>
databricks.profiles.prod.secretRef=env:DATABRICKS_PROD_CLIENT_SECRET
```

| Setting | Meaning |
|---|---|
| `host` | Workspace URL. `https` only, with no user info, path or query. |
| `authType` | `OAUTH_M2M` (service principal, preferred, the default) or `PAT` (personal access token, fallback). |
| `clientId` | The service principal's application ID. Required for `OAUTH_M2M`, not used for `PAT`. It is an identifier, not a secret. |
| `secretRef` | Where the credential is stored: `env:NAME` (an environment variable) or `file:/path` (a file that holds only the value). It is read each time the daemon calls Databricks, so a rotated value is picked up without a restart. |

Spoon users pick a profile by name. They never see a credential, and the name is the only thing a `.ktr` or a run configuration holds.

## How credentials stay out of files and logs

- The configuration holds a reference, never a value. A property such as `databricks.profiles.prod.token` or `.clientSecret` stops the daemon at startup with a message that names the property and not its value. A `secretRef` that is not `env:` or `file:` is refused, and its text is not repeated in the message.
- In the daemon, a credential is a `Secret` object. Its `toString` prints `*********(redacted)`, so a log line or exception cannot show it. Only the code that calls Databricks reads the value.
- The daemon builds Spark properties from `application.properties`, PDI parameters and the Kettle environment. None of them carry the credential. The license activation is a separate setting (`licenseActivation`) and is also redacted in Spark (CWDI-271).
- Unit tests check that messages, `toString` output and error causes do not contain a credential.

Not yet covered: the check "no token appears in the daemon log" holds for the code in this change. When the Databricks client is written (CWDI-292), its HTTP logging must not print the `Authorization` header. That story must add a test for it.

## Least-privilege service principal

Create one service principal per environment and give it only the following. Items marked (confirm) are from the design and need confirmation against a real workspace in spike CWDI-261 or CWDI-265, because no workspace was available when this was written.

| Need | Grant |
|---|---|
| Submit and cancel runs | Permission to create job runs, and to cancel its own runs. Use a one-time run submission (`runs/submit`) so no job object is left behind. (confirm the exact workspace entitlement and the cancel rule) |
| Compute | Permission to use one cluster policy (`CAN_USE`) that fixes dedicated access mode, the runtime version, the node types and an auto-termination limit. No unrestricted cluster creation. (confirm) |
| Artifact volume | In Unity Catalog: `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `READ VOLUME` and `WRITE VOLUME` on the one volume that holds the application bundle. Nothing else. |
| Data | Grant data access to the tables and volumes the transformations use through Unity Catalog. Keep it separate from the artifact volume. |

It must not be a workspace admin, must not have permission to create tokens or other principals, and must not have write access outside the designated volume.

Prefer OAuth machine-to-machine. Use `PAT` only where OAuth is not allowed, and set a short expiry on the token.

## Open items

- The Databricks launch strategy and REST client (CWDI-292) read these profiles. Its tests must show that the `Authorization` header and the OAuth client secret never reach a log.
- Databricks secret scopes protect values inside a workspace. The daemon runs outside it, so these profiles use environment variables and files. A deployment that keeps secrets in a vault should mount them into the daemon as an environment variable or file.
