# AEL daemon (pdi-websocket-daemon)

The daemon takes run requests from PDI (Pan, Kitchen, Spoon) on `/execution` and starts them on Spark (local,
YARN, Kubernetes or Databricks). Its web UI lists the runs and can cancel one.

## Who may submit and cancel

Cancelling a run never needs less than starting one:

| Daemon set-up | Submit (`/execution`) | Cancel (`/api/v1/request/<id>/cancel`) | Other `/api/**` reads |
|---|---|---|---|
| OAuth2 provider configured | as configured for `/execution` (Kerberos or open) | signed in with the `ADMIN` role | open |
| Kerberos (`http.security.keytabLocation` and `http.security.principal`), no OAuth2 | Kerberos sign-in | Kerberos sign-in | open |
| Neither | open | open | open |

Every POST also needs the CSRF token: the daemon sends it in the `XSRF-TOKEN` cookie, and the client sends it back in
the `X-XSRF-TOKEN` header (the web UI does this).

**Without OAuth2 or Kerberos, anyone who can reach the daemon's port can start and cancel runs.** Run it that way
only on localhost or on a private network that only trusted machines can reach. Anywhere else, configure OAuth2 (and
Kerberos for `/execution`).
