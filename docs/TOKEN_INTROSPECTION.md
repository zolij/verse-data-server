# Writer token introspection

This optional interface lets the server accept writer tokens issued by an
independent identity service. It is an application profile of OAuth 2.0 Token
Introspection (RFC 7662).

The server sends a form-encoded `POST` to its configured HTTPS introspection
URL, with `token` and `token_type_hint=access_token`. It authenticates using
HTTP Basic client credentials as specified by OAuth 2.0, section 2.3.1. The
endpoint must not redirect requests, expose credentials in URLs or logs, or
cache responses.

An authenticated request for an unknown, revoked, or unauthorized token
returns HTTP 200 and `{"active":false}`. A valid writer token returns HTTP 200
and JSON containing:

```json
{
  "active": true,
  "sub": "stable-user-id",
  "scope": "telemetry:write",
  "aud": "https://telemetry.example.org"
}
```

`sub` is stable across token rotation and consists of 1–96 ASCII letters,
digits, `.`, `_`, `~` or `-`. `scope` is a space-separated scope string and
must include `telemetry:write`. `aud` is either a string or an array of strings
and must contain the configured audience. If `exp` is present, it is an
integer Unix timestamp and the token is invalid at or after that time. The
service must return only tokens intended for this server and scope. No token
response grants reader access.

The server uses `remote:<sub>` as the writer ID. This is visible in the reader
API and remains stable on token replacement. When introspection is enabled,
file credentials must not use the reserved `remote:` ID prefix.

Introspection authentication failures and malformed or unauthorized responses
are errors, not evidence that a token is valid. Only transient transport
failures, timeouts, HTTP 429 and 5xx are eligible for the outage grace period;
temporary exhaustion of the local introspection request limit is also eligible;
an explicit `active:false`, a missing permission or an expired token invalidates
the credential immediately. Grace does not make an unverified token valid.
Introspection client-authentication or protocol errors fail closed and produce
HTTP 503 for new gateway connections; explicit token rejection produces 401.

Active connections are rechecked every 60 minutes. After the first transient
failure, previously verified credentials may continue for up to 30 minutes,
with retries; reconnecting or repeated failures must not restart that window.
The server retains reconnect eligibility while connected and for up to
30 minutes after disconnect, subject to bounded in-memory capacity. An
unsuccessful connection attempt does not extend this interval. An explicitly
rejected token cannot use grace. A server restart clears the cache.
Revocation can therefore take roughly 60 minutes normally, or 90 minutes plus
request timeout during an outage. Deployments must decide whether this delay is
acceptable and protect the server-to-issuer connection and client secret.

## Testing another issuer

The opt-in `TestExternalIntrospection` Go test exercises a disposable issuer
using `TEST_EXTERNAL_INTROSPECTION=1`, `TEST_INTROSPECTION_URL`,
`TEST_INTROSPECTION_CLIENT_ID`, `TEST_INTROSPECTION_CLIENT_SECRET`,
`TEST_INTROSPECTION_AUDIENCE`, `TEST_INTROSPECTION_TOKEN`, and
`TEST_INTROSPECTION_SUBJECT`. Set `TEST_INTROSPECTION_EXPECT=inactive` to
check rejection of a revoked test token. Never use production credentials.
For a private test CA, configure `SSL_CERT_FILE` for the Go test process.
