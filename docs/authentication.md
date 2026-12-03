# Authentication

LavinMQ supports multiple authentication backends that can be chained together.

## Authentication Chain

`auth_backends` defines an ordered list of authentication backends. When a client connects, each backend is tried in order; the first backend to return a successful authentication wins. If empty, only local authentication is used.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `auth_backends` | `[main]` | `[]` (local) | Ordered, comma-separated list of authentication backends |

```ini
[main]
auth_backends = local,oauth
```

Available backends:

| Backend | Description |
|---------|-------------|
| `local` | Username/password stored in the definitions file |
| `oauth` | JWT/OAuth2 token validation |

## Local Authentication

The default authentication method. Users and their password hashes are stored in the server's definitions file.

### Password Hashing

Supported hashing algorithms:

| Algorithm | Description |
|-----------|-------------|
| SHA256 | Default. Salted SHA-256 hash. |
| SHA512 | Salted SHA-512 hash |
| Bcrypt | Bcrypt with configurable cost |
| MD5 | Salted MD5 (legacy, not recommended) |

### Default User

LavinMQ creates a default user on first start with the `administrator` tag.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `default_user` | `[main]` | `guest` | Username of the default user |
| `default_password_hash` | `[main]` | (hash of `guest`) | Hashed password for the default user. Expects a hash value, not plaintext. |
| `default_user_only_loopback` | `[main]` | `true` | If true, the default user can only connect from loopback (127.0.0.1, ::1) |

The check uses the real socket address. A connection with a PROXY protocol header never counts as loopback, so the default user cannot log in through a proxy or through a cluster follower. See the Proxy Protocol section in [connections](connections.md#proxy-protocol).

## OAuth2 / OIDC Authentication

JWT-based authentication using an external identity provider.

### Configuration

```ini
[oauth]
issuer = https://auth.example.com
resource_server_id = lavinmq
preferred_username_claims = sub,client_id
verify_aud = true
audience = lavinmq
jwks_cache_ttl = 3600
```

| Option | Default | Description |
|--------|---------|-------------|
| `issuer` | (required) | OIDC issuer URL. Used to discover JWKS endpoint. |
| `client_id` | (none) | OAuth2 client ID. Required to enable management UI SSO (see below) |
| `mgmt_base_url` | (none) | Public base URL of the management UI. Enables SSO login when set together with `issuer` and `client_id` |
| `mgmt_scopes` | `openid profile` | Space-separated scopes requested in the management UI SSO authorization request. Override to match the requirements of your identity provider |
| `resource_server_id` | (none) | Resource server identifier |
| `preferred_username_claims` | `sub,client_id` | JWT claims to extract the username from (tried in order) |
| `additional_scopes_keys` | `[]` | Additional JWT claims to check for scope strings |
| `scope_prefix` | (none) | Prefix to strip from scope strings |
| `verify_aud` | `true` | Verify the JWT `aud` claim |
| `audience` | (none) | Expected JWT audience value. Also sent as the `audience` parameter in the SSO authorization request |
| `jwks_cache_ttl` | `3600` | How long to cache the JWKS keys (seconds) |

Changes to these options take effect on a configuration reload (`SIGHUP`). When `issuer` changes, the keys are fetched from the new issuer and tokens from the old issuer are rejected. Connections authenticated with the old issuer can't refresh their token and have to reconnect. A changed `jwks_cache_ttl` keeps the current keys and applies from the next key refresh.

Adding or removing `oauth` in `auth_backends` also takes effect on reload. To disable OAuth, set the backends you want, for example `auth_backends = local`. Removing the `auth_backends` line also disables OAuth, and enables local password logins: a setting removed from the file goes back to its default on reload, which for `auth_backends` is local authentication only. The exception is `issuer`: when the last one is removed, tokens are still verified by the current providers, but management UI SSO login is turned off (see [Reloading](configuration.md#reloading)). When OAuth is disabled, new OAuth logins are refused, including management UI SSO. Connections already authenticated with OAuth stay open until their token expires, but can no longer refresh it.

### Multiple Providers

To accept tokens from more than one identity provider, configure each in an `[oauth.<name>]` section. The name may contain letters, digits, `-` and `_`. Each section takes the token validation options above: `issuer` (required), `resource_server_id`, `preferred_username_claims`, `additional_scopes_keys`, `scope_prefix`, `verify_aud`, `audience` and `jwks_cache_ttl`, and the management UI SSO options `client_id`, `mgmt_base_url` and `mgmt_scopes`.

```ini
[main]
auth_backends = local,oauth

[oauth.keycloak]
issuer = https://keycloak.example.com/realms/prod
resource_server_id = lavinmq

[oauth.entra]
issuer = https://login.microsoftonline.com/<tenant-id>/v2.0
audience = api://lavinmq
additional_scopes_keys = roles
scope_prefix = lavinmq.
```

A token is validated by the provider whose `issuer` matches its `iss` claim, using only that provider's keys and settings; a token from any other issuer is rejected. Every provider needs its own issuer. An `[oauth]` section with an `issuer` is the provider named `default` and can be combined with named sections. Management UI SSO uses one provider, see below.

On a configuration reload, providers are matched by name: changed settings are applied, new sections start fetching keys, and connections authenticated by a removed provider can no longer refresh their token.

### Management UI SSO Login

When a provider has `issuer`, `client_id`, and `mgmt_base_url` set (and `oauth` is included in `auth_backends`), the management UI login page shows a "Sign in with SSO" button. Clicking it runs an OpenID Connect Authorization Code flow with PKCE against the issuer; on success the user is logged into the management UI with the returned token, which is validated the same way as tokens used for AMQP clients (see below).

`mgmt_base_url` is the public URL the browser uses to reach the management UI. It is used to build the OAuth `redirect_uri` (`<mgmt_base_url>/oauth/callback`), which must be registered as an allowed redirect URI on the OAuth client. For security it must use `https://`, or `http://` with a `localhost`, `127.0.0.1`, or `[::1]` host.

```ini
[main]
auth_backends = local,oauth

[oauth]
issuer = https://auth.example.com
client_id = lavinmq-mgmt
mgmt_base_url = https://lavinmq.example.com
audience = lavinmq
```

Because `verify_aud` defaults to `true`, SSO tokens must have an `aud` claim
matching either `audience` or `resource_server_id`. Alternatively set
`verify_aud = false` if audience validation is not wanted. When `audience` is
set it is also included in the authorization request, which some identity
providers (e.g. Auth0) require to issue a JWT access token instead of an
opaque one.

The SSO options can be set in `[oauth]` or in an `[oauth.<name>]` section, so SSO works without an `[oauth]` section:

```ini
[oauth.entra]
issuer = https://login.microsoftonline.com/<tenant-id>/v2.0
client_id = lavinmq-mgmt
mgmt_base_url = https://lavinmq.example.com
audience = api://lavinmq
```

SSO uses the first provider that sets `client_id` or `mgmt_base_url`, `[oauth]` first and then the named sections in file order; the SSO options of any later provider are ignored, with a warning in the log. In `[oauth]` they only take effect together with `issuer`.

If the provider used for SSO is missing any of the three keys, the SSO button is hidden and only username/password login is available.

### How It Works

1. Client connects with a JWT token as the password
2. The server validates the token signature against cached JWKS keys and verifies the audience (if `verify_aud` is enabled). The token must carry a `kid` header matching a cached JWKS key; providers that omit `kid` are not supported.
3. Username is extracted from the claims listed in `preferred_username_claims` (tried in order; first non-empty value wins)
4. Tags and permissions are derived from the token's scopes
5. The token's expiration time is tracked. Long-lived connections must refresh the token via `connection.update-secret` before it expires.

### Scope Sources

LavinMQ collects scopes from several places in the JWT, in this order:

1. **`resource_access.<resource_server_id>.roles`** — if `resource_server_id` is configured (Keycloak-style claims).
2. **`scope`** — the standard JWT scope claim, parsed as a space-separated list.
3. **Additional claims** listed in `additional_scopes_keys`. Values can be strings (space-separated), arrays of strings, or nested objects keyed by `resource_server_id`.

### Scope Filtering

Scopes are filtered by a prefix to isolate LavinMQ-specific entries from a larger token:

- If `scope_prefix` is set, only scopes starting with that prefix are kept (prefix stripped).
- If `scope_prefix` is unset but `resource_server_id` is set, the prefix defaults to `<resource_server_id>.`.
- If neither is set, all scopes are used as-is.

### Scope Format

After filtering, each scope is interpreted as either a tag assignment or a permission grant.

**Tag scopes:**

```
tag:<tag-name>
```

Where `<tag-name>` is one of `administrator`, `monitoring`, `management`, `policymaker`, `impersonator`. Unknown tags are ignored. See [Users and Permissions](users-permissions.md) for what each tag grants.

**Permission scopes:**

```
<configure|read|write>:<vhost>/<resource-pattern>
```

Or with an optional routing-key segment (accepted for compatibility but ignored):

```
<configure|read|write>:<vhost>/<resource-pattern>/<routing-key>
```

- `<vhost>` and `<resource-pattern>` are URL-decoded.
- `<resource-pattern>` supports `*` as a wildcard (translated to a regex). A bare `*` matches everything.
- Multiple permission scopes for the same vhost and permission type are combined into a single regex (alternation).
- Permissions for vhosts not granted are denied by default (empty regex `^$`).

Token scopes are the only source of permissions for OAuth users. Unlike local
users, an OAuth user who creates a vhost is not granted permissions on it;
access to the new vhost must be granted through the identity provider, e.g.
with wildcard vhost scopes such as `read:*/*`.

### Examples

A token with these filtered scopes:

```
tag:management
read:%2F/*
write:%2F/orders*
configure:staging/temp*
```

Grants the user the `management` tag, full read access on the `/` vhost, write access only to resources starting with `orders` on `/`, and configure access to resources starting with `temp` on the `staging` vhost.

### Token Refresh

When the token expires, LavinMQ closes the connection unless the client sends `connection.update-secret` with a fresh token first. The username in the new token must match the original; tags and permissions are taken from the new token.
