# Client sign-in with company accounts (E37-4)

A client's people can sign in with the accounts their company already has: Microsoft Entra ID,
Okta, Google Workspace, Keycloak or any OpenID Connect provider. The platform keeps no passwords.
Each person is known by name in the audit log (`acme:ada@acme.example`), and leaving the
company's directory ends their access: no key needs rotating.

## Set it up (platform administrator)

1. At the client's provider, the client's administrator registers an application for Zorvek:
   - a **public client** with PKCE (no secret), with redirect URI `https://<platform>/console`;
   - access tokens with an audience of your choice (`zorvek`, say);
   - the person's groups in a claim (often `groups` or `roles`).
2. Record it for the client, on the Clients page (**Sign-in**) or with the API:

```sh
curl -X PUT https://<platform>/v1/accounts/acme/identity -H "Authorization: Bearer $ADMIN" -d '{
  "issuer": "https://login.microsoftonline.com/<tenant>/v2.0",
  "audience": "zorvek",
  "roles_claim": "groups",
  "role_map": [{"value": "zorvek-viewers", "role": "viewer"},
               {"value": "zorvek-operators", "role": "operator"},
               {"value": "zorvek-engineers", "role": "engineer"}],
  "name_claim": "email",
  "client_id": "<the application id>"
}'
```

The platform reads the provider's discovery document first, so a wrong issuer is refused at
once. `GET` shows the setting and `DELETE` removes it; both changes are audited as
`account.identity`.

## The rules

- **One client.** A token from a client's provider works only in that client's workspace. One
  issuer and audience pair belongs to one client only (`PLAT-IDP-002`, 409), and a client's issuer
  is never the platform's own (`PLAT-IDP-001`); to limit the platform's own people to some clients,
  use `CDP_OIDC_CUSTOMERS_CLAIM` instead.
- **Roles.** The client's groups map to viewer, operator or engineer. A provider can never grant
  admin, and a person with no mapped group gets 403. Without a `role_map`, the claim's values are
  read as role names, still at most engineer.
- **Names.** A person is named by `name_claim` (default `email`; `sub` when the claim is missing)
  as `<client>:<name>`.
- **Checks.** Tokens are checked like the platform's own: signature against the provider's
  published keys, `iss`, `aud`, `exp` and `nbf`. The provider must use https, except on this
  machine.
- **Suspension.** A suspended or archived client's people are refused.

## Signing in

On the console's sign-in page a person enters their organisation id (`acme`) and is sent to their
company's sign-in page. The id is remembered in that browser. Scripts can send the provider's
access token as `Authorization: Bearer <token>`.

On the console, the Clients page has a **Sign-in** button on each client's row that shows the
same setting as a form, saves it (the provider is reached first) and removes it (E37-11).

## Provisioning people with SCIM (E39-6)

Without SCIM, anyone the client's provider gives a valid token, with a mapped group, gets in. A deactivated person keeps working until their token expires. With SCIM, the client's provider also keeps a directory of people and groups here. Then only provisioned, active people sign in, and deactivating someone takes effect at once.

1. **Make the client's SCIM token** (platform admin): `POST /v1/accounts/<client>/scim`. It is shown once, and a new one replaces it. `GET /v1/accounts/<client>/scim` shows whether SCIM is on and how many people and groups there are.
2. **In the client's provider**, set up SCIM 2.0 provisioning. In Okta this is an app with SCIM provisioning; in Entra ID, enterprise application provisioning; in Google, Auth0 or Keycloak, a SCIM connector or plugin.
   - Base URL: `https://<platform>/scim/v2/<client>`.
   - Authentication: a bearer token, the SCIM token from step 1.
   - Push Users. Push Groups as well if roles should come from them.
3. **Match the names.** A person's SCIM `userName` must equal the claim the platform takes their name from (`name_claim`, `email` by default). Matching ignores letter case.

With SCIM on:

- A person **not provisioned**, or **deactivated** (`active: false`), is refused with 401, even with a valid token. A person removed from the directory is refused, and their group memberships go with them.
- **Roles come from SCIM groups** when the person is in any: their names go through the same role map as the token's groups claim, up to engineer. A person in groups that map to no role is refused with 403. A person in no SCIM group keeps the role their token's claim gives.
- Every change is audited as `scim:<client>` (`scim.user.create`, `scim.user.patch`, `scim.group.patch`, ...).
- `DELETE /v1/accounts/<client>/scim` turns SCIM off: sign-in works from tokens alone again. The directory is kept.

The SCIM service supports:

- Users and Groups: create, read, replace and delete.
- PATCH: `replace` and `add` on a User's `active`, `displayName`, `userName`, `externalId` and `emails`; on Groups, member `add`, `remove` (including the `members[value eq "<id>"]` form) and `replace`, and `displayName`.
- Lists with `filter=<attribute> eq "<value>"` on `userName`, `externalId` or `displayName`, plus `startIndex` and `count`.
- `ServiceProviderConfig`.

Not supported: bulk, sorting, ETags, `/Me`, `/Schemas`, `/ResourceTypes`, and other filters (answered 400 `invalidFilter`). The console has no SCIM page yet: use the API.
