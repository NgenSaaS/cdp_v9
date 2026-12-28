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

Not done: SCIM provisioning (people are managed only in the company's directory, which is enough
because nothing about them is stored here).
