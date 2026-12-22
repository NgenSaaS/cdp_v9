# Accounts and households

People can be grouped above the person: an **account** (the contacts of one company) or a
**household**. A workspace names, for each kind, the profile attribute that says which group a
person belongs to.

```
PUT  /v1/groups/account?workspace=acme        {"attribute": "x_company"}     engineer
GET  /v1/groups                                kinds that are set, with groups and people counts
GET  /v1/groups/account/keys?limit=100         the largest groups: key and size
GET  /v1/groups/account/members?key=initech    profile ids in that group
GET  /v1/customers/{id}/groups                 the groups one person belongs to, with sizes
POST /v1/groups/account/remove                 stop grouping (engineer)
```

- Groups are **read from the profiles**, not stored. A person who changes company moves group at
  once, and nothing has to be kept in step.
- The attribute must be an **open** one (a model attribute such as `city` or `loyalty_tier`, or
  a custom `x_` attribute). A key is shown in the API, so personal attributes (`email`,
  `address_line`, any `xp_` attribute) are refused with `PLAT-GRP-001`.
- Members are listed by profile id only, never with their attributes. People without a value
  are in no group.
- Limits: a call returns at most 500 groups or members. Counting groups reads the workspace's
  profiles, so on a very large workspace it is not instant; it has not been timed at scale.
  A household built on a free-text attribute is only as good as the data in it.
