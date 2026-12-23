# Demo data

`scripts/seed_demo.py` fills a platform with made-up data so every console page has something to
show. It uses only the public API and the same token as the console, needs only Python 3, and
never deletes anything.

```
CDP_URL=http://localhost:8080 CDP_API_TOKEN=<your token> scripts/seed_demo.py --customers 300
```

It writes, to the `default` workspace (change with `--workspace`):

- 300 customers (20 to 5000) with names, e-mail addresses on `example.test`, phone numbers, places,
  lifecycle stage, loyalty tier, channel and lifetime value;
- about three events each (visits, product views, orders, logins, support tickets) over the last
  60 days, with a `device_id`;
- consent for `marketing:email`, `marketing:sms` and `service`, including some withdrawals;
- six published, evaluated segments (high value, gold and up, at risk, India, recent buyers,
  e-mail reachable) and three audiences;
- four data sources (PostgreSQL, MySQL, SQL Server, SFTP) with a column mapping each.

The data comes from a fixed seed, and events carry fixed ids, so a second run does not add more
people or events. Every value is invented. The sources point at `secret://env/DEMO_...` names that
do not exist, so their connection tests fail: they are there to be looked at, not connected.
Do not run it against a platform that holds real customers.
