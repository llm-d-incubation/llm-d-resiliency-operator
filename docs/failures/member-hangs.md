# A member hangs

A member stops making progress without dying. Nothing proves it is gone, so nothing can be removed.

- **IRO sees:** some members report `unhealthy` while the stuck member still reports `healthy`
- **IRO does:** pauses the healthy member, then retries the group
- **Ends with:** the same members, serving
- **Rules:** [a reconfig that changes no members cannot repeat within 2 minutes
  (C6)](../components/controller.md#safety-checks), [reconfigs](../components/controller.md#repairing-a-fault)

[example member-hangs]: ../scenarios/member-hangs.json
