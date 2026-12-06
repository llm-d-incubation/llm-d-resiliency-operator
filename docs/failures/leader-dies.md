# The IRO leader dies mid-reconfig

The leader dies while a reconfig runs. The new leader finishes it from the journal.

- **IRO sees:** a reconfig in the journal, with or without saved acceptances
- **IRO does:** watches `Progress`; sends the same reconfig again when no acceptance was saved and `Progress` says
  `NotStarted`, or when the observation says `Succeeded` but no acceptance was saved
- **Ends with:** the recovery finishes, or the new leader resends a change it cannot confirm
- **Rules:** [reconfigs](../components/controller.md#repairing-a-fault), [journal](../components/journal.md)

[example leader-change]: ../scenarios/leader-change.json
