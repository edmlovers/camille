# Storage High Availability Belongs to the Backend

Camille must survive storage interruptions of seconds to minutes and the loss of a storage node, but it does not replicate data itself. Replication and failover belong to the backend (replicated PostgreSQL, DynamoDB, S3); Camille owns tolerating the interruption and proving it with chaos tests. A supported HA backend must never lose an acknowledged commit on failover, so PostgreSQL HA requires synchronous replication.

## Considered Options

- **Quorum writes across several stores** or **an embedded Raft journal**: rejected because either makes Camille a distributed database, against the minimal-core goal.
- **Asynchronous PostgreSQL replication**: it runs, but carries no durability guarantee. Failover can drop committed **Journal Event**s, which re-runs completed steps, and can move a **Fencing Token** backwards, which makes a zombie worker look valid.

## Consequences

- During an hours-long outage, **Execution**s stall safely and resume by themselves. Region loss is out of scope.
- Starting an **Execution** or delivering a **Signal** during an outage returns an error after a short retry. Camille never acknowledges something it holds only in memory.
