namespace EsCdc.Domain.Changes;

// The unit we apply and checkpoint. pgoutput only streams committed transactions (Begin ... Commit),
// so we apply all Changes to Elasticsearch, and only after ES acknowledges them confirm CommitLsn
// back to Postgres. Confirming earlier would lose these changes if we crashed in between.
public sealed record Transaction(
    uint Xid,
    Lsn CommitLsn,
    DateTimeOffset CommittedAt,
    IReadOnlyList<ChangeEvent> Changes);
