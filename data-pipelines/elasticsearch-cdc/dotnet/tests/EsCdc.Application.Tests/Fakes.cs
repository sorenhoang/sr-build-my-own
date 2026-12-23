using System.Runtime.CompilerServices;
using EsCdc.Application.Cdc;
using EsCdc.Application.Products;
using EsCdc.Domain.Changes;
using EsCdc.Domain.Products;

namespace EsCdc.Application.Tests;

// Hand-written in-memory fakes for the ports. Testing use cases against these is the main payoff
// of Clean Architecture: no Postgres, no Elasticsearch, millisecond tests.

internal sealed class FixedClock(DateTimeOffset now) : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => now;
}

internal sealed class InMemoryProductRepository: IProductRepository
{
    public Dictionary<Guid, Product> Rows { get; } = [];
    public int Writes { get; private set; }

    public Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<Product>>([.. Rows.Values]);

    public Task<Product?> GetAsync(Guid id, CancellationToken ct) =>
        Task.FromResult(Rows.GetValueOrDefault(id));

    public Task AddAsync(Product product, CancellationToken ct)
    {
        Rows.Add(product.Id, product);
        Writes++;
        return Task.CompletedTask;
    }

    public Task UpdateAsync(Product product, CancellationToken ct)
    {
        Rows[product.Id] = product;
        Writes++;
        return Task.CompletedTask;
    }

    public Task<bool> DeleteAsync(Guid id, CancellationToken ct) => Task.FromResult(Rows.Remove(id));
}

internal sealed class RecordingProductSearch: IProductSearch
{
    public List<(string Query, int Size)> Calls { get; } = [];

    public Task<SearchResult> SearchAsync(string query, int size, CancellationToken ct)
    {
        Calls.Add((query, size));
        return Task.FromResult(new SearchResult(query, Total: 0, TookMs: 1, Hits: []));
    }
}

// Shared call log, so tests can assert the ORDER of apply vs confirm across two fakes.
internal sealed class CallLog : List<string>;

internal sealed class RecordingSearchIndex(CallLog log) : ISearchIndex
{
    public List<IReadOnlyList<ChangeEvent>> Batches { get; } = [];
    public List<Lsn> Versions { get; } = [];
    public Func<IReadOnlyList<ChangeEvent>, bool> FailWhen { get; init; } = _ => false;
    public Action? OnApply { get; init; }

    public Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        OnApply?.Invoke();
        if (FailWhen(changes))
        {
            throw new HttpRequestException("Elasticsearch is down");
        }
        Batches.Add(changes);
        Versions.Add(version);
        log.Add($"apply:{changes.Count}");
        return Task.CompletedTask;
    }
}

internal sealed class FakeChangeStream(CallLog log, params Transaction[] transactions) : IChangeStream
{
    private CancellationToken _session;

    public async IAsyncEnumerable<Transaction> ReadAsync([EnumeratorCancellation] CancellationToken ct)
    {
        _session = ct;
        foreach (var tx in transactions)
        {
            await Task.Yield();
            yield return tx;
        }
    }

    public Task ConfirmAsync(Lsn lsn, CancellationToken ct)
    {
        // Like Npgsql: cancelling the read token aborts the replication session at once, and a
        // confirm can't be sent over an aborted session.
        _session.ThrowIfCancellationRequested();
        ct.ThrowIfCancellationRequested();
        log.Add($"confirm:{lsn}");
        return Task.CompletedTask;
    }
}

internal sealed class FakeSnapshotReader(params RowInserted[] rows) : ISnapshotReader
{
    public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
    {
        foreach (var row in rows)
        {
            await Task.Yield();
            yield return row;
        }
    }
}
