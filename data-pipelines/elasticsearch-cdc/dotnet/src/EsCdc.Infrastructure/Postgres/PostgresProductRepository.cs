using EsCdc.Application.Products;
using EsCdc.Domain.Products;
using Npgsql;

namespace EsCdc.Infrastructure.Postgres;

// Adapter for IProductRepository: plain SQL over Npgsql, no ORM, so every query is visible.
//
// NpgsqlDataSource owns the connection pool and is meant to be a singleton; each call borrows a
// connection for one command and returns it. Parameters are positional ($1, $2...), which is
// Postgres' native placeholder syntax; values never get concatenated into SQL.
//
// Type mapping worth knowing:
//   uuid        ↔ Guid
//   text[]      ↔ string[]
//   numeric     ↔ decimal          (exact; never double for money)
//   timestamptz ↔ DateTimeOffset   Npgsql only accepts offset 0 (UTC) when writing; Postgres
//                                  keeps microseconds, so .NET's 100ns ticks get rounded.
public sealed class PostgresProductRepository(NpgsqlDataSource dataSource) : IProductRepository
{
    private const string Columns = "id, name, description, category, price, tags, created_at, updated_at";

    public async Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct)
    {
        // ponytail: unbounded, fine for a demo table; add offset/limit if it grows.
        await using var cmd = dataSource.CreateCommand($"select {Columns} from products order by id desc");
        await using var reader = await cmd.ExecuteReaderAsync(ct);

        var products = new List<Product>();
        while (await reader.ReadAsync(ct))
        {
            products.Add(Read(reader));
        }
        return products;
    }

    public async Task<Product?> GetAsync(Guid id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"select {Columns} from products where id = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = id });
        await using var reader = await cmd.ExecuteReaderAsync(ct);

        return await reader.ReadAsync(ct) ? Read(reader) : null;
    }

    public async Task AddAsync(Product product, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            $"insert into products ({Columns}) values ($1, $2, $3, $4, $5, $6, $7, $8)");
        AddParameters(cmd, product.Id, product.Name, product.Description, product.Category,
            product.Price, product.Tags.ToArray(), product.CreatedAt, product.UpdatedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    // created_at is deliberately not in the SET list: it never changes after insert.
    // ponytail: a row deleted concurrently makes this a silent no-op (0 rows); return the count if callers need it.
    public async Task UpdateAsync(Product product, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            update products
            set name = $2, description = $3, category = $4, price = $5, tags = $6, updated_at = $7
            where id = $1
            """);
        AddParameters(cmd, product.Id, product.Name, product.Description, product.Category,
            product.Price, product.Tags.ToArray(), product.UpdatedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<bool> DeleteAsync(Guid id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("delete from products where id = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = id });
        return await cmd.ExecuteNonQueryAsync(ct) > 0;
    }

    // Positional parameters in order; C# null becomes SQL NULL (Npgsql wants DBNull for that).
    private static void AddParameters(NpgsqlCommand cmd, params object?[] values)
    {
        foreach (var value in values)
        {
            cmd.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        }
    }

    // Column order matches the Columns constant. Restore, not Create: a stored row keeps its id
    // and timestamps and isn't re-validated.
    private static Product Read(NpgsqlDataReader r) =>
        Product.Restore(
            id: r.GetGuid(0),
            name: r.GetString(1),
            description: r.IsDBNull(2) ? null : r.GetString(2),
            category: r.GetString(3),
            price: r.GetDecimal(4),
            tags: r.GetFieldValue<string[]>(5),
            createdAt: r.GetFieldValue<DateTimeOffset>(6),
            updatedAt: r.GetFieldValue<DateTimeOffset>(7));
}
