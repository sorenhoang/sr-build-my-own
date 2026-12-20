# elasticsearch-cdc — .NET

Not started. Implements the shared spec in [../README.md](../README.md).

- Build: `.sln` + `.csproj` (src + tests, xUnit)
- Dependency candidates: Npgsql has replication support (`LogicalReplicationConnection`) — but M3 is about the protocol, so decide whether to use it or speak pgwire over a raw `Socket`. `HttpClient` + `System.Text.Json` for Elasticsearch.

## Run
_TBD_

## Test
_TBD_
