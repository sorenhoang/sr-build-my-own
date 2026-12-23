using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;
using Microsoft.AspNetCore.Mvc;

namespace EsCdc.Presentation.Controllers;

// M8: how far behind the pipeline is (see api-spec.md). Reads Postgres and Elasticsearch directly,
// like the worker reaches for concrete adapters: there's no use case to put in between.
[ApiController]
[Route("cdc")]
public sealed class CdcController(PgOutputChangeStream stream, ElasticsearchSearchIndex sink) : ControllerBase
{
    [HttpGet("status")]
    public async Task<IActionResult> Status(CancellationToken ct)
    {
        if (await stream.StatusAsync(ct) is not { } slot)
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { error = $"slot {stream.SlotName} does not exist yet" });

        return Ok(new
        {
            slot = slot.Slot,
            active = slot.Active,
            confirmedLsn = slot.ConfirmedLsn.ToString(),
            walLsn = slot.WalLsn.ToString(),
            lagBytes = slot.LagBytes,
            retainedWalBytes = slot.RetainedWalBytes,
            deadLetters = await sink.DeadLetterCountAsync(ct),
        });
    }
}
