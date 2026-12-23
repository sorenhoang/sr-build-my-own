using Microsoft.AspNetCore.Mvc;

namespace EsCdc.Presentation.Controllers;

// The UI shows "implementation" so you always know which backend you're talking to.
[ApiController]
[Route("health")]
public sealed class HealthController : ControllerBase
{
    [HttpGet]
    public object Get() => new { status = "ok", implementation = "dotnet" };
}
