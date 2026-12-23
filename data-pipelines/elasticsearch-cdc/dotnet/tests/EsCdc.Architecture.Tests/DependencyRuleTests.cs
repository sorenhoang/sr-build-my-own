using System.Xml.Linq;

namespace EsCdc.Architecture.Tests;

// The dependency rule: source dependencies point inward only.
//   Domain ← Application ← Infrastructure ← Presentation (composition root)
// We check the .csproj files rather than compiled assemblies because the C# compiler drops
// references that no code uses yet — a bad reference would go unnoticed until someone used it.
public class DependencyRuleTests
{
    public static TheoryData<string, string[]> AllowedReferences => new()
    {
        { "EsCdc.Domain", [] },
        { "EsCdc.Application", ["EsCdc.Domain"] },
        { "EsCdc.Infrastructure", ["EsCdc.Application"] },
        { "EsCdc.Presentation", ["EsCdc.Application", "EsCdc.Infrastructure"] },
    };

    [Theory]
    [MemberData(nameof(AllowedReferences))]
    public void Project_references_only_inner_layers(string project, string[] allowed)
    {
        var actual = ProjectReferencesOf(project);

        Assert.Empty(actual.Except(allowed));
    }

    [Fact]
    public void Domain_has_no_package_dependencies()
    {
        // The core must stay framework-free: no Npgsql, no HTTP, no hosting.
        var packages = Csproj("EsCdc.Domain").Descendants("PackageReference");

        Assert.Empty(packages);
    }

    private static IEnumerable<string> ProjectReferencesOf(string project) =>
        Csproj(project)
            .Descendants("ProjectReference")
            // dotnet CLI writes Windows separators even on macOS/Linux, where Path won't split on '\'.
            .Select(r => ((string?)r.Attribute("Include") ?? "").Replace('\\', '/'))
            .Select(Path.GetFileNameWithoutExtension)
            .OfType<string>();

    private static XDocument Csproj(string project) =>
        XDocument.Load(Path.Combine(SolutionDir(), "src", project, $"{project}.csproj"));

    private static string SolutionDir()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !dir.EnumerateFiles("EsCdc.slnx").Any())
        {
            dir = dir.Parent;
        }
        return dir?.FullName ?? throw new InvalidOperationException("EsCdc.slnx not found above test output");
    }
}
