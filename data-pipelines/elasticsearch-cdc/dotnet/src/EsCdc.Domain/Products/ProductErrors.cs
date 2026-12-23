namespace EsCdc.Domain.Products;

// The messages are part of the API contract: Presentation returns them as {"error": ...} with a 400.
public static class ProductErrors
{
    public const string NameRequired = "name is required";
    public const string CategoryRequired = "category is required";
    public const string PriceNegative = "price must be >= 0";
    public const string PriceTooPrecise = "price must have at most 2 decimals";
}

// Thrown instead of silently ignoring bad input, so the caller always learns what was wrong.
// Carries every error at once, so the UI can show them all in one round trip.
public sealed class ProductValidationException(IReadOnlyList<string> errors)
    : Exception(string.Join("; ", errors))
{
    public IReadOnlyList<string> Errors { get; } = errors;
}
