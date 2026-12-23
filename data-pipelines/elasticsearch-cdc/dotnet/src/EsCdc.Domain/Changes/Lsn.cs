using System.Globalization;

namespace EsCdc.Domain.Changes;

// A Log Sequence Number: a byte offset into Postgres' write-ahead log (WAL).
// Postgres prints it as two 32-bit hex halves, "hi/lo" (e.g. 16/B374D848); the replication
// protocol sends it as one big-endian uint64. It's the CDC "bookmark": the slot remembers the
// last LSN we confirmed, and replication resumes from there after a restart.
// Always compare numerically — as text, "0/FFFFFFFF" sorts after "1/0".
public readonly record struct Lsn(ulong Value) : IComparable<Lsn>
{
    public static readonly Lsn Zero = new(0);

    public static Lsn Parse(string text) =>
        TryParse(text, out var lsn) ? lsn : throw new FormatException($"Invalid LSN '{text}', expected 'X/X' in hex.");

    public static bool TryParse(string? text, out Lsn lsn)
    {
        lsn = Zero;
        if (text?.Split('/') is not [var hi, var lo])
        {
            return false;
        }

        // AllowHexSpecifier (not HexNumber): rejects surrounding whitespace, and uint overflow
        // rejects halves longer than 8 hex digits.
        const NumberStyles hex = NumberStyles.AllowHexSpecifier;
        if (!uint.TryParse(hi, hex, CultureInfo.InvariantCulture, out var high) ||
            !uint.TryParse(lo, hex, CultureInfo.InvariantCulture, out var low))
        {
            return false;
        }

        lsn = new Lsn(((ulong)high << 32) | low);
        return true;
    }

    public override string ToString() => $"{(uint)(Value >> 32):X}/{(uint)Value:X}";

    public int CompareTo(Lsn other) => Value.CompareTo(other.Value);

    public static bool operator <(Lsn left, Lsn right) => left.Value < right.Value;
    public static bool operator >(Lsn left, Lsn right) => left.Value > right.Value;
    public static bool operator <=(Lsn left, Lsn right) => left.Value <= right.Value;
    public static bool operator >=(Lsn left, Lsn right) => left.Value >= right.Value;
}
