using EsCdc.Domain.Changes;

namespace EsCdc.Domain.Tests;

public class LsnTests
{
    [Theory]
    [InlineData("0/0", 0UL)]
    [InlineData("0/16B3748", 0x16B3748UL)]
    [InlineData("16/B374D848", 0x16_B374D848UL)]
    [InlineData("FFFFFFFF/FFFFFFFF", ulong.MaxValue)]
    public void Parses_postgres_text_form(string text, ulong expected)
    {
        Assert.Equal(expected, Lsn.Parse(text).Value);
    }

    [Theory]
    [InlineData("0/16B3748")]
    [InlineData("16/B374D848")]
    public void Formats_back_to_the_same_text(string text)
    {
        Assert.Equal(text, Lsn.Parse(text).ToString());
    }

    [Theory]
    [InlineData("")]
    [InlineData("16B3748")]
    [InlineData("0/16B3748/1")]
    [InlineData("G/0")]
    [InlineData("1FFFFFFFF/0")]
    public void Rejects_malformed_text(string text)
    {
        Assert.False(Lsn.TryParse(text, out _));
        Assert.Throws<FormatException>(() => Lsn.Parse(text));
    }

    [Fact]
    public void Orders_by_position_in_the_wal_not_by_text()
    {
        // As strings "0/FFFFFFFF" > "1/0", but 1/0 is later in the WAL.
        var earlier = Lsn.Parse("0/FFFFFFFF");
        var later = Lsn.Parse("1/0");

        Assert.True(earlier < later);
        Assert.True(later > earlier);
        Assert.Equal(-1, earlier.CompareTo(later));
    }
}
