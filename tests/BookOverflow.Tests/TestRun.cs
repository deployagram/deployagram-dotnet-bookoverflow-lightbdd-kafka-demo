using Xunit;

namespace BookOverflow.Tests;

/// <summary>Starts Deployagram, then Kafka and the Schema Registry, once for the test run, and stops them at the end.</summary>
public sealed class TestRun : IAsyncLifetime
{
    public BookOverflowRunFixture Run { get; } = new BookOverflowRunFixture();

    public ValueTask InitializeAsync() => new(Run.InitializeAsync());

    public ValueTask DisposeAsync() => new(Run.DisposeAsync());
}
