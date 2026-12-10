using Xunit;

namespace BookOverflow.Tests;

/// <summary>Holds the Kafka and Schema Registry containers for the test run, started once and stopped at the end.</summary>
public sealed class TestRun : IAsyncLifetime
{
    public KafkaFixture Kafka { get; } = new KafkaFixture();

    public ValueTask InitializeAsync() => new(Kafka.InitializeAsync());

    public ValueTask DisposeAsync() => new(Kafka.DisposeAsync());
}
