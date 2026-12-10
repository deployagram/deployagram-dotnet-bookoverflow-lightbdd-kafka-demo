using LightBDD.XUnit3;
using Xunit.v3;
using Xunit;

// Initializes LightBDD for the test run. The Kafka containers are started separately, by TestRun.
[assembly: TestPipelineStartup(typeof(BookOverflow.Tests.BookOverflowLightBddScope))]

namespace BookOverflow.Tests;

public sealed class BookOverflowLightBddScope : LightBddScope
{
}
