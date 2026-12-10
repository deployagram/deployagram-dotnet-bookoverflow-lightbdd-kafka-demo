using BookOverflow.Tests;
using Xunit;

// Starts Kafka and the Schema Registry once for the test run.
[assembly: AssemblyFixture(typeof(TestRun))]
