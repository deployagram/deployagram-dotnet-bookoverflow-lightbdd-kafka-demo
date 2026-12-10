using System.Net;
using System.Text.Json;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.Core;
using Deployagram.Kafka;
using Deployagram.LightBDD;
using Deployagram.WireMock;
using LightBDD.Framework;
using LightBDD.Framework.Scenarios;
using LightBDD.XUnit3;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;
using WireMock.Server;
using Xunit;

namespace BookOverflow.Tests;

[FeatureFixture]
public sealed class BookSuggestionsFeature(TestRun testRun) : FeatureFixture
{
    private static readonly string BookJson = """{"name":"Refactoring","edition":"1st","format":"paperback","authors":["Fowler Martin","Beck Kent"]}""";

    private WireMockServer? classicBooks;
    private (int Status, string Body) response;

    [Scenario]
    public async Task A_reader_is_given_a_book_and_the_suggestion_is_published()
    {
        try
        {
            await Runner.RunScenarioAsync(
                GivenClassicBooksHasABook,
                WhenAReaderAsksForABook,
                ThenTheReaderGetsTheBook,
                ThenTheSuggestionIsPublished);
        }
        finally
        {
            classicBooks?.Stop();
            await DeployagramTestMarks.MarkEndAsync(nameof(BookSuggestionsFeature) + "." + nameof(A_reader_is_given_a_book_and_the_suggestion_is_published));
        }
    }

    // Given: ClassicBooks has a book. The application's call to it must ask for JSON.
    private Task GivenClassicBooksHasABook()
    {
        // Each ClassicBooks call is reported to the Collector as it is made.
        classicBooks = WireMockServer.Start();
        new WireMockRecorder(testRun.Run.Logger!, "BookOverflow", "ClassicBooks").Attach(classicBooks);
        classicBooks
            .Given(Request.Create().WithPath("/ClassicBooks/random").WithHeader("Accept", "application/json").UsingGet())
            .RespondWith(Response.Create().WithStatusCode(200).WithHeader("Content-Type", "application/json").WithBody(BookJson));
        return Task.CompletedTask;
    }

    // When: a reader asks BookOverflow over HTTP for a suggestion for their email.
    private async Task WhenAReaderAsksForABook()
    {
        await using var app = await BookOverflowTestServer.StartAsync(new Uri(classicBooks!.Url!), testRun.Run);
        var url = new Uri($"{app.Url}BookOverflow/suggestion?email={Uri.EscapeDataString(BookOverflowEnvironment.Email)}");
        using var http = new HttpClient();
        var result = await Inbound.GetAsync(testRun.Run.Logger!, http, BookOverflowEnvironment.Caller, BookOverflowEnvironment.CalleeName, url);
        response = (result.Status, result.Body);
    }

    // Then: the reader gets the book back, as JSON.
    private Task ThenTheReaderGetsTheBook()
    {
        Assert.Equal((int)HttpStatusCode.OK, response.Status);
        Assert.Equal(JsonDocument.Parse(BookJson).RootElement.ToString(), JsonDocument.Parse(response.Body).RootElement.ToString());
        return Task.CompletedTask;
    }

    // Then: the suggestion for the reader is on the topic, as an Avro message.
    private Task ThenTheSuggestionIsPublished()
    {
        var kafka = testRun.Run.Kafka;
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                GroupId = "bookoverflow-test-" + Guid.NewGuid(),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .Build();
        consumer.Subscribe(BookOverflowEnvironment.Topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(20));
        Assert.NotNull(result);

        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var value = deserializer.DeserializeAsync(result!.Message.Value, false, new SerializationContext(MessageComponentType.Value, BookOverflowEnvironment.Topic)).GetAwaiter().GetResult();
        Assert.Equal(BookOverflowEnvironment.Email, value["email"]);
        var suggestion = (GenericRecord)value["suggestion"];
        Assert.Equal("Refactoring", suggestion["name"]);
        Assert.Equal("1st", suggestion["edition"]);
        Assert.Equal("paperback", suggestion["format"]);
        return Task.CompletedTask;
    }
}
