using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Apache.NMS;
using Microsoft.Extensions.Configuration;
using NSubstitute;
using Serilog.Configuration;
using Serilog.Events;
using Serilog.Formatting;
using Serilog.Parsing;
using Xunit;

namespace Serilog.Sinks.ActiveMQ.Tests;

public class ActiveMQSinkTests
{
    private readonly FakeBroker _broker = new();

    private ActiveMQSinkOptions Options() => new() { ConnectionFactory = _broker.Factory, Destination = "queue://app.logs" };

    private static LogEvent Event(string text, LogEventLevel level = LogEventLevel.Information, params LogEventProperty[] properties) =>
        new(DateTimeOffset.UtcNow, level, null, new MessageTemplateParser().Parse(text), properties);

    [Fact]
    public async Task Sends_one_message_per_event_in_one_commit()
    {
        using var sink = new ActiveMQSink(Options());

        await sink.EmitBatchAsync(new[] { Event("one"), Event("two") });

        Assert.Equal(2, _broker.Committed.Count);
        await _broker.Session!.Received(1).CommitAsync();
        using var json = JsonDocument.Parse(_broker.Committed[0].Text);
        Assert.Equal("one", json.RootElement.GetProperty("RenderedMessage").GetString());
    }

    [Fact]
    public async Task Adds_properties_for_selectors()
    {
        using var sink = new ActiveMQSink(Options());
        var traceId = ActivityTraceId.CreateRandom();
        var spanId = ActivitySpanId.CreateRandom();
        var logEvent = new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Error, null, new MessageTemplateParser().Parse("x"),
            new[] { new LogEventProperty("SourceContext", new ScalarValue("My.Service")) }, traceId, spanId);

        await sink.EmitBatchAsync(new[] { logEvent });

        var properties = _broker.Committed.Single().Properties;
        Assert.Equal("Error", properties.GetString("Level"));
        Assert.Equal("My.Service", properties.GetString("SourceContext"));
        Assert.Equal(traceId.ToHexString(), properties.GetString("TraceId"));
        Assert.Equal(spanId.ToHexString(), properties.GetString("SpanId"));
    }

    [Fact]
    public async Task Reuses_the_connection()
    {
        using var sink = new ActiveMQSink(Options());

        await sink.EmitBatchAsync(new[] { Event("one") });
        await sink.EmitBatchAsync(new[] { Event("two") });

        Assert.Single(_broker.Connections);
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(0, 1)]
    public async Task Failed_batch_throws_closes_and_can_be_retried_without_duplicates(int failedSends, int failedCommits)
    {
        using var sink = new ActiveMQSink(Options());
        _broker.FailNextSends = failedSends;
        _broker.FailNextCommits = failedCommits;
        var batch = new[] { Event("one"), Event("two") };

        await Assert.ThrowsAsync<NMSException>(() => sink.EmitBatchAsync(batch));
        Assert.Empty(_broker.Committed);
        _broker.Connections[0].Received(1).Dispose();

        await sink.EmitBatchAsync(batch);
        Assert.Equal(2, _broker.Committed.Count);
        Assert.Equal(2, _broker.Connections.Count);
    }

    [Fact]
    public async Task Reconnects_after_the_connection_reports_an_error()
    {
        using var sink = new ActiveMQSink(Options());
        await sink.EmitBatchAsync(new[] { Event("one") });

        _broker.Connections[0].ExceptionListener += Raise.Event<ExceptionListener>(new NMSException("lost"));
        await sink.EmitBatchAsync(new[] { Event("two") });

        Assert.Equal(2, _broker.Connections.Count);
        Assert.Equal(2, _broker.Committed.Count);
    }

    [Fact]
    public async Task Event_that_cannot_be_formatted_is_skipped()
    {
        var options = Options();
        options.Formatter = new FailingFormatter();
        using var sink = new ActiveMQSink(options);

        await sink.EmitBatchAsync(new[] { Event("bad"), Event("good") });

        Assert.Equal("good", _broker.Committed.Single().Text);
    }

    private sealed class TextFormatter : ITextFormatter
    {
        public void Format(LogEvent logEvent, TextWriter output) => output.Write(logEvent.MessageTemplate.Text);
    }

    private ActiveMQSink TextSink(int maxMessageBytes = 1000)
    {
        var options = Options();
        options.Formatter = new TextFormatter();
        options.MaxMessageBytes = maxMessageBytes;
        return new ActiveMQSink(options);
    }

    private string[] Sent => _broker.Committed.Select(m => m.Text).ToArray();

    [Fact]
    public async Task Event_over_the_size_limit_is_skipped()
    {
        using var sink = TextSink(maxMessageBytes: 4);

        // "ååå" has 3 characters but 6 bytes.
        await sink.EmitBatchAsync(new[] { Event("ååå"), Event("four") });

        Assert.Equal(new[] { "four" }, Sent);
    }

    [Fact]
    public async Task Refused_event_does_not_lose_the_batch()
    {
        using var sink = TextSink();
        _broker.Refuses = text => text == "bad";
        var batch = new[] { Event("one"), Event("bad"), Event("two") };

        await Assert.ThrowsAsync<NMSException>(() => sink.EmitBatchAsync(batch));
        await Assert.ThrowsAsync<NMSException>(() => sink.EmitBatchAsync(batch));
        await sink.EmitBatchAsync(batch);

        Assert.Equal(new[] { "one", "two" }, Sent);

        // Back to one transaction per batch.
        await sink.EmitBatchAsync(new[] { Event("three"), Event("four") });
        await _broker.Session!.Received(1 + 1).CommitAsync(); // "two" alone, then the batch, on the same session.
    }

    [Fact]
    public async Task Events_are_kept_and_not_sent_twice_when_the_broker_refuses_everything_for_a_while()
    {
        using var sink = TextSink();
        var batch = new[] { Event("one"), Event("two"), Event("three") };
        _broker.Refuses = text => text != "one";

        for (var i = 0; i < 4; i++)
            await Assert.ThrowsAnyAsync<NMSException>(() => sink.EmitBatchAsync(batch));
        Assert.Equal(new[] { "one" }, Sent);

        _broker.Refuses = _ => false;
        await sink.EmitBatchAsync(batch);
        Assert.Equal(new[] { "one", "two", "three" }, Sent);
    }

    [Fact]
    public async Task Later_changes_to_the_options_are_ignored()
    {
        var options = Options();
        using var sink = new ActiveMQSink(options);
        options.Destination = "queue://other";
        options.RequestTimeout = TimeSpan.Zero;

        await sink.EmitBatchAsync(new[] { Event("one") });

        _broker.Session!.Received(1).GetQueue("app.logs");
        Assert.Equal(TimeSpan.FromSeconds(30), _broker.Connections[0].RequestTimeout);
    }

    [Theory]
    [InlineData("")]
    [InlineData("queue://")]
    [InlineData("topic:// ")]
    [InlineData("queu://app.logs")]
    public void Bad_destination_is_refused(string destination)
    {
        var options = Options();
        options.Destination = destination;

        Assert.Throws<ArgumentException>(() => new ActiveMQSink(options));
    }

    [Theory]
    [InlineData("app.logs")]
    [InlineData("QUEUE://app.logs")]
    public async Task Plain_and_upper_case_destinations_are_queues(string destination)
    {
        var options = Options();
        options.Destination = destination;
        using var sink = new ActiveMQSink(options);

        await sink.EmitBatchAsync(new[] { Event("one") });

        _broker.Session!.Received(1).GetQueue("app.logs");
    }

    [Theory]
    [InlineData("requestTimeout", "00:00:00")]
    [InlineData("retryTimeLimit", "-00:00:01")]
    [InlineData("maxMessageBytes", "0")]
    public void New_settings_are_read_from_appsettings(string name, string badValue)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Serilog:Using:0"] = "Serilog.Sinks.ActiveMQ",
            ["Serilog:WriteTo:0:Name"] = "ActiveMQ",
            ["Serilog:WriteTo:0:Args:brokerUri"] = "tcp://localhost:61616",
            [$"Serilog:WriteTo:0:Args:{name}"] = badValue
        }).Build();

        // The bad value is refused, which proves that it was read.
        var error = Assert.ThrowsAny<Exception>(() => new LoggerConfiguration().ReadFrom.Configuration(configuration).CreateLogger());
        Assert.IsAssignableFrom<ArgumentException>(error.GetBaseException());
    }

    [Fact]
    public async Task Applies_options()
    {
        var options = Options();
        options.UserName = "test-user";
        options.Password = "test-password";
        options.Destination = "topic://app.logs";
        options.Persistent = false;
        options.TimeToLive = TimeSpan.FromHours(1);
        options.RequestTimeout = TimeSpan.FromSeconds(5);
        using var sink = new ActiveMQSink(options);

        await sink.EmitBatchAsync(new[] { Event("one") });

        await _broker.Factory.Received(1).CreateConnectionAsync("test-user", "test-password");
        _broker.Session!.Received(1).GetTopic("app.logs");
        Assert.Equal(MsgDeliveryMode.NonPersistent, _broker.Producer!.DeliveryMode);
        Assert.Equal(TimeSpan.FromHours(1), _broker.Producer.TimeToLive);
        Assert.Equal(TimeSpan.FromSeconds(5), _broker.Connections[0].RequestTimeout);
    }

    [Fact]
    public void Missing_broker_uri_is_refused() =>
        Assert.Throws<ArgumentException>(() => new ActiveMQSink(new ActiveMQSinkOptions()));

    [Fact]
    public void Logger_flushes_retries_and_closes_on_dispose()
    {
        _broker.FailNextCommits = 1;
        var batching = new BatchingOptions { BufferingTimeLimit = TimeSpan.FromMilliseconds(50) };

        using (var logger = new LoggerConfiguration().WriteTo.ActiveMQ(Options(), batching).CreateLogger())
        {
            logger.Information("Order {OrderId} saved", 42);
            Assert.True(System.Threading.SpinWait.SpinUntil(() => _broker.Committed.Count == 1, TimeSpan.FromSeconds(20)));
        }

        _broker.Connections.Last().Received(1).Dispose();
    }

    [Fact]
    public void Can_be_set_up_from_appsettings()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Serilog:Using:0"] = "Serilog.Sinks.ActiveMQ",
            ["Serilog:WriteTo:0:Name"] = "ActiveMQ",
            ["Serilog:WriteTo:0:Args:brokerUri"] = "not a valid uri",
            ["Serilog:WriteTo:0:Args:destination"] = "queue://app.logs",
            ["Serilog:WriteTo:0:Args:bufferingTimeLimit"] = "00:00:01"
        }).Build();

        // The bad address proves that the sink was really found and created.
        var error = Assert.ThrowsAny<Exception>(() => new LoggerConfiguration().ReadFrom.Configuration(configuration).CreateLogger());
        Assert.IsType<UriFormatException>(error.GetBaseException());
    }

    private sealed class FailingFormatter : ITextFormatter
    {
        public void Format(LogEvent logEvent, TextWriter output)
        {
            if (logEvent.MessageTemplate.Text == "bad")
                throw new InvalidOperationException("cannot format");
            output.Write(logEvent.MessageTemplate.Text);
        }
    }
}
