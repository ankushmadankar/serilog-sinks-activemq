using System;
using Serilog.Configuration;
using Serilog.Core;
using Serilog.Events;
using Serilog.Formatting;
using Serilog.Sinks.ActiveMQ;

namespace Serilog;

/// <summary>Adds <c>WriteTo.ActiveMQ()</c> to Serilog.</summary>
public static class ActiveMQLoggerConfigurationExtensions
{
    /// <summary>Writes log events to an ActiveMQ queue or topic. Works from code and from appsettings.json.</summary>
    /// <param name="sinkConfiguration">The <c>WriteTo</c> object.</param>
    /// <param name="brokerUri">Broker address, for example <c>tcp://localhost:61616</c>.</param>
    /// <param name="destination"><c>queue://name</c> or <c>topic://name</c>. No prefix means queue.</param>
    /// <param name="userName">User name, or null for anonymous access.</param>
    /// <param name="password">Password.</param>
    /// <param name="formatter">Creates the message body. The default is Serilog JSON.</param>
    /// <param name="persistent">True if messages must survive a broker restart.</param>
    /// <param name="timeToLive">How long the broker keeps a message. Null means it never expires.</param>
    /// <param name="batchSizeLimit">Most events in one transaction.</param>
    /// <param name="bufferingTimeLimit">Longest wait before a batch is sent. The default is 2 seconds.</param>
    /// <param name="queueLimit">Most events held in memory. New events are dropped when it is full.</param>
    /// <param name="requestTimeout">Longest wait for a broker reply. The default is 30 seconds.</param>
    /// <param name="retryTimeLimit">How long a failed batch is retried before it is dropped. The default is 10 minutes.</param>
    /// <param name="maxMessageBytes">Largest message body in bytes. Larger events are skipped.</param>
    /// <param name="restrictedToMinimumLevel">Lowest level to send.</param>
    /// <param name="levelSwitch">Changes the lowest level at runtime.</param>
    public static LoggerConfiguration ActiveMQ(
        this LoggerSinkConfiguration sinkConfiguration,
        string brokerUri,
        string destination = "queue://logs",
        string? userName = null,
        string? password = null,
        ITextFormatter? formatter = null,
        bool persistent = true,
        TimeSpan? timeToLive = null,
        int batchSizeLimit = 500,
        TimeSpan? bufferingTimeLimit = null,
        int queueLimit = 100_000,
        TimeSpan? requestTimeout = null,
        TimeSpan? retryTimeLimit = null,
        int maxMessageBytes = 5 * 1024 * 1024,
        LogEventLevel restrictedToMinimumLevel = LevelAlias.Minimum,
        LoggingLevelSwitch? levelSwitch = null)
    {
        var options = new ActiveMQSinkOptions
        {
            BrokerUri = brokerUri,
            Destination = destination,
            UserName = userName,
            Password = password,
            Formatter = formatter,
            Persistent = persistent,
            TimeToLive = timeToLive ?? TimeSpan.Zero,
            RequestTimeout = requestTimeout ?? TimeSpan.FromSeconds(30),
            MaxMessageBytes = maxMessageBytes
        };
        var batching = new BatchingOptions
        {
            BatchSizeLimit = batchSizeLimit,
            BufferingTimeLimit = bufferingTimeLimit ?? TimeSpan.FromSeconds(2),
            QueueLimit = queueLimit,
            RetryTimeLimit = retryTimeLimit ?? TimeSpan.FromMinutes(10)
        };

        return sinkConfiguration.ActiveMQ(options, batching, restrictedToMinimumLevel, levelSwitch);
    }

    /// <summary>Writes log events to an ActiveMQ queue or topic, with full control of all settings.</summary>
    /// <param name="sinkConfiguration">The <c>WriteTo</c> object.</param>
    /// <param name="options">Sink settings.</param>
    /// <param name="batchingOptions">Serilog batching and retry settings, or null for the Serilog defaults.</param>
    /// <param name="restrictedToMinimumLevel">Lowest level to send.</param>
    /// <param name="levelSwitch">Changes the lowest level at runtime.</param>
    public static LoggerConfiguration ActiveMQ(
        this LoggerSinkConfiguration sinkConfiguration,
        ActiveMQSinkOptions options,
        BatchingOptions? batchingOptions = null,
        LogEventLevel restrictedToMinimumLevel = LevelAlias.Minimum,
        LoggingLevelSwitch? levelSwitch = null)
    {
        if (sinkConfiguration is null) throw new ArgumentNullException(nameof(sinkConfiguration));

        return sinkConfiguration.Sink(
            new ActiveMQSink(options),
            batchingOptions ?? new BatchingOptions(),
            restrictedToMinimumLevel,
            levelSwitch);
    }
}
