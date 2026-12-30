using System;
using Apache.NMS;
using Serilog.Formatting;

namespace Serilog.Sinks.ActiveMQ;

/// <summary>Settings for the ActiveMQ sink.</summary>
public sealed class ActiveMQSinkOptions
{
    /// <summary>
    /// Broker address, for example <c>tcp://localhost:61616</c> or <c>ssl://host:61617</c>.
    /// Not used when <see cref="ConnectionFactory"/> is set.
    /// </summary>
    public string? BrokerUri { get; set; }

    /// <summary>
    /// Target queue or topic: <c>queue://logs</c> or <c>topic://logs</c>. A name without a prefix is a queue.
    /// </summary>
    public string Destination { get; set; } = "queue://logs";

    /// <summary>User name. Leave empty for anonymous access.</summary>
    public string? UserName { get; set; }

    /// <summary>Password.</summary>
    public string? Password { get; set; }

    /// <summary>Creates the message body. The default is Serilog JSON with the rendered message.</summary>
    public ITextFormatter? Formatter { get; set; }

    /// <summary>True (default) if messages must survive a broker restart.</summary>
    public bool Persistent { get; set; } = true;

    /// <summary>How long the broker keeps a message. Zero (default) means it never expires.</summary>
    public TimeSpan TimeToLive { get; set; } = TimeSpan.Zero;

    /// <summary>Longest wait for a broker reply. The default is 30 seconds.</summary>
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Largest message body in bytes (UTF-8). Larger events are skipped and reported in <c>SelfLog</c>. The default is 5 MB.
    /// Keep it well below the broker's <c>maxFrameSize</c> (10 MB in the ActiveMQ Classic default settings):
    /// the broker closes the connection when a message is larger than that.
    /// </summary>
    public int MaxMessageBytes { get; set; } = 5 * 1024 * 1024;

    /// <summary>
    /// Optional custom NMS connection factory, for example <c>Apache.NMS.AMQP.ConnectionFactory</c> to use AMQP 1.0.
    /// </summary>
    public IConnectionFactory? ConnectionFactory { get; set; }

    internal ActiveMQSinkOptions Copy() => (ActiveMQSinkOptions)MemberwiseClone();
}
