using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Apache.NMS;
using Apache.NMS.Util;
using Serilog.Core;
using Serilog.Debugging;
using Serilog.Events;
using Serilog.Formatting;
using Serilog.Formatting.Json;

namespace Serilog.Sinks.ActiveMQ;

/// <summary>
/// Sends each batch in one transaction, so a failed batch can be retried by Serilog without partial sends.
/// When the broker keeps refusing a batch, the events are sent one by one, so one bad event does not lose the others.
/// Serilog never calls <see cref="EmitBatchAsync"/> in parallel, so no locking is needed.
/// </summary>
internal sealed class ActiveMQSink : IBatchedLogEventSink, IDisposable
{
    private const int FailuresBeforeOneByOne = 2;
    private const int MaxRefusedInARow = 3;

    private readonly ActiveMQSinkOptions _options;
    private readonly IConnectionFactory _factory;
    private readonly ITextFormatter _formatter;

    private IConnection? _connection;
    private ISession? _session;
    private IMessageProducer? _producer;
    private volatile bool _connectionFailed;

    // Batches that failed in a row while the broker could be reached.
    private int _refusedBatches;
    // Events of the current batch that are finished (sent alone or skipped), so a retry does not send them again.
    private readonly HashSet<LogEvent> _finished = new();

    public ActiveMQSink(ActiveMQSinkOptions options)
    {
        // A copy, so that later changes to the caller's object cannot skip the checks below.
        options = options?.Copy() ?? throw new ArgumentNullException(nameof(options));
        _options = options;

        options.Destination = CheckDestination(options.Destination);
        if (options.ConnectionFactory is null && string.IsNullOrWhiteSpace(options.BrokerUri))
            throw new ArgumentException("BrokerUri or ConnectionFactory is required.", nameof(options));
        if (options.TimeToLive < TimeSpan.Zero)
            throw new ArgumentException("TimeToLive cannot be negative.", nameof(options));
        if (options.RequestTimeout <= TimeSpan.Zero)
            throw new ArgumentException("RequestTimeout must be more than zero.", nameof(options));
        if (options.MaxMessageBytes <= 0)
            throw new ArgumentException("MaxMessageBytes must be more than zero.", nameof(options));

        _factory = options.ConnectionFactory ?? new Apache.NMS.ActiveMQ.ConnectionFactory(options.BrokerUri);
        _formatter = options.Formatter ?? new JsonFormatter(renderMessage: true);
    }

    public async Task EmitBatchAsync(IReadOnlyCollection<LogEvent> batch)
    {
        if (_refusedBatches < FailuresBeforeOneByOne)
        {
            await EnsureConnectedAsync().ConfigureAwait(false);
            try
            {
                await SendAsync(batch).ConfigureAwait(false);
            }
            catch
            {
                _refusedBatches++;
                throw;
            }
        }
        else
        {
            await SendOneByOneAsync(batch).ConfigureAwait(false);
        }

        _refusedBatches = 0;
        _finished.Clear();
    }

    /// <summary>
    /// Sends each event in its own transaction. A refused event is skipped only when a later event is accepted:
    /// that shows the event is the problem and not the broker. Otherwise this throws, and Serilog tries again later.
    /// </summary>
    private async Task SendOneByOneAsync(IEnumerable<LogEvent> batch)
    {
        var refused = new List<(LogEvent Event, Exception Error)>();
        foreach (var logEvent in batch)
        {
            if (_finished.Contains(logEvent))
                continue;

            await EnsureConnectedAsync().ConfigureAwait(false);
            try
            {
                await SendAsync(new[] { logEvent }).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                refused.Add((logEvent, ex));
                if (refused.Count == MaxRefusedInARow)
                    throw;
                continue;
            }

            _finished.Add(logEvent);
            foreach (var (badEvent, error) in refused)
            {
                SelfLog.WriteLine("ActiveMQ sink skipped an event that the broker refused ({0}): {1}", Describe(badEvent), error);
                _finished.Add(badEvent);
            }
            refused.Clear();
        }

        if (refused.Count > 0)
            throw new NMSException("The broker refused the last events of the batch.", refused[0].Error);
    }

    private async Task SendAsync(IEnumerable<LogEvent> events)
    {
        try
        {
            foreach (var logEvent in events)
            {
                // One event that cannot be sent must not block the rest of the batch.
                if (!TryFormat(logEvent, out var body))
                    continue;

                var message = await _session!.CreateTextMessageAsync(body).ConfigureAwait(false);
                AddProperties(message, logEvent);
                await _producer!.SendAsync(message).ConfigureAwait(false);
            }

            await _session!.CommitAsync().ConfigureAwait(false);
        }
        catch
        {
            // Closing the session rolls back the open transaction.
            CloseConnection();
            throw;
        }
    }

    public Task OnEmptyBatchAsync() => Task.CompletedTask;

    public void Dispose() => CloseConnection();

    private static string CheckDestination(string? destination)
    {
        destination = destination?.Trim() ?? string.Empty;
        var separator = destination.IndexOf("://", StringComparison.Ordinal);
        var kind = separator < 0 ? "queue" : destination.Substring(0, separator).ToLowerInvariant();
        var name = separator < 0 ? destination : destination.Substring(separator + 3).Trim();

        // Without this check, ActiveMQ accepts "queue://" and "queu://logs" as the names of new queues, with no error.
        if (kind is not ("queue" or "topic") || name.Length == 0)
            throw new ArgumentException($"Destination '{destination}' is not valid. Use queue://name or topic://name.", "options");

        return $"{kind}://{name}";
    }

    private async Task EnsureConnectedAsync()
    {
        if (_connectionFailed)
            CloseConnection();
        if (_producer is not null)
            return;

        try
        {
            await ConnectAsync().ConfigureAwait(false);
        }
        catch
        {
            CloseConnection();
            throw;
        }
    }

    private async Task ConnectAsync()
    {
        _connectionFailed = false;

        _connection = string.IsNullOrEmpty(_options.UserName)
            ? await _factory.CreateConnectionAsync().ConfigureAwait(false)
            : await _factory.CreateConnectionAsync(_options.UserName, _options.Password).ConfigureAwait(false);
        _connection.RequestTimeout = _options.RequestTimeout;
        _connection.ExceptionListener += OnConnectionException;
        await _connection.StartAsync().ConfigureAwait(false);

        _session = await _connection.CreateSessionAsync(AcknowledgementMode.Transactional).ConfigureAwait(false);
        var destination = SessionUtil.GetDestination(_session, _options.Destination);

        var producer = await _session.CreateProducerAsync(destination).ConfigureAwait(false);
        producer.DeliveryMode = _options.Persistent ? MsgDeliveryMode.Persistent : MsgDeliveryMode.NonPersistent;
        producer.TimeToLive = _options.TimeToLive;
        _producer = producer;
    }

    private bool TryFormat(LogEvent logEvent, out string body)
    {
        try
        {
            using var writer = new StringWriter();
            _formatter.Format(logEvent, writer);
            body = writer.ToString().TrimEnd('\r', '\n');

            var size = Encoding.UTF8.GetByteCount(body);
            if (size <= _options.MaxMessageBytes)
                return true;

            SelfLog.WriteLine("ActiveMQ sink skipped an event of {0} bytes, the limit is {1} ({2})", size, _options.MaxMessageBytes, Describe(logEvent));
            return false;
        }
        catch (Exception ex)
        {
            SelfLog.WriteLine("ActiveMQ sink skipped an event that could not be formatted: {0}", ex);
            body = string.Empty;
            return false;
        }
    }

    private static string Describe(LogEvent logEvent)
    {
        var template = logEvent.MessageTemplate.Text;
        return $"{logEvent.Timestamp:O} {logEvent.Level}: {(template.Length > 200 ? template.Substring(0, 200) + "..." : template)}";
    }

    // These can be used in consumer selectors, for example: Level = 'Error'
    private static void AddProperties(ITextMessage message, LogEvent logEvent)
    {
        message.Properties.SetString("Level", logEvent.Level.ToString());

        if (logEvent.Properties.TryGetValue(Constants.SourceContextPropertyName, out var value)
            && value is ScalarValue { Value: string sourceContext })
        {
            message.Properties.SetString("SourceContext", sourceContext);
        }

        if (logEvent.TraceId is { } traceId)
            message.Properties.SetString("TraceId", traceId.ToHexString());
        if (logEvent.SpanId is { } spanId)
            message.Properties.SetString("SpanId", spanId.ToHexString());
    }

    private void OnConnectionException(Exception exception)
    {
        _connectionFailed = true;
        SelfLog.WriteLine("ActiveMQ sink connection failed: {0}", exception);
    }

    private void CloseConnection()
    {
        var connection = _connection;
        _producer = null;
        _session = null;
        _connection = null;

        if (connection is null)
            return;

        try
        {
            connection.ExceptionListener -= OnConnectionException;
            connection.Dispose(); // Also closes the session and the producer.
        }
        catch (Exception ex)
        {
            SelfLog.WriteLine("ActiveMQ sink could not close the connection: {0}", ex);
        }
    }
}
