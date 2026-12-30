# Serilog.Sinks.ActiveMQ

Serilog sink that writes log events to an Apache ActiveMQ queue or topic.
It uses the OpenWire protocol, which both ActiveMQ Classic and ActiveMQ Artemis support.

## Use from code

```csharp
Log.Logger = new LoggerConfiguration()
    .WriteTo.ActiveMQ("tcp://localhost:61616", "queue://app.logs")
    .CreateLogger();

// Important: sends the last events before the app stops.
Log.CloseAndFlush();
```

## Use from appsettings.json

Needs the `Serilog.Settings.Configuration` package.

```json
{
  "Serilog": {
    "Using": [ "Serilog.Sinks.ActiveMQ" ],
    "WriteTo": [
      {
        "Name": "ActiveMQ",
        "Args": {
          "brokerUri": "tcp://localhost:61616",
          "destination": "topic://app.logs",
          "batchSizeLimit": 500,
          "bufferingTimeLimit": "00:00:02",
          "requestTimeout": "00:00:30",
          "retryTimeLimit": "00:10:00"
        }
      }
    ]
  }
}
```

Do not store the password in `appsettings.json`. Use user secrets or environment variables.

## How it works

- One log event becomes one text message. The default body is Serilog JSON. Use `formatter` to change it.
- Message properties `Level`, `SourceContext`, `TraceId` and `SpanId` can be used in selectors, for example `Level = 'Error'`.
- Each batch is one transaction. If it fails, the sink reconnects and Serilog retries the batch.
- Events larger than `maxMessageBytes` (default 5 MB) are skipped. Keep this well below the broker's `maxFrameSize`.
- If the broker keeps refusing a batch, the sink sends its events one by one. It skips a refused event when a later
  event is accepted. A refused event with no later event in the batch is retried until `retryTimeLimit`, and newer events wait.
- A destination that is not `queue://name`, `topic://name` or a plain name gives an error at start.
- If the connection is lost during a commit, the batch can be sent twice.
- Events wait in memory only. They are lost if the app crashes, if the broker is down longer than the
  retry limit (`retryTimeLimit`, default 10 minutes), or if the memory queue is full.
- Errors do not reach the app. Use `SelfLog.Enable(Console.Error)` to see them.
- Avoid `failover:` addresses. They can wait forever when the broker is down, and the sink reconnects by itself.

## Login and SSL

```csharp
.WriteTo.ActiveMQ("ssl://broker.example.com:61617", "queue://app.logs", userName: "app", password: password)
```

- The user needs the `write` right on the destination, and the `admin` right if the queue or topic does not exist yet.
- With SSL, Windows must trust the broker's certificate. For a self-signed certificate, give the sink a copy of it:
  `ssl://host:61617?transport.brokerCertFilename=C:/certs/broker.cer`. Then only that certificate is accepted.
  The host name is not checked in this case.
- Use `transport.acceptInvalidBrokerCert=true` only for tests. It accepts every certificate.
- A wrong password, a missing right or a certificate that is not trusted does not stop the app.
  The error is visible only in `SelfLog`, so check it when you set up a new broker.

## AMQP 1.0

Install `Apache.NMS.AMQP` and give its connection factory to the sink. This works from code only, not from `appsettings.json`.
Tested with `Apache.NMS.AMQP` 2.4.0 and ActiveMQ Classic 6.4.0, also with login and SSL (`amqps://`).

```csharp
.WriteTo.ActiveMQ(new ActiveMQSinkOptions
{
    ConnectionFactory = new Apache.NMS.AMQP.ConnectionFactory("amqp://localhost:5672"),
    Destination = "queue://app.logs"
})
```

ActiveMQ Classic 6.4.0 has AMQP turned off by default. Turn it on in `conf/activemq.xml`:

```xml
<transportConnector name="amqp" uri="amqp://localhost:5672?transport.transformer=jms"/>
```

`transport.transformer=jms` is needed when consumers read with another protocol, such as OpenWire.
Without it, those consumers get raw AMQP bytes and not a text message. Consumers that use AMQP work without it.

## Build

```powershell
msbuild Serilog.Sinks.ActiveMQ.slnx -restore -p:Configuration=Release
msbuild src\Serilog.Sinks.ActiveMQ\Serilog.Sinks.ActiveMQ.csproj -t:Pack -p:Configuration=Release
```

The package is written to `artifacts`.

## Test with a real broker

```powershell
docker run --rm -p 61616:61616 apache/activemq-classic
dotnet run --project sample/Sample
```
