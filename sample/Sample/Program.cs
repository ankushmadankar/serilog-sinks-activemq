using System;
using Apache.NMS;
using Apache.NMS.Util;
using Serilog;
using Serilog.Debugging;

// Sends 10 log events to a real broker and reads them back.
// Settings: ACTIVEMQ_URI, ACTIVEMQ_USER, ACTIVEMQ_PASSWORD
const string queue = "queue://serilog.sample";
const int count = 10;
var uri = Environment.GetEnvironmentVariable("ACTIVEMQ_URI") ?? "tcp://localhost:61616";
var user = Environment.GetEnvironmentVariable("ACTIVEMQ_USER");
var password = Environment.GetEnvironmentVariable("ACTIVEMQ_PASSWORD");

SelfLog.Enable(Console.Error);

var runId = Guid.NewGuid().ToString("N");
using (var logger = new LoggerConfiguration()
           .WriteTo.ActiveMQ(uri, queue, user, password)
           .CreateLogger())
{
    for (var i = 1; i <= count; i++)
        logger.Information("Sample event {Number} from run {RunId}", i, runId);
}

using var connection = new Apache.NMS.ActiveMQ.ConnectionFactory(uri).CreateConnection(user, password);
connection.Start();
using var session = connection.CreateSession(AcknowledgementMode.AutoAcknowledge);
using var consumer = session.CreateConsumer(SessionUtil.GetDestination(session, queue));

var received = 0;
while (received < count && consumer.Receive(TimeSpan.FromSeconds(5)) is ITextMessage message)
{
    if (!message.Text.Contains(runId))
        continue;
    received++;
    Console.WriteLine($"[{message.Properties.GetString("Level")}] {message.Text}");
}

Console.WriteLine($"Received {received} of {count}.");
return received == count ? 0 : 1;
