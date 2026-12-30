using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Apache.NMS;
using Apache.NMS.Util;
using NSubstitute;

namespace Serilog.Sinks.ActiveMQ.Tests;

/// <summary>In-memory NMS broker. Messages become visible only after a commit.</summary>
internal sealed class FakeBroker
{
    private readonly List<ITextMessage> _pending = new();

    public FakeBroker()
    {
        Factory.CreateConnectionAsync().Returns(_ => Task.FromResult(Connect()));
        Factory.CreateConnectionAsync(Arg.Any<string>(), Arg.Any<string>()).Returns(_ => Task.FromResult(Connect()));
    }

    public IConnectionFactory Factory { get; } = Substitute.For<IConnectionFactory>();
    public List<IConnection> Connections { get; } = new();
    public List<ITextMessage> Committed { get; } = new();
    public IMessageProducer? Producer { get; private set; }
    public ISession? Session { get; private set; }
    public int FailNextSends { get; set; }
    public int FailNextCommits { get; set; }
    public Func<string, bool> Refuses { get; set; } = _ => false;

    private IConnection Connect()
    {
        var connection = Substitute.For<IConnection>();
        // Like a real broker: only closing the connection rolls back what was not committed.
        connection.When(c => c.Dispose()).Do(_ => _pending.Clear());
        var session = Substitute.For<ISession>();
        var producer = Substitute.For<IMessageProducer>();

        connection.CreateSessionAsync(AcknowledgementMode.Transactional).Returns(Task.FromResult(session));
        session.CreateProducerAsync(Arg.Any<IDestination>()).Returns(Task.FromResult(producer));
        session.CreateTextMessageAsync(Arg.Any<string>()).Returns(call =>
        {
            var message = Substitute.For<ITextMessage>();
            message.Text = call.Arg<string>();
            message.Properties.Returns(new PrimitiveMap());
            return Task.FromResult(message);
        });
        producer.SendAsync(Arg.Any<IMessage>()).Returns(call =>
        {
            if (FailNextSends > 0)
            {
                FailNextSends--;
                return Task.FromException(new NMSException("send failed"));
            }

            if (Refuses(((ITextMessage)call.Arg<IMessage>()).Text))
                return Task.FromException(new NMSException("refused"));

            _pending.Add((ITextMessage)call.Arg<IMessage>());
            return Task.CompletedTask;
        });
        session.CommitAsync().Returns(_ =>
        {
            if (FailNextCommits > 0)
            {
                FailNextCommits--;
                return Task.FromException(new NMSException("commit failed"));
            }

            Committed.AddRange(_pending);
            _pending.Clear();
            return Task.CompletedTask;
        });

        Connections.Add(connection);
        Session = session;
        Producer = producer;
        return connection;
    }
}
