
namespace Nixie.Tests.Actors;

/// <summary>
/// Writes "name:message" to a shared log for each message. The tests that use it pump a
/// <see cref="SimulationDispatcher"/> on one thread, so the log needs no lock.
/// </summary>
public sealed class SimRecorderActor : IActor<string>
{
    private readonly IActorContext<SimRecorderActor, string> context;

    private readonly List<string> log;

    public SimRecorderActor(IActorContext<SimRecorderActor, string> context, List<string> log)
    {
        this.context = context;
        this.log = log;
    }

    public Task Receive(string message)
    {
        log.Add(context.Self.Runner.Name + ":" + message);
        return Task.CompletedTask;
    }
}

/// <summary>
/// Counts its messages.
/// </summary>
public sealed class SimCounterActor : IActor<string>
{
    private int count;

    public SimCounterActor(IActorContext<SimCounterActor, string> context)
    {
    }

    public int Count => Volatile.Read(ref count);

    public Task Receive(string message)
    {
        Interlocked.Increment(ref count);
        return Task.CompletedTask;
    }
}

/// <summary>
/// Writes its own name to a shared log when it shuts down.
/// </summary>
public sealed class SimShutdownRecorderActor : IActor<string>
{
    public SimShutdownRecorderActor(IActorContext<SimShutdownRecorderActor, string> context, List<string> log)
    {
        string name = context.Self.Runner.Name;
        context.OnPostShutdown += () => log.Add(name);
    }

    public Task Receive(string message) => Task.CompletedTask;
}

/// <summary>
/// Waits on a gate for each message, so the test controls when a message is done.
/// </summary>
public sealed class SimGatedActor : IActor<string>
{
    private readonly TaskCompletionSource gate;

    public SimGatedActor(IActorContext<SimGatedActor, string> context, TaskCompletionSource gate)
    {
        this.gate = gate;
    }

    public Task Receive(string message) => gate.Task;
}

/// <summary>
/// Replies with the message and "!", and writes the thread of each turn to a shared list.
/// </summary>
public sealed class SimEchoActor : IActor<string, string>
{
    private readonly List<int> threads;

    public SimEchoActor(IActorContext<SimEchoActor, string, string> context, List<int> threads)
    {
        this.threads = threads;
    }

    public Task<string?> Receive(string message)
    {
        threads.Add(Environment.CurrentManagedThreadId);
        return Task.FromResult<string?>(message + "!");
    }
}

/// <summary>
/// Asks an echo actor and awaits the reply inside its own turn, then replies with that reply and "?".
/// It writes the thread before and after the await to a shared list.
/// </summary>
public sealed class SimRelayActor : IActor<string, string>
{
    private readonly IActorRef<SimEchoActor, string, string> echo;

    private readonly List<int> threads;

    public SimRelayActor(IActorContext<SimRelayActor, string, string> context, IActorRef<SimEchoActor, string, string> echo, List<int> threads)
    {
        this.echo = echo;
        this.threads = threads;
    }

    public async Task<string?> Receive(string message)
    {
        threads.Add(Environment.CurrentManagedThreadId);

        string? reply = await echo.Ask(message);

        threads.Add(Environment.CurrentManagedThreadId);

        return reply + "?";
    }
}

/// <summary>
/// Writes each message that it receives to a shared list and replies with the message.
/// </summary>
public sealed class SimSilentReplyActor : IActor<string, string>
{
    private readonly List<string> received;

    public SimSilentReplyActor(IActorContext<SimSilentReplyActor, string, string> context, List<string> received)
    {
        this.received = received;
    }

    public Task<string?> Receive(string message)
    {
        received.Add(message);
        return Task.FromResult<string?>(message);
    }
}

/// <summary>
/// An aggregate actor that sends "b" to itself when a batch contains "a", and writes the size of each batch
/// to a shared list.
/// </summary>
public sealed class SimSelfSendingAggregateActor : IActorAggregate<string>
{
    private readonly IActorAggregateContext<SimSelfSendingAggregateActor, string> context;

    private readonly List<int> batches;

    public SimSelfSendingAggregateActor(IActorAggregateContext<SimSelfSendingAggregateActor, string> context, List<int> batches)
    {
        this.context = context;
        this.batches = batches;
    }

    public Task Receive(List<string> messages)
    {
        batches.Add(messages.Count);

        if (messages.Contains("a"))
            context.Self.Send("b");

        return Task.CompletedTask;
    }
}
