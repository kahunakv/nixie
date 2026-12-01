using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Nixie.Routers;
using Nixie.Tests.Actors;
using Nixie.Utils;

namespace Nixie.Tests;

/// <summary>
/// Deterministic simulation support: an injectable clock, a dispatcher that the host pumps, and values that
/// come from a seed.
/// </summary>
[Collection("Nixie")]
public sealed class TestDeterministicSimulation
{
    // ---- Injectable clock -------------------------------------------------------------------------------

    [Fact]
    public async Task TestPeriodicTimerFiresOnlyWhenFakeClockAdvances()
    {
        FakeTimeProvider clock = new();
        SimulationDispatcher dispatcher = new();

        using ActorSystem asx = new(null, null, new ActorSystemOptions { TimeProvider = clock, Dispatcher = dispatcher });

        IActorRef<SimCounterActor, string> actor = asx.Spawn<SimCounterActor, string>("counter");
        SimCounterActor counter = (SimCounterActor)actor.Runner.Actor!;

        asx.StartPeriodicTimer(actor, "tick", "tick", TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50));

        // Six periods pass on the process clock. A timer on that clock would have fired by now.
        await Task.Delay(300);
        dispatcher.RunUntilIdle();

        Assert.Equal(0, counter.Count);
        Assert.Equal(0, dispatcher.PendingCount);

        clock.Advance(TimeSpan.FromMilliseconds(50));
        dispatcher.RunUntilIdle();

        Assert.Equal(1, counter.Count);

        clock.Advance(TimeSpan.FromMilliseconds(100));
        dispatcher.RunUntilIdle();

        Assert.Equal(3, counter.Count);

        asx.StopPeriodicTimer(actor, "tick");

        clock.Advance(TimeSpan.FromSeconds(1));
        dispatcher.RunUntilIdle();

        Assert.Equal(3, counter.Count);
    }

    [Fact]
    public async Task TestAskTimeoutExpiresOnFakeClock()
    {
        FakeTimeProvider clock = new();
        SimulationDispatcher dispatcher = new();
        List<string> received = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { TimeProvider = clock, Dispatcher = dispatcher });

        IActorRef<SimSilentReplyActor, string, string> actor = asx.Spawn<SimSilentReplyActor, string, string>("silent", received);

        // The test does not pump the dispatcher, so the message stays in the mailbox.
        Task<string?> ask = actor.Ask("ping", TimeSpan.FromMilliseconds(100));

        // The timeout passes on the process clock, but not on the fake clock.
        await Task.Delay(400);

        Assert.False(ask.IsCompleted);

        clock.Advance(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAsync<AskTimeoutException>(() => ask.WaitAsync(TimeSpan.FromSeconds(5)));

        // The turn runs now and skips the message, because its caller stopped waiting.
        dispatcher.RunUntilIdle();

        Assert.Empty(received);
    }

    [Fact]
    public async Task TestGracefulShutdownDeadlineUsesFakeClock()
    {
        FakeTimeProvider clock = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // The thread pool runs the turns. Only the clock is fake.
        using ActorSystem asx = new(null, null, new ActorSystemOptions { TimeProvider = clock });

        IActorRef<SimGatedActor, string> actor = asx.Spawn<SimGatedActor, string>("gated", gate);

        actor.Send("in-flight");
        actor.Send("queued");

        // The first message is in the handler, which waits on the gate. The second one stays queued.
        await WaitUntil(() => actor.Runner.MessageCount == 1);

        Task<bool> shutdown = asx.GracefulShutdown(actor, TimeSpan.FromMilliseconds(100));

        await Task.Delay(400);

        Assert.False(shutdown.IsCompleted);

        clock.Advance(TimeSpan.FromMilliseconds(100));

        bool drainedInTime = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(drainedInTime);
        Assert.True(actor.Runner.IsShutdown);

        gate.SetResult();
    }

    [Fact]
    public void TestScheduleOnceWithZeroDelayUnderFakeClock()
    {
        FakeTimeProvider clock = new();
        SimulationDispatcher dispatcher = new();
        ErrorLog errors = new();

        using ActorSystem asx = new(null, errors, new ActorSystemOptions { TimeProvider = clock, Dispatcher = dispatcher });

        IActorRef<SimCounterActor, string> actor = asx.Spawn<SimCounterActor, string>("zero");
        SimCounterActor counter = (SimCounterActor)actor.Runner.Actor!;

        // A fake clock can run the callback of a timer that is due now inside CreateTimer, before the
        // scheduler stores the timer. The timer must fire once and must not log an error.
        asx.ScheduleOnce(actor, "now", TimeSpan.Zero);

        clock.Advance(TimeSpan.FromMilliseconds(1));
        dispatcher.RunUntilIdle();

        Assert.Equal(1, counter.Count);

        // A stopped once-timer never fires.
        asx.ScheduleOnce(actor, "later", TimeSpan.FromMilliseconds(10));
        asx.StopAllTimers(actor);

        clock.Advance(TimeSpan.FromSeconds(1));
        dispatcher.RunUntilIdle();

        Assert.Equal(1, counter.Count);
        Assert.Empty(errors.Errors);
    }

    [Fact]
    public void TestDefaultOptionsUseSystemClockAndThreadPool()
    {
        using ActorSystem asx = new();

        Assert.Same(TimeProvider.System, asx.TimeProvider);
        Assert.Same(ThreadPoolActorDispatcher.Instance, asx.Dispatcher);
        Assert.Null(asx.Seed);
        Assert.True(Guid.TryParse(asx.Nobody.Runner.Name, out _));
    }

    // ---- Dispatcher -------------------------------------------------------------------------------------

    [Fact]
    public async Task TestNoTurnRunsUntilPumped()
    {
        SimulationDispatcher dispatcher = new();
        List<string> log = [];
        List<int> threads = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher });

        IActorRef<SimRecorderActor, string> recorder = asx.Spawn<SimRecorderActor, string>("rec", log);
        IActorRef<SimEchoActor, string, string> echo = asx.Spawn<SimEchoActor, string, string>("echo", threads);

        recorder.Send("a");
        recorder.Send("b");
        recorder.Send("c");

        Task<string?> reply = echo.Ask("hi");

        // The thread pool would have run both turns by now.
        await Task.Delay(200);

        Assert.Empty(log);
        Assert.Empty(threads);
        Assert.False(reply.IsCompleted);

        // One turn for each actor, because a runner asks for a turn only when it wakes up.
        Assert.Equal(2, dispatcher.PendingCount);

        // Without the one-message mode, one turn delivers the whole mailbox.
        Assert.True(dispatcher.RunNext());
        Assert.Equal(["rec:a", "rec:b", "rec:c"], log);
        Assert.False(reply.IsCompleted);

        Assert.True(dispatcher.RunNext());
        Assert.True(reply.IsCompletedSuccessfully);
        Assert.Equal("hi!", await reply);

        Assert.False(dispatcher.RunNext());
        Assert.Equal(2, dispatcher.Steps);
    }

    [Fact]
    public void TestOneMessagePerTurnInterleavesActors()
    {
        SimulationDispatcher dispatcher = new(oneMessagePerTurn: true);
        List<string> log = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher });

        IActorRef<SimRecorderActor, string> first = asx.Spawn<SimRecorderActor, string>("x", log);
        IActorRef<SimRecorderActor, string> second = asx.Spawn<SimRecorderActor, string>("y", log);

        for (int i = 0; i < 3; i++)
        {
            first.Send("m" + i);
            second.Send("m" + i);
        }

        Assert.True(dispatcher.RunNext());
        Assert.Equal(["x:m0"], log);

        // Arrival order without a seed: each turn delivers one message and puts the actor at the end of the queue.
        Assert.Equal(5, dispatcher.RunUntilIdle());
        Assert.Equal(["x:m0", "y:m0", "x:m1", "y:m1", "x:m2", "y:m2"], log);
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 2)]
    public void TestOneMessagePerTurnGivesOneBatchPerTurnToAggregateActor(bool oneMessagePerTurn, int expectedTurns)
    {
        SimulationDispatcher dispatcher = new(oneMessagePerTurn: oneMessagePerTurn);
        List<int> batches = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher });

        IActorRefAggregate<SimSelfSendingAggregateActor, string> actor = asx.SpawnAggregate<SimSelfSendingAggregateActor, string>("agg", batches);

        actor.Send("a");
        actor.Send("x");

        // The first batch is [a, x]. The handler sends "b" while the batch is in progress. In the one-message
        // mode, "b" waits for a new turn. In the default mode, the same turn delivers it.
        Assert.Equal(expectedTurns, dispatcher.RunUntilIdle());
        Assert.Equal([2, 1], batches);
    }

    [Fact]
    public void TestSameSeedDeliversMessagesInSameOrder()
    {
        List<string> first = RunSeeded(42);
        List<string> second = RunSeeded(42);

        Assert.Equal(20, first.Count);
        Assert.Equal(first, second);

        // The order of the messages for one actor does not change.
        foreach (IGrouping<string, string> perActor in first.GroupBy(entry => entry.Split(':')[0]))
            Assert.Equal(["m0", "m1", "m2", "m3", "m4"], perActor.Select(entry => entry.Split(':')[1]));

        // The seed controls the interleaving: other seeds give other orders.
        int distinctOrders = Enumerable.Range(1, 6)
            .Select(seed => string.Join(",", RunSeeded(seed)))
            .Distinct()
            .Count();

        Assert.True(distinctOrders > 1);
    }

    [Fact]
    public async Task TestAwaitInsideActorContinuesOnDispatcher()
    {
        SimulationDispatcher dispatcher = new();
        List<int> threads = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher });

        IActorRef<SimEchoActor, string, string> echo = asx.Spawn<SimEchoActor, string, string>("echo", threads);
        IActorRef<SimRelayActor, string, string> relay = asx.Spawn<SimRelayActor, string, string>("relay", echo, threads);

        Task<string?> reply = relay.Ask("x");

        int pumpThread = Environment.CurrentManagedThreadId;
        int steps = dispatcher.RunUntilIdle();

        // The relay turn, the echo turn, and the continuation of the relay after its await.
        Assert.Equal(3, steps);
        Assert.True(reply.IsCompletedSuccessfully);
        Assert.Equal("x!?", await reply);

        Assert.Equal(3, threads.Count);
        Assert.All(threads, thread => Assert.Equal(pumpThread, thread));
    }

    [Fact]
    public async Task TestWaitPumpsSimulationDispatcher()
    {
        SimulationDispatcher dispatcher = new();
        List<string> log = [];

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher });

        IActorRef<SimRecorderActor, string> recorder = asx.Spawn<SimRecorderActor, string>("rec", log);

        recorder.Send("a");
        recorder.Send("b");

        await asx.Wait();

        Assert.Equal(["rec:a", "rec:b"], log);
        Assert.Equal(0, dispatcher.PendingCount);
    }

    // ---- Deterministic values ---------------------------------------------------------------------------

    [Fact]
    public void TestSameSeedGivesSameNamesToUnnamedActors()
    {
        List<string> first = SpawnNames(seed: 7);
        List<string> second = SpawnNames(seed: 7);

        Assert.Equal(first, second);

        // The nobody actor, one unnamed actor, the router and its three routees.
        Assert.Equal(["$1", "$2", "$3", "$4", "$5", "$6"], first);

        // Without a seed, the names are random GUIDs.
        List<string> random = SpawnNames(seed: null);

        Assert.All(random, name => Assert.True(Guid.TryParse(name, out _)));
        Assert.NotEqual(random, SpawnNames(seed: null));
    }

    [Fact]
    public void TestSeededBalancingRouterPicksSameRoutees()
    {
        List<string> first = RunBalancing(seed: 3);
        List<string> second = RunBalancing(seed: 3);

        Assert.Equal(6, first.Count);
        Assert.Equal(first, second);

        // The seed controls the random start position of the router.
        int distinct = Enumerable.Range(1, 8)
            .Select(seed => string.Join(",", RunBalancing(seed)))
            .Distinct()
            .Count();

        Assert.True(distinct > 1);
    }

    [Fact]
    public void TestCreateRandomIsSeeded()
    {
        using ActorSystem first = new(null, null, new ActorSystemOptions { Seed = 11 });
        using ActorSystem second = new(null, null, new ActorSystemOptions { Seed = 11 });

        int[] a = [first.CreateRandom().Next(), first.CreateRandom().Next()];
        int[] b = [second.CreateRandom().Next(), second.CreateRandom().Next()];

        Assert.Equal(a, b);
        Assert.NotEqual(a[0], a[1]);
    }

    [Fact]
    public void TestShutdownHooksRunInStableOrder()
    {
        List<string> log = [];

        ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = new SimulationDispatcher() });

        asx.Spawn<SimShutdownRecorderActor, string>("charlie", log);
        asx.Spawn<SimShutdownRecorderActor, string>("alpha", log);
        asx.Spawn<SimShutdownRecorderActor, string>("bravo", log);

        asx.Dispose();

        Assert.Equal(["alpha", "bravo", "charlie"], log);
    }

    [Fact]
    public void TestStringHashIsStable()
    {
        // 32-bit FNV-1a of the UTF-16 code units, low byte first, with the sign bit cleared. The values
        // were computed outside .NET, so they do not depend on the per-process string hash.
        Assert.Equal(1128627959, Hash.Get("hello"));
        Assert.Equal(471627096, Hash.Get("ñ€"));
        Assert.Equal(Hash.Get("hello"), Hash.Get((object)"hello"));

        // Math.Abs throws for int.MinValue. A hash must not.
        Assert.Equal(int.MaxValue, Hash.Get(int.MinValue));
    }

    // ---- Helpers ----------------------------------------------------------------------------------------

    private static List<string> RunSeeded(int seed)
    {
        List<string> log = [];
        SimulationDispatcher dispatcher = new(seed, oneMessagePerTurn: true);

        using ActorSystem asx = new(null, null, new ActorSystemOptions
        {
            TimeProvider = new FakeTimeProvider(),
            Dispatcher = dispatcher,
            Seed = seed
        });

        List<IActorRef<SimRecorderActor, string>> actors = [];

        for (int i = 0; i < 4; i++)
            actors.Add(asx.Spawn<SimRecorderActor, string>(null, log));

        for (int m = 0; m < 5; m++)
        {
            foreach (IActorRef<SimRecorderActor, string> actor in actors)
                actor.Send("m" + m);
        }

        dispatcher.RunUntilIdle();

        return log;
    }

    private static List<string> SpawnNames(int? seed)
    {
        using ActorSystem asx = new(null, null, new ActorSystemOptions { Seed = seed, Dispatcher = new SimulationDispatcher() });

        List<string> names = [asx.Nobody.Runner.Name];

        names.Add(asx.Spawn<SimCounterActor, string>().Runner.Name);

        IActorRef<RoundRobinActor<SimCounterActor, string>, string> router = asx.CreateRoundRobinRouter<SimCounterActor, string>(3);

        names.Add(router.Runner.Name);

        foreach (IActorRef<SimCounterActor, string> routee in ((RoundRobinActor<SimCounterActor, string>)router.Runner.Actor!).Instances)
            names.Add(routee.Runner.Name);

        return names;
    }

    private static List<string> RunBalancing(int seed)
    {
        List<string> log = [];
        SimulationDispatcher dispatcher = new(seed);

        using ActorSystem asx = new(null, null, new ActorSystemOptions { Dispatcher = dispatcher, Seed = seed });

        List<IActorRef<SimRecorderActor, string>> routees = [];

        for (int i = 0; i < 3; i++)
            routees.Add(asx.Spawn<SimRecorderActor, string>(null, log));

        IActorRef<BalancingActor<SimRecorderActor, string>, string> router = asx.CreateBalancingRouter(routees);

        for (int i = 0; i < 6; i++)
            router.Send("m" + i);

        dispatcher.RunUntilIdle();

        log.Sort(StringComparer.Ordinal);

        return log;
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        for (int i = 0; i < 500 && !condition(); i++)
            await Task.Delay(10);

        Assert.True(condition());
    }

    private sealed class ErrorLog : ILogger
    {
        public ConcurrentQueue<string> Errors { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Error)
                Errors.Enqueue(formatter(state, exception));
        }
    }
}
