
namespace Nixie;

/// <summary>
/// A dispatcher for deterministic simulation. It keeps actor turns in a queue and runs one only when the
/// host calls <see cref="RunNext"/> or <see cref="RunUntilIdle"/>. No actor turn runs on another thread.
///
/// <para>
/// <b>Order.</b> Without a seed, the dispatcher runs work items in the order that they arrive. With a seed,
/// each step picks one of the queued work items with a <see cref="Random"/> built from that seed. The order of
/// the messages for one actor does not change, because a runner has at most one turn in the queue. Two runs
/// that start from the same state and do the same calls with the same seed run the work items in the same
/// order.
/// </para>
///
/// <para>
/// <b>Continuations.</b> The dispatcher is also a <see cref="SynchronizationContext"/>. While a work item runs,
/// <see cref="SynchronizationContext.Current"/> is this dispatcher. An <c>await</c> in actor code therefore
/// puts its continuation in the same queue. This includes an actor that awaits an <c>Ask</c> to another actor.
/// A reply promise completes inside the turn of the actor that replies, so a host can read the task of an
/// <c>Ask</c> right after it pumps the dispatcher. Code that awaits with <c>ConfigureAwait(false)</c>, code
/// that calls <c>Task.Run</c>, and code on a thread without this context still continue on the thread pool.
/// A host that awaits in its own code can call
/// <see cref="SynchronizationContext.SetSynchronizationContext"/> with this dispatcher to bring its
/// continuations into the queue.
/// </para>
///
/// <para>
/// <b>Threads.</b> Any thread can schedule or post work. Call <see cref="RunNext"/> and
/// <see cref="RunUntilIdle"/> from one thread at a time. A work item runs on the thread that pumps it, with
/// the execution context of that thread.
/// </para>
/// </summary>
public sealed class SimulationDispatcher : SynchronizationContext, IActorDispatcher
{
    private readonly object sync = new();

    // Arrival order, used when there is no seed.
    private readonly Queue<WorkItem> fifo = new();

    // Used when there is a seed: a step picks a random index and fills the hole with the last item.
    private readonly List<WorkItem> pool = [];

    private readonly Random? random;

    private long steps;

    /// <summary>
    /// Creates a simulation dispatcher.
    /// </summary>
    /// <param name="seed">
    /// The seed for the order of the work items. <c>null</c> runs the work items in the order that they arrive.
    /// </param>
    /// <param name="oneMessagePerTurn">
    /// When <c>true</c>, a runner delivers one message (one batch for an aggregate actor) per turn. See
    /// <see cref="IActorDispatcher.OneMessagePerTurn"/>.
    /// </param>
    public SimulationDispatcher(int? seed = null, bool oneMessagePerTurn = false)
    {
        Seed = seed;
        OneMessagePerTurn = oneMessagePerTurn;

        if (seed.HasValue)
            random = new(seed.Value);
    }

    /// <summary>
    /// The seed for the order of the work items, or <c>null</c> for arrival order.
    /// </summary>
    public int? Seed { get; }

    /// <inheritdoc />
    public bool OneMessagePerTurn { get; }

    /// <summary>
    /// The number of work items in the queue: actor turns and posted continuations.
    /// </summary>
    public int PendingCount
    {
        get
        {
            lock (sync)
                return random is null ? fifo.Count : pool.Count;
        }
    }

    /// <summary>
    /// The number of work items that this dispatcher ran.
    /// </summary>
    public long Steps => Interlocked.Read(ref steps);

    /// <inheritdoc />
    public void Schedule(IThreadPoolWorkItem workItem)
    {
        ArgumentNullException.ThrowIfNull(workItem);

        Enqueue(new(workItem, null, null));
    }

    /// <summary>
    /// Puts a continuation in the queue. The continuation runs when the host pumps it.
    /// </summary>
    /// <param name="d"></param>
    /// <param name="state"></param>
    public override void Post(SendOrPostCallback d, object? state)
    {
        ArgumentNullException.ThrowIfNull(d);

        Enqueue(new(null, d, state));
    }

    /// <summary>
    /// Returns this dispatcher. A copy would split the queue.
    /// </summary>
    /// <returns></returns>
    public override SynchronizationContext CreateCopy() => this;

    /// <summary>
    /// Runs one work item from the queue on the calling thread. Returns <c>false</c> when the queue is empty.
    /// An exception from a posted continuation goes to the caller.
    /// </summary>
    /// <returns></returns>
    public bool RunNext()
    {
        WorkItem item;

        lock (sync)
        {
            if (!TryTake(out item))
                return false;
        }

        Interlocked.Increment(ref steps);

        SynchronizationContext? previous = Current;
        SetSynchronizationContext(this);

        try
        {
            item.Run();
        }
        finally
        {
            SetSynchronizationContext(previous);
        }

        return true;
    }

    /// <summary>
    /// Runs work items until the queue is empty or until <paramref name="maxSteps"/> work items ran. A work
    /// item can put more work items in the queue, and this method runs those too. Returns the number of work
    /// items that ran. If the limit stops the run, <see cref="PendingCount"/> is not zero.
    /// </summary>
    /// <param name="maxSteps">The maximum number of work items to run. An actor that sends to itself forever
    /// never makes the queue empty, so this limit stops the run.</param>
    /// <returns></returns>
    public int RunUntilIdle(int maxSteps = int.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxSteps);

        int count = 0;

        while (count < maxSteps && RunNext())
            count++;

        return count;
    }

    private void Enqueue(WorkItem item)
    {
        lock (sync)
        {
            if (random is null)
                fifo.Enqueue(item);
            else
                pool.Add(item);
        }
    }

    private bool TryTake(out WorkItem item)
    {
        if (random is null)
            return fifo.TryDequeue(out item);

        int count = pool.Count;

        if (count == 0)
        {
            item = default;
            return false;
        }

        int index = random.Next(count);
        int last = count - 1;

        item = pool[index];
        pool[index] = pool[last];
        pool.RemoveAt(last);

        return true;
    }

    /// <summary>
    /// One queued unit of work: an actor turn or a posted continuation.
    /// </summary>
    private readonly struct WorkItem
    {
        private readonly IThreadPoolWorkItem? turn;

        private readonly SendOrPostCallback? callback;

        private readonly object? state;

        public WorkItem(IThreadPoolWorkItem? turn, SendOrPostCallback? callback, object? state)
        {
            this.turn = turn;
            this.callback = callback;
            this.state = state;
        }

        public void Run()
        {
            if (turn is not null)
                turn.Execute();
            else
                callback!(state);
        }
    }
}
