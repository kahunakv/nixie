
namespace Nixie;

/// <summary>
/// The default dispatcher. It queues each actor turn to the .NET thread pool with
/// <see cref="ThreadPool.UnsafeQueueUserWorkItem(IThreadPoolWorkItem, bool)"/>, so a turn captures no
/// <see cref="ExecutionContext"/> from the sender that woke the actor.
/// </summary>
public sealed class ThreadPoolActorDispatcher : IActorDispatcher
{
    /// <summary>
    /// The shared instance. An actor system without a dispatcher option uses it.
    /// </summary>
    public static ThreadPoolActorDispatcher Instance { get; } = new();

    private ThreadPoolActorDispatcher()
    {
    }

    /// <inheritdoc />
    public void Schedule(IThreadPoolWorkItem workItem)
    {
        ThreadPool.UnsafeQueueUserWorkItem(workItem, preferLocal: false);
    }
}
