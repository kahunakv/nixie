
namespace Nixie;

/// <summary>
/// Decides where and when an actor turn runs.
///
/// A turn starts when a message reaches an idle actor. The sender that wakes the actor gives the actor's
/// runner to <see cref="Schedule"/>. The dispatcher must then call <see cref="IThreadPoolWorkItem.Execute"/>
/// on that work item exactly once. The runner delivers messages until its mailbox is empty, and it does not
/// ask for a new turn while a turn is in progress.
///
/// The default, <see cref="ThreadPoolActorDispatcher"/>, queues each turn to the .NET thread pool. A
/// <see cref="SimulationDispatcher"/> keeps the turns in a queue and runs one only when the host asks.
/// </summary>
public interface IActorDispatcher
{
    /// <summary>
    /// When <c>true</c>, a runner delivers one message per turn and then asks for a new turn for the rest of
    /// its mailbox. An aggregate actor receives one batch per turn. A host that runs turns one at a time can
    /// then interleave the messages of different actors one by one. When <c>false</c> (the default), a turn
    /// delivers messages until the mailbox is empty.
    /// </summary>
    bool OneMessagePerTurn => false;

    /// <summary>
    /// Schedules one actor turn. The dispatcher calls <see cref="IThreadPoolWorkItem.Execute"/> on
    /// <paramref name="workItem"/> exactly once, at a time that it chooses. This method must not run the
    /// turn on the caller's stack, because the caller is the sender of a message.
    /// </summary>
    /// <param name="workItem">The runner of the actor that has messages to deliver.</param>
    void Schedule(IThreadPoolWorkItem workItem);
}
