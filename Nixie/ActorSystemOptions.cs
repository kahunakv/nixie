
namespace Nixie;

/// <summary>
/// Options for an <see cref="ActorSystem"/>. Every option is opt-in: an unset option keeps the behaviour of
/// an actor system that was built without options.
///
/// A deterministic simulation host sets all three options. It gives a fake <see cref="TimeProvider"/>, a
/// <see cref="SimulationDispatcher"/> and a <see cref="Seed"/>, so that timers fire only when the host moves
/// the clock, actor turns run only when the host pumps them, and the values that otherwise change from one
/// run to the next come from the seed.
/// </summary>
public sealed class ActorSystemOptions
{
    /// <summary>
    /// The clock for actor time. The actor system uses it for scheduler timers, for the timeouts of
    /// <c>Ask</c> and for the deadline of a graceful shutdown. <c>null</c> (the default) means
    /// <see cref="System.TimeProvider.System"/>.
    /// </summary>
    public TimeProvider? TimeProvider { get; init; }

    /// <summary>
    /// The dispatcher that runs actor turns. <c>null</c> (the default) means
    /// <see cref="ThreadPoolActorDispatcher"/>, which queues each turn to the .NET thread pool.
    /// </summary>
    public IActorDispatcher? Dispatcher { get; init; }

    /// <summary>
    /// The seed for the values that otherwise change from one run to the next. <c>null</c> (the default)
    /// keeps those values random. When it has a value:
    /// <list type="bullet">
    /// <item>An actor spawned without a name gets the name <c>$1</c>, <c>$2</c> and so on, from a counter
    /// for this actor system, in place of a random GUID.</item>
    /// <item><see cref="ActorSystem.CreateRandom"/> returns generators seeded from this value, in the order
    /// of the calls. The balancing router uses it for its random start position.</item>
    /// </list>
    /// </summary>
    public int? Seed { get; init; }
}
