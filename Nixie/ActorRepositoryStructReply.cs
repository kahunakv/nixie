
using System.Diagnostics.CodeAnalysis;
using System.Collections.Concurrent;
using Nixie.Utils;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Nixie;

/// <summary>
/// This class maintains an inventory of created actors of a specific type, as well as references to the runners that contain the mailboxes.
/// </summary>
/// <typeparam name="TActor"></typeparam>
/// <typeparam name="TRequest"></typeparam>
/// <typeparam name="TResponse"></typeparam>
public sealed class ActorRepositoryStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse> : IActorRepositoryRunnable
    where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
{
    private readonly ActorSystem actorSystem;

    private readonly IServiceProvider? serviceProvider;

    private readonly ILogger? logger;

    private readonly ConcurrentDictionary<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse>, ActorRefStruct<TActor, TRequest, TResponse>)>> actors = new();

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="actorSystem"></param>
    /// <param name="serviceProvider"></param>
    /// <param name="logger"></param>
    public ActorRepositoryStruct(ActorSystem actorSystem, IServiceProvider? serviceProvider, ILogger? logger)
    {
        this.actorSystem = actorSystem;
        this.serviceProvider = serviceProvider;
        this.logger = logger;
    }

    /// <summary>
    /// Check if any of the actors have pending messages
    /// </summary>
    /// <returns></returns>
    public bool HasPendingMessages(out string? actorName)
    {
        foreach (KeyValuePair<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>> actor in actors)
        {
            Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)> lazyValue = actor.Value;

            if (lazyValue.IsValueCreated)
            {
                ActorRunnerStruct<TActor, TRequest, TResponse> runner = lazyValue.Value.runner;

                if (!runner.IsShutdown && !lazyValue.Value.runner.IsEmpty)
                {
                    actorName = runner.Name;
                    return true;
                }
            }
        }

        actorName = null;
        return false;
    }

    /// <summary>
    /// Check if any of the actors are processing messages
    /// </summary>
    /// <returns></returns>
    public bool IsProcessing(out string? actorName)
    {
        foreach (KeyValuePair<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>> actor in actors)
        {
            Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)> lazyValue = actor.Value;

            if (lazyValue.IsValueCreated)
            {
                ActorRunnerStruct<TActor, TRequest, TResponse> runner = lazyValue.Value.runner;

                if (!runner.IsShutdown && runner.IsProcessing)
                {
                    actorName = runner.Name;
                    return true;
                }
            }
        }

        actorName = null;
        return false;
    }

    /// <summary>
    /// Reports both kinds of activity in one scan, so a waiting caller does not enumerate the repository
    /// twice per round. Pending messages take precedence over a running handler, which is the order the
    /// two separate checks produced. Both names are null when the repository is idle.
    /// </summary>
    /// <param name="pendingActorName"></param>
    /// <param name="processingActorName"></param>
    /// <returns></returns>
    public bool HasActivity(out string? pendingActorName, out string? processingActorName)
    {
        string? firstProcessingName = null;

        foreach (KeyValuePair<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>> actor in actors)
        {
            Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)> lazyValue = actor.Value;

            if (!lazyValue.IsValueCreated)
                continue;

            ActorRunnerStruct<TActor, TRequest, TResponse> runner = lazyValue.Value.runner;

            if (runner.IsShutdown)
                continue;

            if (!runner.IsEmpty)
            {
                pendingActorName = runner.Name;
                processingActorName = null;
                return true;
            }

            if (firstProcessingName is null && runner.IsProcessing)
                firstProcessingName = runner.Name;
        }

        pendingActorName = null;
        processingActorName = firstProcessingName;
        return firstProcessingName is not null;
    }

    /// <summary>
    /// Creates a new actor and returns a reference to it
    /// </summary>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    /// <exception cref="NixieException"></exception>
    public IActorRefStruct<TActor, TRequest, TResponse> Spawn(string? name = null, params object[]? args)
        => SpawnWithOptions(name, null, args);

    public IActorRefStruct<TActor, TRequest, TResponse> SpawnWithOptions(string? name, ActorRunnerOptions? options, params object[]? args)
    {
        if (!string.IsNullOrEmpty(name))
            name = name.ToLowerInvariant();
        else
            name = actorSystem.NextActorName();

        int? maxInboxSize = options?.MaxInboxSize;
        Func<TRequest, bool>? isControlMessage = ResolveControlPredicate(options);

        Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)> created = new(() => CreateInternal(name, maxInboxSize, isControlMessage, args));
        Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)> actor = actors.GetOrAdd(name, created);

        // Identity check instead of a separate ContainsKey: two concurrent spawns of the same name
        // race deterministically — exactly one wins and the loser throws, instead of silently
        // receiving an actor built with the winner's constructor args.
        if (!ReferenceEquals(actor, created))
            throw new NixieException("Actor already exists");

        try
        {
            return actor.Value.actorRef;
        }
        catch
        {
            // A throwing actor constructor must not poison the name: Lazy caches the exception, so
            // the entry would otherwise reject every re-spawn and rethrow on every Get forever.
            actors.TryRemove(name, out _);
            throw;
        }
    }

    /// <summary>
    /// Resolves the control-message classifier to a typed predicate. A typed <see cref="ActorRunnerOptions{TRequest}"/>
    /// is used directly (no boxing); a legacy <see cref="ActorRunnerOptions.IsControlMessage"/> is adapted, which
    /// boxes the struct request per call — the reason the typed option exists.
    /// </summary>
    private static Func<TRequest, bool>? ResolveControlPredicate(ActorRunnerOptions? options)
    {
        if (options is ActorRunnerOptions<TRequest> typed && typed.IsControlMessage is not null)
            return typed.IsControlMessage;

        Func<object, bool>? untyped = options?.IsControlMessage;

        if (untyped is not null)
            return request => untyped(request);

        return null;
    }

    private (ActorRunnerStruct<TActor, TRequest, TResponse>, ActorRefStruct<TActor, TRequest, TResponse>) CreateInternal(string name, int? maxInboxSize, Func<TRequest, bool>? isControlMessage, params object[]? args)
    {
        ActorRunnerStruct<TActor, TRequest, TResponse> runner = new(actorSystem, logger, name, maxInboxSize, isControlMessage);

        ActorRefStruct<TActor, TRequest, TResponse> actorRef = new(runner);

        ActorContextStruct<TActor, TRequest, TResponse> actorContext = new(actorSystem, logger, actorRef);

        TActor? actor;

        if (args is not null && args.Length > 0)
        {
            object[] arguments = new object[args.Length + 1];

            arguments[0] = actorContext;

            for (int i = 0; i < args.Length; i++)
                arguments[i + 1] = args[i];

            if (serviceProvider is not null)
                actor = (TActor?)ActivatorUtilities.CreateInstance(serviceProvider, typeof(TActor), arguments);
            else
                actor = (TActor?)Activator.CreateInstance(typeof(TActor), arguments);
        }
        else
        {
            if (serviceProvider is not null)
                actor = (TActor?)ActivatorUtilities.CreateInstance(serviceProvider, typeof(TActor), actorContext);
            else
                actor = (TActor?)Activator.CreateInstance(typeof(TActor), actorContext);
        }

        if (actor is null)
            throw new NixieException("Invalid actor");

        runner.ActorContext = actorContext;
        runner.Actor = actor;

        return (runner, actorRef);
    }

    /// <summary>
    /// Returns a reference to an existing actor
    /// </summary>
    /// <param name="name"></param>
    /// <returns></returns>
    public IActorRefStruct<TActor, TRequest, TResponse>? Get(string name)
    {
        name = name.ToLowerInvariant();

        if (actors.TryGetValue(name, out Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>? actor))
            return actor.Value.actorRef;

        return null;
    }

    /// <summary>
    /// Shutdowns an actor by its name
    /// </summary>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool Shutdown(string name)
    {
        name = name.ToLowerInvariant();

        if (actors.TryGetValue(name, out Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>? actor))
        {
            bool wasShutdown = actor.Value.runner.Shutdown();

            // Removed even when another path already shut the runner down, so a dead actor can't
            // stay resolvable via Get or block re-spawning its name.
            actorSystem.StopAllTimers(actor.Value.actorRef);
            actors.TryRemove(name, out _);
            return wasShutdown;
        }

        return true;
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <param name="actorRef"></param>
    /// <returns></returns>
    public bool Shutdown(IActorRefStruct<TActor, TRequest, TResponse> actorRef)
    {
        string name = actorRef.Runner.Name;

        if (actors.TryGetValue(name, out Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>? actor))
        {
            bool wasShutdown = actor.Value.runner.Shutdown();

            // Removed even when another path already shut the runner down, so a dead actor can't
            // stay resolvable via Get or block re-spawning its name.
            actorSystem.StopAllTimers(actor.Value.actorRef);
            actors.TryRemove(name, out _);
            return wasShutdown;
        }

        return true;
    }

    /// <summary>
    /// Tries to shutdown an actor by its name and returns a task whose result confirms shutdown within the specified timespan
    /// </summary>
    /// <param name="actorRef"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdown(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TimeSpan maxWait)
    {
        string name = actorRef.Runner.Name;

        if (actors.TryGetValue(name, out Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>? actor))
        {
            bool success = await actor.Value.runner.GracefulShutdown(maxWait);
            actors.TryRemove(name, out _);
            actorSystem.StopAllTimers(actor.Value.actorRef);
            return success;
        }

        return true;
    }

    public async Task GracefulShutdownAll(TimeSpan maxWait)
    {
        List<Task<bool>> tasks = new(actors.Count);
        List<string> names = new(actors.Count);

        foreach (KeyValuePair<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>> kv in StableOrder.ByName(actors))
        {
            names.Add(kv.Key);
            tasks.Add(kv.Value.Value.runner.GracefulShutdown(maxWait).AsTask());
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);

        // Remove only what this call shut down: Clear() would silently discard (and leave running)
        // actors spawned while the drain was in progress.
        foreach (string name in names)
            actors.TryRemove(name, out _);
    }

    public void ShutdownAll()
    {
        foreach (KeyValuePair<string, Lazy<(ActorRunnerStruct<TActor, TRequest, TResponse> runner, ActorRefStruct<TActor, TRequest, TResponse> actorRef)>> kv in StableOrder.ByName(actors))
        {
            actors.TryRemove(kv.Key, out _);

            if (kv.Value.IsValueCreated)
                kv.Value.Value.runner.Shutdown();
        }
    }
}
