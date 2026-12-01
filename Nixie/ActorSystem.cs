
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Nixie.Actors;
using Nixie.Utils;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;

namespace Nixie;

/// <summary>
/// The actor system encapsulates and encompasses all the actors and their references created. It is possible to have many independent actor systems running.
/// </summary>
public sealed class ActorSystem : IDisposable
{
    private readonly ActorScheduler scheduler;

    private readonly IServiceProvider? serviceProvider;

    private readonly ILogger? logger;

    private readonly ConcurrentDictionary<Type, Lazy<IActorRepositoryRunnable>> repositories = new();

    // The repositories in the order that they were created. Wait, GracefulShutdownAll and Dispose iterate
    // this list, because the iteration order of the dictionary above changes from one process to the next.
    // Lock on the list itself.
    private readonly List<IActorRepositoryRunnable> repositoryOrder = [];

    private readonly TimeProvider timeProvider;

    private readonly IActorDispatcher dispatcher;

    // Null when the dispatcher is the thread pool. A runner then queues its turn to the thread pool directly,
    // with no interface call.
    private readonly IActorDispatcher? customDispatcher;

    // Null without a seed. Lock on the generator itself.
    private readonly Random? seedSource;

    private long actorNameSequence;

    /// <summary>
    /// Returns the reference to the nobody actor. This actor is used when a message is sent to an actor that doesn't exist.
    /// </summary>
    public IActorRef<NobodyActor, object> Nobody { get; }

    /// <summary>
    /// Returns the actor scheduler
    /// </summary>
    public ActorScheduler Scheduler => scheduler;

    /// <summary>
    /// The clock for actor time: scheduler timers, <c>Ask</c> timeouts and graceful shutdown deadlines.
    /// It is <see cref="System.TimeProvider.System"/> unless <see cref="ActorSystemOptions.TimeProvider"/> sets it.
    /// </summary>
    public TimeProvider TimeProvider => timeProvider;

    /// <summary>
    /// The dispatcher that runs actor turns. It is <see cref="ThreadPoolActorDispatcher.Instance"/> unless
    /// <see cref="ActorSystemOptions.Dispatcher"/> sets it.
    /// </summary>
    public IActorDispatcher Dispatcher => dispatcher;

    /// <summary>
    /// The seed from <see cref="ActorSystemOptions.Seed"/>, or <c>null</c>.
    /// </summary>
    public int? Seed { get; }

    /// <summary>
    /// The dispatcher when it is not the thread pool, else <c>null</c>. Runners read it once, when they are created.
    /// </summary>
    internal IActorDispatcher? CustomDispatcher => customDispatcher;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="serviceProvider"></param>
    /// <param name="logger"></param>
    public ActorSystem(IServiceProvider? serviceProvider = null, ILogger? logger = null)
        : this(serviceProvider, logger, null)
    {
    }

    /// <summary>
    /// Creates an actor system with options. Use it to give the actor system a clock, a dispatcher or a seed,
    /// for example to run every actor under virtual time and a seeded scheduler.
    /// </summary>
    /// <param name="serviceProvider"></param>
    /// <param name="logger"></param>
    /// <param name="options">The options. <c>null</c> gives the same actor system as the constructor without options.</param>
    public ActorSystem(IServiceProvider? serviceProvider, ILogger? logger, ActorSystemOptions? options)
    {
        this.serviceProvider = serviceProvider;
        this.logger = logger;

        // These fields must be set before the scheduler and the first runner exist, because both read them
        // when they are created.
        timeProvider = options?.TimeProvider ?? TimeProvider.System;
        dispatcher = options?.Dispatcher ?? ThreadPoolActorDispatcher.Instance;
        customDispatcher = dispatcher is ThreadPoolActorDispatcher ? null : dispatcher;

        Seed = options?.Seed;

        if (Seed.HasValue)
            seedSource = new(Seed.Value);

        this.scheduler = new(this, logger);

        Nobody = Spawn<NobodyActor, object>();
    }

    /// <summary>
    /// Returns the name for an actor that was spawned without one. Without a seed, the name is a random GUID.
    /// With a seed, the name is <c>$</c> and a counter for this actor system, so two runs that spawn the
    /// same actors in the same order give the same names.
    /// </summary>
    /// <returns></returns>
    internal string NextActorName()
    {
        if (seedSource is null)
            return Guid.NewGuid().ToString();

        long sequence = Interlocked.Increment(ref actorNameSequence);

        return "$" + sequence.ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Returns a new random number generator. Without a seed, the generator is not seeded. With a seed, each
    /// generator gets its seed from one generator that <see cref="ActorSystemOptions.Seed"/> seeds, so two
    /// runs that call this method in the same order get the same values. Actors that need random values in a
    /// deterministic simulation can use it. The balancing router uses it.
    /// </summary>
    /// <returns></returns>
    public Random CreateRandom()
    {
        if (seedSource is null)
            return new();

        lock (seedSource)
            return new(seedSource.Next());
    }

    private TRepository TrackRepository<TRepository>(TRepository repository) where TRepository : IActorRepositoryRunnable
    {
        lock (repositoryOrder)
            repositoryOrder.Add(repository);

        return repository;
    }

    /// <summary>
    /// Returns the repositories in the order that they were created.
    /// </summary>
    /// <returns></returns>
    private IActorRepositoryRunnable[] SnapshotRepositories()
    {
        lock (repositoryOrder)
            return repositoryOrder.ToArray();
    }

    /// <summary>
    /// Creates a new request/response actor and returns a typed reference.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRef<TActor, TRequest, TResponse> Spawn<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name = null, params object[]? args)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new request/response actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRef<TActor, TRequest, TResponse> SpawnWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget aggregate actor and returns a typed reference.
    /// Aggreate actors receive a batch of messages and process them in a single execution instead of one by one.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRefAggregate<TActor, TRequest> SpawnAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name = null, params object[]? args)
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        ActorRepositoryAggregate<TActor, TRequest> repository = GetRepositoryAggregate<TActor, TRequest>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget aggregate actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRefAggregate<TActor, TRequest> SpawnAggregateWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        ActorRepositoryAggregate<TActor, TRequest> repository = GetRepositoryAggregate<TActor, TRequest>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget actor and returns a typed reference.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRef<TActor, TRequest> Spawn<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name = null, params object[]? args)
        where TActor : IActor<TRequest> where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRef<TActor, TRequest> SpawnWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActor<TRequest> where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Creates a new request/response actor and returns a typed reference.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRefStruct<TActor, TRequest, TResponse> SpawnStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name = null, params object[]? args)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ActorRepositoryStruct<TActor, TRequest, TResponse> repository = GetRepositoryStruct<TActor, TRequest, TResponse>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new request/response struct actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRefStruct<TActor, TRequest, TResponse> SpawnStructWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ActorRepositoryStruct<TActor, TRequest, TResponse> repository = GetRepositoryStruct<TActor, TRequest, TResponse>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget actor and returns a typed reference to a struct actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRefStruct<TActor, TRequest> SpawnStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name = null, params object[]? args)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new fire-n-forget struct actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRefStruct<TActor, TRequest> SpawnStructWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Creates a new request/response aggregate actor and returns a typed reference.
    /// Aggreate actors receive a batch of messages and process them in a single execution instead of one by one.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="args"></param>
    /// <returns></returns>
    public IActorRefAggregate<TActor, TRequest, TResponse> SpawnAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name = null, params object[]? args)
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepositoryAggregate<TActor, TRequest, TResponse> repository = GetRepositoryAggregate<TActor, TRequest, TResponse>();

        return repository.Spawn(name, args);
    }

    /// <summary>
    /// Creates a new request/response aggregate actor with options (e.g. a bounded inbox) and returns a typed reference.
    /// </summary>
    public IActorRefAggregate<TActor, TRequest, TResponse> SpawnAggregateWithOptions<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string? name, ActorRunnerOptions? options, params object[]? args)
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepositoryAggregate<TActor, TRequest, TResponse> repository = GetRepositoryAggregate<TActor, TRequest, TResponse>();

        return repository.SpawnWithOptions(name, options, args);
    }

    /// <summary>
    /// Returns a request/response actor by its name and null if it doesn't exist.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public IActorRef<TActor, TRequest, TResponse>? Get<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string name)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return repository.Get(name);
    }

    /// <summary>
    /// Returns a fire-n-forget actor by its name and null if it doesn't exist.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public IActorRef<TActor, TRequest>? Get<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name) where TActor : IActor<TRequest>
        where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return repository.Get(name);
    }

    /// <summary>
    /// Returns a fire-n-forget actor by its name and null if it doesn't exist.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public IActorRefStruct<TActor, TRequest>? GetStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name) where TActor : IActorStruct<TRequest>
        where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return repository.Get(name);
    }

    /// <summary>
    /// Shutdowns an actor by its name
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool Shutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string name) where TActor : IActor<TRequest, TResponse>
        where TRequest : class where TResponse : class
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return repository.Shutdown(name);
    }    

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool Shutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return repository.Shutdown(actorRef);
    }

    /// <summary>
    /// Shutdowns an actor by its name
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool Shutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name) where TActor : IActor<TRequest>
        where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return repository.Shutdown(name);
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool Shutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRef<TActor, TRequest> actorRef)
        where TActor : IActor<TRequest> where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return repository.Shutdown(actorRef);
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool ShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ActorRepositoryStruct<TActor, TRequest, TResponse> repository = GetRepositoryStruct<TActor, TRequest, TResponse>();

        return repository.Shutdown(actorRef);
    }

    /// <summary>
    /// Shutdowns an actor by its name
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool ShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name) where TActor : IActorStruct<TRequest>
        where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return repository.Shutdown(name);
    }    

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <returns></returns>
    public bool ShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return repository.Shutdown(actorRef);
    }

    /// <summary>
    /// Tries to shutdown an actor by its name and returns a task whose result confirms shutdown within the specified timespan
    /// </summary>
    /// <param name="name"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name, TimeSpan maxWait) where TActor : IActor<TRequest>
        where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return await repository.GracefulShutdown(name, maxWait);
    }

    /// <summary>
    /// Tries to shutdown an actor by its name and returns a task whose result confirms shutdown within the specified timespan
    /// </summary>
    /// <param name="name"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(string name, TimeSpan maxWait) where TActor : IActor<TRequest, TResponse>
        where TRequest : class where TResponse : class
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return await repository.GracefulShutdown(name, maxWait);
    }
    
    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>    
    /// <param name="name"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TimeSpan maxWait)
        where TActor : IActor<TRequest> where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = GetRepository<TActor, TRequest>();

        return await repository.GracefulShutdown(actorRef, maxWait);
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TimeSpan maxWait)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class
    {
        ActorRepository<TActor, TRequest, TResponse> repository = GetRepository<TActor, TRequest, TResponse>();

        return await repository.GracefulShutdown(actorRef, maxWait);
    }

    /// <summary>
    /// Tries to shutdown an actor by its name and returns a task whose result confirms shutdown within the specified timespan
    /// </summary>
    /// <param name="name"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(string name, TimeSpan maxWait) where TActor : IActorStruct<TRequest>
        where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return await repository.GracefulShutdown(name, maxWait);
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TimeSpan maxWait)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ActorRepositoryStruct<TActor, TRequest, TResponse> repository = GetRepositoryStruct<TActor, TRequest, TResponse>();

        return await repository.GracefulShutdown(actorRef, maxWait);
    }

    /// <summary>
    /// Shutdowns an actor by its reference
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>    
    /// <param name="actorRef"></param>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async Task<bool> GracefulShutdownStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TimeSpan maxWait)
        where TActor : IActorStruct<TRequest> where TRequest : struct 
    {
        ActorRepositoryStruct<TActor, TRequest> repository = GetRepositoryStruct<TActor, TRequest>();

        return await repository.GracefulShutdown(actorRef, maxWait);
    }

    /// <summary>
    /// Returns the repository where the current references to request/response actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <returns></returns>
    public ActorRepository<TActor, TRequest, TResponse> GetRepository<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        // Keyed by the closed repository type, not typeof(TActor): one actor class can be used
        // through several repository shapes (or request types), and a TActor-only key would hand
        // back a repository of the wrong closed type and fail the cast below.
        Type key = typeof(ActorRepository<TActor, TRequest, TResponse>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, (type) => new(CreateRepository<TActor, TRequest, TResponse>));

        return (ActorRepository<TActor, TRequest, TResponse>)repository.Value;
    }

    private ActorRepository<TActor, TRequest, TResponse> CreateRepository<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepository<TActor, TRequest, TResponse> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }

    /// <summary>
    /// Returns the repository where the current references to fire-n-forget actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <returns></returns>
    public ActorRepository<TActor, TRequest> GetRepository<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActor<TRequest> where TRequest : class
    {
        Type key = typeof(ActorRepository<TActor, TRequest>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, CreateRepositoryInternal<TActor, TRequest>);

        return (ActorRepository<TActor, TRequest>)repository.Value;
    }

    private Lazy<IActorRepositoryRunnable> CreateRepositoryInternal<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(Type type)
        where TActor : IActor<TRequest> where TRequest : class
    {
        return new(CreateRepositoryBuilder<TActor, TRequest>);
    }

    private ActorRepository<TActor, TRequest> CreateRepositoryBuilder<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActor<TRequest> where TRequest : class
    {
        ActorRepository<TActor, TRequest> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }
    
    /// <summary>
    /// Returns the repository where the current references to fire-n-forget actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <returns></returns>
    public ActorRepositoryAggregate<TActor, TRequest> GetRepositoryAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        Type key = typeof(ActorRepositoryAggregate<TActor, TRequest>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, CreateRepositoryInternalAggregate<TActor, TRequest>);

        return (ActorRepositoryAggregate<TActor, TRequest>)repository.Value;
    }
    
    private Lazy<IActorRepositoryRunnable> CreateRepositoryInternalAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(Type type)
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        return new(CreateRepositoryBuilderAggreggate<TActor, TRequest>);
    }
    
    private ActorRepositoryAggregate<TActor, TRequest> CreateRepositoryBuilderAggreggate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        ActorRepositoryAggregate<TActor, TRequest> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }

    /// <summary>
    /// Returns the repository where the current references to fire-n-forget actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <returns></returns>
    public ActorRepositoryStruct<TActor, TRequest> GetRepositoryStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        Type key = typeof(ActorRepositoryStruct<TActor, TRequest>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, CreateRepositoryStructInternal<TActor, TRequest>);

        return (ActorRepositoryStruct<TActor, TRequest>)repository.Value;
    }

    private Lazy<IActorRepositoryRunnable> CreateRepositoryStructInternal<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(Type type)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        return new(CreateRepositoryStructBuilder<TActor, TRequest>);
    }

    private ActorRepositoryStruct<TActor, TRequest> CreateRepositoryStructBuilder<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>()
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        ActorRepositoryStruct<TActor, TRequest> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }

    /// <summary>
    /// Returns the repository where the current references to request/response actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <returns></returns>
    public ActorRepositoryStruct<TActor, TRequest, TResponse> GetRepositoryStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        Type key = typeof(ActorRepositoryStruct<TActor, TRequest, TResponse>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, (type) => new(CreateRepositoryStruct<TActor, TRequest, TResponse>));

        return (ActorRepositoryStruct<TActor, TRequest, TResponse>)repository.Value;
    }

    private ActorRepositoryStruct<TActor, TRequest, TResponse> CreateRepositoryStruct<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ActorRepositoryStruct<TActor, TRequest, TResponse> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }
    
    /// <summary>
    /// Returns the repository where the current references to fire-n-forget actors are stored.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <returns></returns>
    public ActorRepositoryAggregate<TActor, TRequest, TResponse> GetRepositoryAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        Type key = typeof(ActorRepositoryAggregate<TActor, TRequest, TResponse>);

        // A cache hit must not build a factory delegate. The argument to GetOrAdd is created
        // before the dictionary knows the key exists, so every lookup allocated a delegate that
        // only a first lookup can use. The Lazy still guarantees one repository per key.
        if (!repositories.TryGetValue(key, out Lazy<IActorRepositoryRunnable>? repository))
            repository = repositories.GetOrAdd(key, CreateRepositoryInternalAggregate<TActor, TRequest, TResponse>);

        return (ActorRepositoryAggregate<TActor, TRequest, TResponse>)repository.Value;
    }
    
    private Lazy<IActorRepositoryRunnable> CreateRepositoryInternalAggregate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(Type type)
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        return new(CreateRepositoryBuilderAggreggate<TActor, TRequest, TResponse>);
    }
    
    private ActorRepositoryAggregate<TActor, TRequest, TResponse> CreateRepositoryBuilderAggreggate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>()
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ActorRepositoryAggregate<TActor, TRequest, TResponse> repository = new(this, serviceProvider, logger);
        return TrackRepository(repository);
    }

    /// <summary>
    /// Creates a new periodic timer that will send a message to the specified actor every interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public void StartPeriodicTimer<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest> where TRequest : class
    {
        scheduler.StartPeriodicTimer(actorRef, name, request, initialDelay, interval);
    }

    /// <summary>
    /// Creates a new periodic timer that will send a message to the specified actor every interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public void StartPeriodicTimer<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.StartPeriodicTimer(actorRef, name, request, initialDelay, interval);
    }
    
    /// <summary>
    /// Creates a new periodic timer that will send a message to the specified actor every interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public void StartPeriodicTimerStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        scheduler.StartPeriodicTimerStruct(actorRef, name, request, initialDelay, interval);
    }
    
    /// <summary>
    /// Creates a new periodic timer that will send a message to the specified actor every interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public void StartPeriodicTimerStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        scheduler.StartPeriodicTimerStruct(actorRef, name, request, initialDelay, interval);
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleOnce<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.ScheduleOnce(actorRef, request, delay);
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleOnce<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest> where TRequest : class
    {
        scheduler.ScheduleOnce(actorRef, request, delay);
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleOnceStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        scheduler.ScheduleOnceStruct(actorRef, request, delay);
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleOnceStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        scheduler.ScheduleOnceStruct(actorRef, request, delay);
    }
    
    /// <summary>
    /// Schedule an actor to be terminated after the specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TimeSpan delay)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.ScheduleShutdown(actorRef, delay);
    }
    
    /// <summary>
    /// Schedule an actor to be terminated after the specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public void ScheduleShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TimeSpan delay)
        where TActor : IActor<TRequest> where TRequest : class
    {
        scheduler.ScheduleShutdown(actorRef, delay);
    }

    /// <summary>
    /// Stops a periodic timer
    /// </summary>
    /// <param name="name"></param>
    /// <exception cref="NixieException"></exception>
    public void StopPeriodicTimer<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, string name) where TActor : IActor<TRequest> where TRequest : class
    {
        scheduler.StopPeriodicTimer(actorRef, name);
    }

    /// <summary>
    /// Stops a periodic timer
    /// </summary>
    /// <param name="name"></param>
    /// <exception cref="NixieException"></exception>
    public void StopPeriodicTimer<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, string name) where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.StopPeriodicTimer(actorRef, name);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef) where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef)
        where TActor : IActor<TRequest> where TRequest : class
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRefAggregate<TActor, TRequest> actorRef)
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Stops all timers running or scheduled for the specified actor.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRefAggregate<TActor, TRequest, TResponse> actorRef)
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        scheduler.StopAllTimers(actorRef);
    }

    /// <summary>
    /// Waits for all the actors in the system to finish processing their messages.
    ///
    /// The safety limit of 11 seconds and the pause between checks use the process clock, not
    /// <see cref="TimeProvider"/>. This method waits for the host, and actor code cannot see its timing. Under a
    /// fake clock that only the host moves, a limit on that clock could never expire while the host waits here.
    ///
    /// With a <see cref="SimulationDispatcher"/>, each check first runs the queued work items on the calling
    /// thread, because no other thread runs them.
    /// </summary>
    /// <returns></returns>
    public async Task Wait()
    {
        ValueStopwatch stopWatch = ValueStopwatch.StartNew();
        string? pendingActorName = null, processingName = null;
        int rounds = 0;

        while (true)
        {
            // A limit for each round, so an actor that sends to itself forever cannot keep this method
            // from the timeout check below.
            if (dispatcher is SimulationDispatcher simulation)
                simulation.RunUntilIdle(maxSteps: 100_000);

            bool completed = true;

            lock (repositoryOrder)
            {
                // Creation order, so the reported actor names do not depend on the hash order of the
                // repository dictionary.
                foreach (IActorRepositoryRunnable repository in repositoryOrder)
                {
                    // One scan per repository per round: the two separate checks enumerated every actor twice
                    // to rediscover almost the same state.
                    if (repository.HasActivity(out pendingActorName, out processingName))
                    {
                        completed = false;
                        break;
                    }
                }
            }

            if (completed)
                break;

            if (stopWatch.GetElapsedMilliseconds() > 11000)
            {
                logger?.LogWarning("Timeout waiting for actor {PendingActorName}/{ProcessingName}", pendingActorName, processingName);
                break;
            }

            // Yield for the first rounds to stay responsive to fast drains, then back off to a
            // timed delay so a long wait doesn't hot-spin a core re-scanning every repository.
            if (++rounds < 128)
                await Task.Yield();
            else
                await Task.Delay(1);
        }
    }

    /// <summary>
    /// Signals all actors in every repository to stop accepting messages and waits up to
    /// <paramref name="maxWait"/> for in-flight processing to complete before returning.
    /// Call this before <see cref="Dispose"/> to ensure a clean, deterministic teardown.
    /// The deadline uses <see cref="TimeProvider"/>.
    /// </summary>
    public async Task GracefulShutdownAll(TimeSpan maxWait)
    {
        IActorRepositoryRunnable[] snapshot = SnapshotRepositories();
        List<Task> tasks = new(snapshot.Length);

        // Creation order, and each repository shuts its actors down in name order, so the shutdown hooks run
        // in the same order in every run.
        foreach (IActorRepositoryRunnable repository in snapshot)
            tasks.Add(repository.GracefulShutdownAll(maxWait));

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    public void Dispose()
    {
        // Timers first so nothing fires into actors being torn down, then the actors themselves:
        // otherwise runners keep accepting and processing messages after the system is disposed
        // and PostShutdown hooks never run.
        scheduler.Dispose();

        // Creation order, and each repository shuts its actors down in name order, so the shutdown hooks run
        // in the same order in every run.
        foreach (IActorRepositoryRunnable repository in SnapshotRepositories())
            repository.ShutdownAll();

        repositories.Clear();

        lock (repositoryOrder)
            repositoryOrder.Clear();
    }
}
