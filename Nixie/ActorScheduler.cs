
using System.Diagnostics.CodeAnalysis;
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Nixie;

/// <summary>
/// Schedules messages to be sent to actors at a specified interval.
/// </summary>
public class ActorScheduler : IDisposable
{
    private long sequence;

    private readonly ActorSystem actorSystem;

    private readonly ILogger? logger;

    private readonly TimeProvider timeProvider;

    private readonly ConcurrentDictionary<object, Lazy<ConcurrentDictionary<long, TimerSlot>>> onceTimers = new();

    private readonly ConcurrentDictionary<object, Lazy<ConcurrentDictionary<string, TimerSlot>>> periodicTimers = new();

    public ActorScheduler(ActorSystem actorSystem, ILogger? logger)
    {
        this.actorSystem = actorSystem;
        this.logger = logger;

        // Every timer comes from the clock of the actor system, so a fake clock controls when timers fire.
        timeProvider = actorSystem.TimeProvider;
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay at a specified interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public ITimer StartPeriodicTimer<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest> where TRequest : class
    {
        ConcurrentDictionary<string, TimerSlot> timers = periodicTimers.GetOrAdd(actorRef, (_) => new()).Value;
        TimerSlot slot = new();

        // The slot is in the map before its timer exists, so a stop that runs in between still stops it.
        if (!timers.TryAdd(name, slot))
            throw new NixieException("There is already an active timer with this name.");

        return slot.Start(AddPeriodicTimerInternal(actorRef, request, initialDelay, interval));
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay at a specified interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="name"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    /// <returns></returns>
    /// <exception cref="NixieException"></exception>
    public ITimer StartPeriodicTimer<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        ConcurrentDictionary<string, TimerSlot> timers = periodicTimers.GetOrAdd(actorRef, (_) => new()).Value;
        TimerSlot slot = new();

        // The slot is in the map before its timer exists, so a stop that runs in between still stops it.
        if (!timers.TryAdd(name, slot))
            throw new NixieException("There is already an active timer with this name.");

        return slot.Start(AddPeriodicTimerInternal(actorRef, request, initialDelay, interval));
    }
    
    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay at a specified interval.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="name"></param>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    public ITimer StartPeriodicTimerStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        ConcurrentDictionary<string, TimerSlot> timers = periodicTimers.GetOrAdd(actorRef, (_) => new()).Value;
        TimerSlot slot = new();

        // The slot is in the map before its timer exists, so a stop that runs in between still stops it.
        if (!timers.TryAdd(name, slot))
            throw new NixieException("There is already an active timer with this name.");

        return slot.Start(AddPeriodicTimerInternalStruct(actorRef, request, initialDelay, interval));
    }

    /// <summary>
    /// Schedules a message to be sent to an actor once after a specified delay at a specified interval.
    /// </summary>
    /// <param name="actorRef"></param>
    /// <param name="name"></param>
    /// <param name="request"></param>
    /// <param name="initialDelay"></param>
    /// <param name="interval"></param>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <returns></returns>
    /// <exception cref="NixieException"></exception>
    public ITimer StartPeriodicTimerStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        ConcurrentDictionary<string, TimerSlot> timers = periodicTimers.GetOrAdd(actorRef, (_) => new()).Value;
        TimerSlot slot = new();

        // The slot is in the map before its timer exists, so a stop that runs in between still stops it.
        if (!timers.TryAdd(name, slot))
            throw new NixieException("There is already an active timer with this name.");

        return slot.Start(AddPeriodicTimerInternalStruct(actorRef, request, initialDelay, interval));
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
    public ITimer ScheduleOnce<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(ScheduleOnceTimer(actorRef, request, delay, seq));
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
    public ITimer ScheduleOnce<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest> where TRequest : class
    {
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(ScheduleOnceTimer(actorRef, request, delay, seq));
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
    public ITimer ScheduleOnceStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(ScheduleOnceTimerStruct(actorRef, request, delay, seq));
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
    public ITimer ScheduleOnceStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TRequest request, TimeSpan delay)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(ScheduleOnceTimerStruct(actorRef, request, delay, seq));
    }
    
    /// <summary>
    /// Schedule an actor to be terminated after the specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public ITimer ScheduleShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TimeSpan delay)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        // Registered in onceTimers so the timer stays rooted (a System.Threading.Timer is not
        // self-rooting and could be GC-collected before firing) and is reachable for disposal
        // by StopAllTimers/Dispose. It removes itself after firing.
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(timeProvider.CreateTimer((state) => ShutdownScheduled(actorRef, seq), null, delay, Timeout.InfiniteTimeSpan));
    }

    private void ShutdownScheduled<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, long seq)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        try
        {
            actorSystem.Shutdown(actorRef);
            RemoveOnceTimer(actorRef, seq);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }
    
    /// <summary>
    /// Schedule an actor to be terminated after the specified delay.
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    /// <param name="request"></param>
    /// <param name="delay"></param>
    /// <returns></returns>
    public ITimer ScheduleShutdown<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TimeSpan delay)
        where TActor : IActor<TRequest> where TRequest : class
    {
        long seq = Interlocked.Increment(ref sequence);
        TimerSlot slot = AddOnceTimerSlot(actorRef, seq);
        return slot.Start(timeProvider.CreateTimer((state) => ShutdownScheduled(actorRef, seq), null, delay, Timeout.InfiniteTimeSpan));
    }

    private void ShutdownScheduled<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, long seq)
        where TActor : IActor<TRequest> where TRequest : class
    {
        try
        {
            actorSystem.Shutdown(actorRef);
            RemoveOnceTimer(actorRef, seq);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }

    /// <summary>
    /// Stops a periodic timer
    /// </summary>
    /// <param name="name"></param>
    /// <exception cref="NixieException"></exception>
    public void StopPeriodicTimer<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, string name) where TActor : IActor<TRequest> where TRequest : class
    {
        if (periodicTimers.TryGetValue(actorRef, out Lazy<ConcurrentDictionary<string, TimerSlot>>? timers))
        {
            if (!timers.Value.TryRemove(name, out TimerSlot? slot))
                throw new NixieException("There is no timer with this name.");

            // A slot whose timer is not created yet is still stopped: its starter disposes the
            // new timer at once, so no unstoppable orphan timer is left outside the map.
            slot.Stop();
        }
    }

    /// <summary>
    /// Stops a periodic timer
    /// </summary>
    /// <param name="name"></param>
    /// <exception cref="NixieException"></exception>
    public void StopPeriodicTimer<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, string name)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        if (periodicTimers.TryGetValue(actorRef, out Lazy<ConcurrentDictionary<string, TimerSlot>>? timers))
        {
            if (!timers.Value.TryRemove(name, out TimerSlot? slot))
                throw new NixieException("There is no timer with this name.");

            slot.Stop();
        }
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        StopAllTimersInternal(actorRef);
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef)
        where TActor : IActor<TRequest> where TRequest : class
    {
        StopAllTimersInternal(actorRef);
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        StopAllTimersInternal(actorRef);
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        StopAllTimersInternal(actorRef);
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest>(IActorRefAggregate<TActor, TRequest> actorRef)
        where TActor : IActorAggregate<TRequest> where TRequest : class
    {
        StopAllTimersInternal(actorRef);
    }

    /// <summary>
    /// Stops all timers running in an actor
    /// </summary>
    /// <typeparam name="TActor"></typeparam>
    /// <typeparam name="TRequest"></typeparam>
    /// <typeparam name="TResponse"></typeparam>
    /// <param name="actorRef"></param>
    public void StopAllTimers<TActor, TRequest, TResponse>(IActorRefAggregate<TActor, TRequest, TResponse> actorRef)
        where TActor : IActorAggregate<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        StopAllTimersInternal(actorRef);
    }

    private ITimer AddPeriodicTimerInternal<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest> where TRequest : class
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, -1), null, initialDelay, interval);
    }

    private ITimer AddPeriodicTimerInternal<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, -1), null, initialDelay, interval);
    }
    
    private ITimer AddPeriodicTimerInternalStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, -1), null, initialDelay, interval);
    }
    
    private ITimer AddPeriodicTimerInternalStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, -1), null, initialDelay, interval);
    }

    private ITimer ScheduleOnceTimer<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TRequest request, TimeSpan delay, long random)
        where TActor : IActor<TRequest> where TRequest : class
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, random), null, delay, Timeout.InfiniteTimeSpan);
    }

    private ITimer ScheduleOnceTimer<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay, long random)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, random), null, delay, Timeout.InfiniteTimeSpan);
    }

    private ITimer ScheduleOnceTimerStruct<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TRequest request, TimeSpan delay, long random)
       where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, random), null, delay, Timeout.InfiniteTimeSpan);
    }

    private ITimer ScheduleOnceTimerStruct<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TRequest request, TimeSpan delay, long random)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        return timeProvider.CreateTimer((state) => SendScheduledMessage(actorRef, request, random), null, delay, Timeout.InfiniteTimeSpan);
    }

    private void SendScheduledMessage<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, TRequest request, long random)
        where TActor : IActor<TRequest> where TRequest : class
    {
        try
        {
            actorRef.Send(request);

            if (random > -1)
                RemoveOnceTimer(actorRef, random);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }

    private void SendScheduledMessage<TActor, TRequest, TResponse>(IActorRef<TActor, TRequest, TResponse> actorRef, TRequest request, long random)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        try
        {
            actorRef.Send(request);

            if (random > -1)
                RemoveOnceTimer(actorRef, random);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }
    
    private void SendScheduledMessage<TActor, TRequest>(IActorRefStruct<TActor, TRequest> actorRef, TRequest request, long random)
        where TActor : IActorStruct<TRequest> where TRequest : struct
    {
        try
        {
            actorRef.Send(request);

            if (random > -1)
                RemoveOnceTimer(actorRef, random);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }
    
    private void SendScheduledMessage<TActor, TRequest, TResponse>(IActorRefStruct<TActor, TRequest, TResponse> actorRef, TRequest request, long random)
        where TActor : IActorStruct<TRequest, TResponse> where TRequest : struct where TResponse : struct
    {
        try
        {
            actorRef.Send(request);

            if (random > -1)
                RemoveOnceTimer(actorRef, random);
        }
        catch (Exception ex)
        {
            logger?.LogError("{Ex}", ex.Message);
        }
    }

    /// <summary>
    /// Puts a new, empty slot for a once-timer in the map of its actor and returns it.
    /// </summary>
    private TimerSlot AddOnceTimerSlot(object actorRef, long seq)
    {
        ConcurrentDictionary<long, TimerSlot> timers = onceTimers.GetOrAdd(actorRef, (object _) => new()).Value;
        TimerSlot slot = new();

        // The sequence number is unique, so the add cannot fail.
        timers.TryAdd(seq, slot);

        return slot;
    }

    /// <summary>
    /// Removes and disposes a once-timer after it fired or when its actor is being stopped.
    /// </summary>
    private void RemoveOnceTimer(object actorRef, long seq)
    {
        if (!onceTimers.TryGetValue(actorRef, out Lazy<ConcurrentDictionary<long, TimerSlot>>? timers))
            return;

        if (!timers.Value.TryRemove(seq, out TimerSlot? slot))
            return;

        // The timer can fire before its starter stored it: a fake clock can run the callback inside
        // CreateTimer. The slot is then stopped first, and the starter disposes the timer.
        slot.Stop();
    }

    private void StopAllTimersInternal(object actorRef)
    {
        // A slot whose timer is not created yet is still stopped: its starter disposes the new timer at
        // once, so no unstoppable orphan timer is left outside the map.
        if (periodicTimers.TryRemove(actorRef, out Lazy<ConcurrentDictionary<string, TimerSlot>>? actorPeriodicTimers))
        {
            foreach (KeyValuePair<string, TimerSlot> periodicTimer in actorPeriodicTimers.Value)
                periodicTimer.Value.Stop();
        }

        if (onceTimers.TryRemove(actorRef, out Lazy<ConcurrentDictionary<long, TimerSlot>>? actorOnceTimers))
        {
            foreach (KeyValuePair<long, TimerSlot> onceTimer in actorOnceTimers.Value)
                onceTimer.Value.Stop();
        }
    }

    public void Dispose()
    {
        // The order of the disposals does not matter: a disposed timer runs no callback, and disposal
        // sends nothing to an actor.
        foreach (KeyValuePair<object, Lazy<ConcurrentDictionary<string, TimerSlot>>> periodicTimer in periodicTimers)
        {
            foreach (KeyValuePair<string, TimerSlot> timer in periodicTimer.Value.Value)
                timer.Value.Stop();
        }

        periodicTimers.Clear();

        foreach (KeyValuePair<object, Lazy<ConcurrentDictionary<long, TimerSlot>>> actorOnceTimer in onceTimers)
        {
            if (!actorOnceTimer.Value.IsValueCreated)
                continue;

            foreach (KeyValuePair<long, TimerSlot> onceTimer in actorOnceTimer.Value.Value)
                onceTimer.Value.Stop();
        }

        onceTimers.Clear();
    }

    /// <summary>
    /// Holds one timer of the map. The slot goes into the map before its timer exists, so a stop can
    /// arrive first. Each side writes its own field and then reads the field of the other side, with full
    /// fences, so at least one side sees the other and disposes the timer. A double disposal is harmless.
    /// </summary>
    private sealed class TimerSlot
    {
        private ITimer? timer;

        private int stopped;

        /// <summary>
        /// Stores the new timer, or disposes it at once if the slot was stopped. Returns the timer.
        /// </summary>
        public ITimer Start(ITimer created)
        {
            Interlocked.Exchange(ref timer, created);

            if (Volatile.Read(ref stopped) == 1)
                created.Dispose();

            return created;
        }

        /// <summary>
        /// Stops the slot and disposes its timer if the timer exists.
        /// </summary>
        public void Stop()
        {
            Interlocked.Exchange(ref stopped, 1);
            Interlocked.Exchange(ref timer, null)?.Dispose();
        }
    }
}
