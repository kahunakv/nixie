
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Nixie;

/// <summary>
/// Represents a runner for coordinating the lifecycle and message delivery for a specific actor instance.
/// This class manages an actor's message queue and controls the processing state and shutdown behavior.
/// </summary>
/// <typeparam name="TActor">The type of the actor that implements the <see cref="IActor{TRequest}"/> interface.</typeparam>
/// <typeparam name="TRequest">The type of the message that the actor processes.</typeparam>
public sealed class ActorRunner<TActor, TRequest> : IThreadPoolWorkItem where TActor : IActor<TRequest> where TRequest : class
{
    private readonly ActorSystem actorSystem;

    private readonly ILogger? logger;

    // Null when turns go to the thread pool (see ActorSystem.CustomDispatcher), so the default path makes
    // no interface call.
    private readonly IActorDispatcher? dispatcher;

    // True when the dispatcher asks for one message (one batch for an aggregate actor) per turn.
    private readonly bool oneMessagePerTurn;

    private readonly int? maxInboxSize;

    private readonly ConcurrentQueue<ActorMessage<TRequest>> inbox = new();

    private int pendingMessageCount;

    private TaskCompletionSource? gracefulShutdown;

    private int processing = 1;

    private int shutdown = 1;

    /// <summary>
    /// Returns the name of the actor
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Returns true if the actor's inbox is empty
    /// </summary>
    public bool IsEmpty => inbox.IsEmpty;

    /// <summary>
    /// Returns the number of messages in the inbox
    /// </summary>
    public int MessageCount => Volatile.Read(ref pendingMessageCount);

    /// <summary>
    /// Reference to the actual actor
    /// </summary>
    public IActor<TRequest>? Actor { get; set; }

    /// <summary>
    /// Reference to the current actor context
    /// </summary>
    public ActorContext<TActor, TRequest>? ActorContext { get; set; }

    /// <summary>
    /// Returns true if the runner is processing messages
    /// </summary>
    public bool IsProcessing => processing == 0;

    /// <summary>
    /// Returns true if the actor is shutdown
    /// </summary>
    public bool IsShutdown => shutdown == 0;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="actorSystem"></param>
    /// <param name="logger"></param>
    /// <param name="name"></param>
    public ActorRunner(ActorSystem actorSystem, ILogger? logger, string name, int? maxInboxSize = null)
    {
        this.actorSystem = actorSystem;
        this.dispatcher = actorSystem.CustomDispatcher;
        this.oneMessagePerTurn = actorSystem.Dispatcher.OneMessagePerTurn;
        this.logger = logger;
        this.maxInboxSize = maxInboxSize;

        Name = name;
    }

    /// <summary>
    /// Thread-pool wakeup entry point: starts one drain turn. Scheduled with
    /// ThreadPool.UnsafeQueueUserWorkItem so the wakeup captures no ExecutionContext — Task.Run would
    /// inflate every wakeup task with the sender's captured context (a ContingentProperties allocation
    /// per wakeup whenever an AsyncLocal is live) and leak the triggering sender's context into other
    /// senders' message processing.
    /// </summary>
    void IThreadPoolWorkItem.Execute()
    {
        _ = DeliverMessages();
    }

    /// <summary>
    /// Starts a new turn. The caller won the idle latch, so no other turn is queued or in progress.
    /// </summary>
    private void ScheduleTurn()
    {
        if (dispatcher is null)
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        else
            dispatcher.Schedule(this);
    }

    /// <summary>
    /// Enqueues a message to the actor and tries to deliver it.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="sender"></param>
    public void SendAndTryDeliver(TRequest message, IGenericActorRef? sender)
    {
        if (shutdown == 0)
            return;

        if (maxInboxSize.HasValue)
        {
            int newCount = Interlocked.Increment(ref pendingMessageCount);
            if (newCount > maxInboxSize.Value)
            {
                Interlocked.Decrement(ref pendingMessageCount);
                throw new ActorBusyException(Name, newCount - 1, maxInboxSize.Value);
            }
        }
        else
        {
            Interlocked.Increment(ref pendingMessageCount);
        }

        inbox.Enqueue(new(message, sender));

        // Queued to the pool (rather than invoking the async method directly) to keep the drain loop
        // off the sender's thread: a direct call would run Receive synchronously up to its first await,
        // blocking the "fire-and-forget" sender. See IThreadPoolWorkItem.Execute for why the wakeup
        // avoids Task.Run.
        if (1 == Interlocked.Exchange(ref processing, 0))
            ScheduleTurn();

        // If Shutdown() raced with the admission check above, the message may have been enqueued
        // after the shutdown sweep; sweep again so the pending count stays accurate.
        if (shutdown == 0)
            DrainPendingMessages();
    }

    /// <summary>
    /// Try to shutdown the actor and returns a bool indicating success
    /// </summary>
    /// <returns></returns>
    public bool Shutdown()
    {
        bool success = 1 == Interlocked.Exchange(ref shutdown, 0);

        if (success)
        {
            DrainPendingMessages();

            ActorContext?.PostShutdown();
        }

        return success;
    }

    /// <summary>
    /// Discards any messages still queued once the actor is shut down so the pending count
    /// stays accurate and queued requests are released.
    /// </summary>
    private void DrainPendingMessages()
    {
        while (inbox.TryDequeue(out _))
            Interlocked.Decrement(ref pendingMessageCount);
    }

    /// <summary>
    /// Tries to shutdown the actor returns a task whose result confirms shutdown within the specified timespan
    /// </summary>
    /// <param name="maxWait"></param>
    /// <returns></returns>
    public async ValueTask<bool> GracefulShutdown(TimeSpan maxWait)
    {
        if (inbox.IsEmpty)
            return Shutdown();

        TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);

        if (Interlocked.CompareExchange(ref gracefulShutdown, drained, null) is not null)
            return false;

        // The delivery loop may have drained the inbox and passed its completion check before the
        // signal above was published; without this re-check the caller would wait the full timeout.
        if (inbox.IsEmpty)
        {
            Shutdown();
            return true;
        }

        // WaitAsync releases its timer as soon as the drain signal arrives. A Task.WhenAny over a
        // Task.Delay leaves that timer registered until the full deadline expires, so every actor
        // that drains early keeps a live timer for the rest of its timeout.
        bool drainedInTime;

        try
        {
            await drained.Task.WaitAsync(maxWait, actorSystem.TimeProvider);
            drainedInTime = true;
        }
        catch (TimeoutException)
        {
            drainedInTime = false;
        }

        // Shutdown in both outcomes: a drained inbox must still stop the actor (reject further
        // sends and run PostShutdown), and a timeout forces the stop.
        Shutdown();

        return drainedInTime;
    }

    /// <summary>
    /// Enqueues a message to the actor and tries to deliver it.
    /// The request/response type actors use an object to assign the response once completed.    
    /// </summary>
    /// <returns></returns>
    private async Task DeliverMessages()
    {
        try
        {
            if (Actor is null || ActorContext is null || shutdown == 0)
            {
                // Restore the idle latch: the sender flipped it to schedule this turn, and without
                // this a turn that no-ops (actor not wired up yet) would leave the runner unable
                // to ever schedule another turn — the mailbox would fill forever.
                Interlocked.Exchange(ref processing, 1);

                gracefulShutdown?.TrySetResult();
                return;
            }

            ActorContext.Runner = this;

            while (shutdown == 1)
            {
                while (inbox.TryDequeue(out ActorMessage<TRequest> message))
                {
                    Interlocked.Decrement(ref pendingMessageCount);

                    if (shutdown == 0)
                        break;

                    if (ActorContext is not null)
                    {
                        // last sender is assigned
                        if (message.Sender is not null)
                            ActorContext.Sender = message.Sender;
                        else
                            ActorContext.Sender = (IGenericActorRef)actorSystem.Nobody;
                    }

                    try
                    {
                        await Actor.Receive(message.Request);
                    }
                    catch (Exception ex)
                    {
                        // The arguments (ex.StackTrace formats a whole stack) are built only when the level
                        // is actually enabled; a non-null logger with error logging off paid for them before.
                        if (logger is not null && logger.IsEnabled(LogLevel.Error))
                            logger.LogError("[{Actor}] {Exception}: {Message}\n{StackTrace}", Name, ex.GetType().Name, ex.Message, ex.StackTrace);
                    }

                    if (oneMessagePerTurn)
                        break;
                }

                Interlocked.Exchange(ref processing, 1);

                if (inbox.IsEmpty || shutdown == 0)
                    break;

                if (Interlocked.Exchange(ref processing, 0) == 1)
                {
                    // One message per turn: give the rest of the mailbox to a new turn, so the dispatcher
                    // can run other work first.
                    if (oneMessagePerTurn)
                    {
                        ScheduleTurn();
                        break;
                    }

                    continue;
                }

                break;
            }

            // Only signal drain completion when the inbox is actually empty (or shutdown swept it);
            // on a hand-off break another loop owns the remaining messages and will signal instead.
            if (inbox.IsEmpty || shutdown == 0)
                gracefulShutdown?.TrySetResult();
        }
        catch (Exception ex)
        {
            // The arguments (ex.StackTrace formats a whole stack) are built only when the level
            // is actually enabled; a non-null logger with error logging off paid for them before.
            if (logger is not null && logger.IsEnabled(LogLevel.Error))
                logger.LogError("[{Actor}] {Exception}: {Message}\n{StackTrace}", Name, ex.GetType().Name, ex.Message, ex.StackTrace);
        }
    }

    /// <summary>
    /// Allows to peek at the next message in the inbox without removing it.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    public bool TryPeek(out TRequest? message)
    {
        if (inbox.TryPeek(out ActorMessage<TRequest> nextMssage))
        {
            message = nextMssage.Request;
            return true;
        }

        message = null;
        return false;
    }
    
    /// <summary>
    /// Allows to dequeue the next message in the inbox.
    /// </summary>
    /// <param name="message"></param>
    /// <returns></returns>
    public bool TryDequeue(out TRequest? message)
    {
        if (inbox.TryDequeue(out ActorMessage<TRequest> nextMssage))
        {
            Interlocked.Decrement(ref pendingMessageCount);
            message = nextMssage.Request;
            return true;
        }

        message = null;
        return false;
    }
}
