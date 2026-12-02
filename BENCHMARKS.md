# Benchmarks

This document reports the message throughput of the Nixie actor types and routers.

## How To Run

```shell
dotnet run --project Nixie.Benchmarks -c Release -- throughput [floodN] [askN] [routees]
```

The defaults are 2,000,000 flood messages, 100,000 asks, and 4 routees per router.
The benchmark source is `Nixie.Benchmarks/Throughput.cs`.

The same project also contains an allocation benchmark. Run it without an argument:

```shell
dotnet run --project Nixie.Benchmarks -c Release
```

## Test Conditions

| Item | Value |
| --- | --- |
| Processor | Apple M3 (Arm64), 8 logical cores |
| Runtime | .NET 11.0.0 |
| Nixie build | `net11.0` target, runtime async on |
| Garbage collector | Workstation, non-concurrent |
| Handler | One counter increment per message |
| Trials | 2 |

Each actor increments a padded per-instance counter. The harness sums every counter after the drain.
Every scenario below processed the exact number of messages that it sent.

## Fire-And-Forget Throughput

One producer thread sends 2,000,000 messages. The elapsed time covers the admission and the drain.

| Actor type | Trial 1 (msg/s) | Trial 2 (msg/s) | ns/msg |
| --- | --- | --- | --- |
| Struct actor, `Send` | 33,693,063 | 39,953,893 | ~27 |
| Class actor, `Send` | 27,839,256 | 33,103,101 | ~33 |
| Aggregate actor, `Send` | 25,235,829 | 26,858,833 | ~38 |
| Reply actor, `TrySend` | 22,056,310 | 22,125,632 | ~45 |

The struct actor is the fastest actor type. Its message never boxes.

## Router Throughput

One producer thread sends 2,000,000 messages through a router with 4 routees.

| Router | Trial 1 (msg/s) | Trial 2 (msg/s) |
| --- | --- | --- |
| Consistent hash, struct message | 4,501,665 | 4,653,916 |
| Consistent hash, class message | 4,366,812 | 4,512,029 |
| Round robin, struct message | 4,165,122 | 3,847,196 |
| Balancing, class message | 3,119,915 | 2,953,255 |
| Round robin, class message | 3,128,722 | 2,823,481 |

A router rate is 7 to 10 times lower than the direct rate. The router is itself an actor, so each message takes two hops.

The consistent-hash router was faster than the round-robin router in both trials.
Two trials are not enough to confirm that this gap is real.

## Many Producer Threads

Eight producer threads send 2,000,000 messages in total.

| Scenario | Trial 1 (msg/s) | Trial 2 (msg/s) |
| --- | --- | --- |
| Single class actor | 9,002,873 | 5,134,155 |
| Round-robin router, 4 routees | 4,067,666 | 3,194,826 |
| Consistent-hash router, 4 routees | 3,549,556 | 3,818,419 |

More producer threads lower the single-actor rate. The inbox becomes a contention point.

The spread between the two trials of the single class actor is wide. Do not use one trial alone.

## Request And Response Round Trips

The harness sends 100,000 asks. A batch of 64 in flight issues 64 asks, then awaits all of them.

| Scenario | Trial 1 (msg/s) | Trial 2 (msg/s) | Latency |
| --- | --- | --- | --- |
| Aggregate actor, 64 in flight | 3,668,190 | 4,382,159 | — |
| Class actor, 64 in flight | 3,509,178 | 3,260,738 | — |
| Round-robin router, 64 in flight | 1,426,361 | 1,613,002 | — |
| Struct actor, one at a time | 509,511 | 740,397 | ~1.6 µs |
| Class actor, `Ask`, one at a time | 597,308 | 576,063 | ~1.7 µs |
| Class actor, `TryAskPooled`, one at a time | 437,962 | 544,522 | ~2.0 µs |

A serial ask measures latency, not a throughput ceiling. The actor wakes once per message.

The aggregate actor leads the pipelined rows. It replies to a whole batch per call.

## Limits Of These Numbers

1. Each flood admits every message before the drain finishes, so the inbox grows large.
   The rate is end to end. It is not a steady-state rate under a paced load.
2. The handler does no work. A real handler hides part of the framework cost.
3. Two trials are not enough for a small difference. Repeat the run on your own hardware.
4. The machine was not idle during these trials. The 1-minute load average was about 3 before each trial.
