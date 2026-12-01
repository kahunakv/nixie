
using System.Collections.Concurrent;

namespace Nixie.Utils;

/// <summary>
/// Gives a stable iteration order for the actors of a repository. The iteration order of a
/// <see cref="ConcurrentDictionary{TKey,TValue}"/> keyed by string follows the string hash, and that hash
/// changes from one process to the next. Code whose effect depends on the order, such as the order of the
/// shutdown hooks, iterates a snapshot sorted by name instead.
/// </summary>
internal static class StableOrder
{
    /// <summary>
    /// Returns a snapshot of the entries, sorted by key with an ordinal comparison.
    /// </summary>
    public static KeyValuePair<string, TValue>[] ByName<TValue>(ConcurrentDictionary<string, TValue> entries)
    {
        KeyValuePair<string, TValue>[] snapshot = entries.ToArray();

        if (snapshot.Length > 1)
            Array.Sort(snapshot, static (x, y) => string.CompareOrdinal(x.Key, y.Key));

        return snapshot;
    }
}
