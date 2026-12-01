
namespace Nixie.Utils;

/// <summary>
/// Hashes values to be used in consistent hash
/// </summary>
public class Hash
{
    private const uint FnvOffsetBasis = 2166136261;

    private const uint FnvPrime = 16777619;

    /// <summary>
    /// Returns a non-negative hash of a string. The value is the same in every process and on every run:
    /// it is the 32-bit FNV-1a hash of the UTF-16 code units, low byte first. <c>string.GetHashCode()</c> is
    /// not used, because .NET randomizes it for each process, so a key would go to a different routee in
    /// each run.
    /// </summary>
    /// <param name="data"></param>
    /// <returns></returns>
    public static int Get(string data)
    {
        uint hash = FnvOffsetBasis;

        foreach (char c in data)
        {
            hash = (hash ^ (byte)c) * FnvPrime;
            hash = (hash ^ (byte)(c >> 8)) * FnvPrime;
        }

        return (int)(hash & int.MaxValue);
    }

    public static int Get(int data)
    {
        return Abs(data);
    }

    /// <summary>
    /// Returns a non-negative hash of an object. A string uses <see cref="Get(string)"/>, so its value is
    /// the same in every run. Any other object uses its own <see cref="object.GetHashCode"/>. That value is
    /// stable only if the type defines it so: the default object hash changes from one run to the next.
    /// </summary>
    /// <param name="data"></param>
    /// <returns></returns>
    public static int Get(object data)
    {
        if (data is string text)
            return Get(text);

        return Abs(data.GetHashCode());
    }

    /// <summary>
    /// <see cref="Math.Abs(int)"/> throws for <see cref="int.MinValue"/>, which is a valid hash code.
    /// </summary>
    private static int Abs(int value)
    {
        return value == int.MinValue ? int.MaxValue : Math.Abs(value);
    }
}
