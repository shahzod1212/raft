param(
    [string]$BaseUrl = "http://localhost:8081",
    [ValidateRange(1, 10000000)][int]$Operations = 10000,
    [long]$KeySpace = 16000000000,
    [ValidateRange(1, 8192)][int]$ValueSize = 1024,
    [ValidateRange(0, 100)][int[]]$WritePercent = @(50, 5),
    [ValidateRange(1, 512)][int]$Concurrency = 16,
    [ValidateRange(0.01, 0.999999)][double]$ZipfExponent = 0.99,
    [int]$Seed = 1,
    [string]$ResultCsvPath
)

if ($KeySpace -lt 1) {
    throw "KeySpace must be greater than zero."
}

$source = @'
using System;
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

public sealed class RaftKvLoadResult
{
    public int Operations { get; set; }
    public int Succeeded { get; set; }
    public int Failed { get; set; }
    public int Writes { get; set; }
    public int Reads { get; set; }
    public int ReadFound { get; set; }
    public int ReadMisses { get; set; }
    public double ElapsedSeconds { get; set; }
    public double OperationsPerSecond { get; set; }
    public double P50Millis { get; set; }
    public double P95Millis { get; set; }
    public double P99Millis { get; set; }
    public double ReadP95Millis { get; set; }
    public double WriteP95Millis { get; set; }
    public string FirstError { get; set; }
}

public static class RaftKvLoadRunner
{
    public static RaftKvLoadResult Run(string baseUrl, int operations, long keySpace, int valueSize,
        int writePercent, int concurrency, double exponent, int seed)
    {
        var durations = new long[operations];
        var readDurations = new long[operations];
        var writeDurations = new long[operations];
        int nextOperation = -1;
        int succeeded = 0;
        int failed = 0;
        int writes = 0;
        int reads = 0;
        int readFound = 0;
        int readMisses = 0;
        string firstError = null;
        string value = new string('x', valueSize);
        var sampler = new ZipfianSampler(keySpace, exponent);
        var stopwatch = Stopwatch.StartNew();

        using (var handler = new HttpClientHandler())
        using (var client = new HttpClient(handler))
        {
            client.Timeout = TimeSpan.FromSeconds(30);
            int workerCount = Math.Min(concurrency, operations);
            var workers = new Task[workerCount];
            for (int worker = 0; worker < workerCount; worker++)
            {
                int workerIndex = worker;
                workers[worker] = Task.Run(delegate
                {
                    var random = new Random(unchecked(seed + workerIndex * 397));
                    while (true)
                    {
                        int operation = Interlocked.Increment(ref nextOperation);
                        if (operation >= operations)
                        {
                            break;
                        }

                        bool isWrite = random.Next(100) < writePercent;
                        int latencyIndex;
                        if (isWrite)
                        {
                            latencyIndex = Interlocked.Increment(ref writes) - 1;
                        }
                        else
                        {
                            latencyIndex = Interlocked.Increment(ref reads) - 1;
                        }

                        long started = Stopwatch.GetTimestamp();
                        try
                        {
                            long rank = sampler.Next(random);
                            string uri = baseUrl.TrimEnd('/') + "/kv/key" + rank;
                            if (isWrite)
                            {
                                uri += "?value=" + Uri.EscapeDataString(value);
                            }

                            using (var request = new HttpRequestMessage(isWrite ? HttpMethod.Put : HttpMethod.Get, uri))
                            using (HttpResponseMessage response = client.SendAsync(request).GetAwaiter().GetResult())
                            {
                                response.Content.ReadAsByteArrayAsync().GetAwaiter().GetResult();
                                if (isWrite)
                                {
                                    if (response.StatusCode != HttpStatusCode.OK)
                                    {
                                        throw new InvalidOperationException("write returned HTTP " + (int)response.StatusCode);
                                    }
                                }
                                else if (response.StatusCode == HttpStatusCode.OK)
                                {
                                    Interlocked.Increment(ref readFound);
                                }
                                else if (response.StatusCode == HttpStatusCode.NotFound)
                                {
                                    Interlocked.Increment(ref readMisses);
                                }
                                else
                                {
                                    throw new InvalidOperationException("read returned HTTP " + (int)response.StatusCode);
                                }
                            }
                            Interlocked.Increment(ref succeeded);
                        }
                        catch (Exception error)
                        {
                            Interlocked.Increment(ref failed);
                            Interlocked.CompareExchange(ref firstError,
                                error.GetType().Name + ": " + error.Message, null);
                        }
                        finally
                        {
                            long duration = (long)((Stopwatch.GetTimestamp() - started)
                                * 1000000000.0 / Stopwatch.Frequency);
                            durations[operation] = duration;
                            if (isWrite)
                            {
                                writeDurations[latencyIndex] = duration;
                            }
                            else
                            {
                                readDurations[latencyIndex] = duration;
                            }
                        }
                    }
                });
            }
            Task.WaitAll(workers);
        }

        stopwatch.Stop();
        Array.Sort(durations);
        return new RaftKvLoadResult
        {
            Operations = operations,
            Succeeded = succeeded,
            Failed = failed,
            Writes = writes,
            Reads = reads,
            ReadFound = readFound,
            ReadMisses = readMisses,
            ElapsedSeconds = stopwatch.Elapsed.TotalSeconds,
            OperationsPerSecond = operations / stopwatch.Elapsed.TotalSeconds,
            P50Millis = PercentileMillis(durations, durations.Length, 0.50),
            P95Millis = PercentileMillis(durations, durations.Length, 0.95),
            P99Millis = PercentileMillis(durations, durations.Length, 0.99),
            ReadP95Millis = PercentileMillis(readDurations, reads, 0.95),
            WriteP95Millis = PercentileMillis(writeDurations, writes, 0.95),
            FirstError = firstError
        };
    }

    private static double PercentileMillis(long[] values, int count, double percentile)
    {
        if (count == 0)
        {
            return 0.0;
        }
        Array.Sort(values, 0, count);
        int index = Math.Max(0, (int)Math.Ceiling(count * percentile) - 1);
        return values[index] / 1000000.0;
    }

    private sealed class ZipfianSampler
    {
        private readonly long size;
        private readonly double exponent;
        private readonly double hIntegralX1;
        private readonly double hIntegralN;
        private readonly double rejectionThreshold;

        public ZipfianSampler(long size, double exponent)
        {
            this.size = size;
            this.exponent = exponent;
            hIntegralX1 = H(1.5) - HFunction(1.0);
            hIntegralN = H(size + 0.5);
            rejectionThreshold = 2.0 - HInverse(H(2.5) - HFunction(2.0));
        }

        public long Next(Random random)
        {
            if (size == 1)
            {
                return 1;
            }
            while (true)
            {
                double u = hIntegralN + random.NextDouble() * (hIntegralX1 - hIntegralN);
                double x = HInverse(u);
                long rank = (long)Math.Floor(x + 0.5);
                if (rank < 1)
                {
                    rank = 1;
                }
                else if (rank > size)
                {
                    rank = size;
                }
                if (rank - x <= rejectionThreshold || u >= H(rank + 0.5) - HFunction(rank))
                {
                    return rank;
                }
            }
        }

        private double HFunction(double x)
        {
            return 1.0 / Math.Pow(x, exponent);
        }

        private double H(double x)
        {
            double oneMinusExponent = 1.0 - exponent;
            return (Math.Pow(x, oneMinusExponent) - 1.0) / oneMinusExponent;
        }

        private double HInverse(double value)
        {
            double oneMinusExponent = 1.0 - exponent;
            return Math.Pow(1.0 + oneMinusExponent * value, 1.0 / oneMinusExponent);
        }
    }
}
'@

Add-Type -AssemblyName System.Net.Http
if (-not ("RaftKvLoadRunner" -as [type])) {
    Add-Type -TypeDefinition $source -ReferencedAssemblies ([System.Net.Http.HttpClient].Assembly.Location)
}

$results = @()
foreach ($writeRatio in $WritePercent) {
    $result = [RaftKvLoadRunner]::Run(
        $BaseUrl, $Operations, $KeySpace, $ValueSize, $writeRatio, $Concurrency, $ZipfExponent, $Seed
    )
    $results += [pscustomobject]@{
        WritePercent = $writeRatio
        ReadPercent = 100 - $writeRatio
        KeySpace = $KeySpace
        ValueBytes = $ValueSize
        Concurrency = $Concurrency
        Operations = $result.Operations
        Succeeded = $result.Succeeded
        Failed = $result.Failed
        Writes = $result.Writes
        Reads = $result.Reads
        ReadFound = $result.ReadFound
        ReadMisses = $result.ReadMisses
        Seconds = [math]::Round($result.ElapsedSeconds, 2)
        OpsPerSecond = [math]::Round($result.OperationsPerSecond, 1)
        P50Ms = [math]::Round($result.P50Millis, 2)
        P95Ms = [math]::Round($result.P95Millis, 2)
        P99Ms = [math]::Round($result.P99Millis, 2)
        ReadP95Ms = [math]::Round($result.ReadP95Millis, 2)
        WriteP95Ms = [math]::Round($result.WriteP95Millis, 2)
        FirstError = $result.FirstError
    }
}

if ($ResultCsvPath) {
    $results | Export-Csv -Path $ResultCsvPath -NoTypeInformation
}
$results | Format-Table -AutoSize
if (($results | Measure-Object Failed -Sum).Sum -gt 0) {
    exit 1
}
