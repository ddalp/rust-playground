using System.Security.Cryptography;
using System.Text;
using Arrowcol.Dmv;
using Xunit;

namespace Arrowcol.Sdk.Tests;

public sealed class WindowsLocalRuntimeTests
{
    [Fact]
    public void ChildLogDefaultLimitIsOneGiB()
    {
        Assert.Equal(1024L * 1024 * 1024, WindowsLocalRuntime.BoundedLog.DefaultLimit);
    }

    [Fact]
    public void ChildLogRotatesAtExactLimitAndKeepsOneBackup()
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-log-limit-");
        try
        {
            var path = Path.Combine(root.FullName, "dataflow.log");
            const int limit = 4096;
            var newlineBytes = Encoding.UTF8.GetByteCount(Environment.NewLine);
            File.WriteAllText(path, new string('x', limit - newlineBytes - 1));
            using (var log = new WindowsLocalRuntime.BoundedLog(path, limit)) log.Write("");
            Assert.Equal(limit - 1, new FileInfo(path).Length);
            Assert.False(File.Exists(path + ".1"));

            File.WriteAllText(path + ".1", "previous backup");
            File.WriteAllText(path, new string('x', limit - newlineBytes));
            using (var log = new WindowsLocalRuntime.BoundedLog(path, limit))
            {
                log.Write("");
                Assert.Equal(limit, new FileInfo(path + ".1").Length);
                Assert.Equal(0, new FileInfo(path).Length);
                log.Write("after rotation");
            }
            Assert.Equal("after rotation" + Environment.NewLine, File.ReadAllText(path));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData("\u001b[2m2026-12-12T19:05:39.587Z\u001b[0m \u001b[32mINFO \u001b[0m recovered [segment_count=41544]",
        "2026-12-12T19:05:39.587Z INFO  recovered [segment_count=41544]")]
    [InlineData("\u001b[1;32mready\u001b[m \u001b[38:2:1:2:3mnode.id=durable\u001b[0m", "ready node.id=durable")]
    [InlineData("INFO recovered [segment_count=41544] C:\\logs\\dataflow.log", "INFO recovered [segment_count=41544] C:\\logs\\dataflow.log")]
    public void CapturedChildLogsAndFailureTailsHaveNoAnsiStyling(string input, string expected)
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-plain-log-");
        try
        {
            var path = Path.Combine(root.FullName, "dataflow.log");
            using var log = new WindowsLocalRuntime.BoundedLog(path);
            log.Write(null);
            log.Write(input);

            using var reader = new StreamReader(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite));
            Assert.Equal(expected + Environment.NewLine, reader.ReadToEnd());
            Assert.Equal("; last output:" + Environment.NewLine + expected, log.Tail());
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private const string Forwarding = """
        version: otel_dataflow/v1
        engine:
          http_admin:
            bind_address: '127.0.0.1:32312'
        groups:
          arrowcol:
            pipelines:
              ingest:
                nodes:
                  flight:
                    type: receiver:arrow_flight
                    config:
                      listening_addr: "127.0.0.1:32310"
                      admin_listening_addr: "127.0.0.1:32311"
                      native_quiver: true
                      catalog:
                        type: remote
                        endpoint: 'http://127.0.0.1:8817'
                  durable:
                    type: processor:durable_buffer
                  forward:
                    type: exporter:arrow_flight
                    config:
                      endpoint: 'https://mdrrahman-arrowcollector.australiaeast.arcdatadogfood.com:443'
        """;

    private static Dictionary<string, string?> Launched(string? deltaRoot)
    {
        var environment = new Dictionary<string, string?>
        {
            ["PATH"] = "path",
            ["ARROWCOL_DELTA_ROOT"] = "inherited",
            ["arrowcol_collector_limits_config"] = "{}",
        };
        WindowsLocalRuntime.SetEnvironment(environment, "identity.key", deltaRoot);
        return environment;
    }

    [Fact]
    public void ProviderEnvironmentSurvivesCollectorEnvironmentIsolation()
    {
        var environment = new Dictionary<string, string?>
        {
            ["IDENTITY_ENDPOINT"] = "http://127.0.0.1:40342/token",
            ["IMDS_ENDPOINT"] = "http://127.0.0.1:40342",
            ["ProgramData"] = @"C:\ProgramData",
            ["ARROWCOL_DELTA_ROOT"] = "inherited",
        };
        var providerEnvironment = environment.Where(pair => !pair.Key.StartsWith("ARROWCOL_")).ToArray();

        WindowsLocalRuntime.SetEnvironment(environment, "identity.key", deltaRoot: null);

        foreach (var (key, value) in providerEnvironment) Assert.Equal(value, environment[key]);
        Assert.False(environment.ContainsKey("ARROWCOL_DELTA_ROOT"));
        Assert.Equal("identity.key", environment["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"]);
    }

    [Fact]
    public void DefaultRunsThePackagedConfigWithTheDeltaEnvironment()
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-runtime-");
        try
        {
            var pinned = new List<FileStream>();
            var logged = new List<string>();
            var runtime = Path.Combine(root.FullName, WindowsLocalRuntime.RuntimeFolder);

            var config = WindowsLocalRuntime.PrepareCollectorConfig(root.FullName, runtime, null, pinned, logged.Add);

            Assert.Equal(Path.Combine(runtime, "config.sdk.yaml"), config);
            Assert.Empty(pinned);
            Assert.Empty(logged);
            Assert.False(File.Exists(Path.Combine(root.FullName, "collector.yaml")));
            Assert.Equal(new Dictionary<string, string?>
            {
                ["PATH"] = "path",
                ["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = "identity.key",
                ["ARROWCOL_DELTA_ROOT"] = "C:/arrowcol/delta",
                ["ARROWCOL_PARTITION_GRANULARITY"] = "hour",
                ["RUST_LOG"] = "warn",
            }, Launched(@"C:\arrowcol\delta"));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void CallerConfigIsCopiedUnderRootPinnedAndLogged()
    {
        var root = Directory.CreateTempSubdirectory("arrowcol-runtime-");
        var pinned = new List<FileStream>();
        try
        {
            var source = Path.Combine(root.FullName, "shared-collector.yaml");
            File.WriteAllText(source, Forwarding);
            var logged = new List<string>();

            var config = WindowsLocalRuntime.PrepareCollectorConfig(
                root.FullName, Path.Combine(root.FullName, WindowsLocalRuntime.RuntimeFolder), source, pinned, logged.Add);
            File.WriteAllText(source, "changed after start");

            Assert.Equal(Path.Combine(root.FullName, "collector.yaml"), config);
            Assert.Equal(Forwarding, File.ReadAllText(config));
            var digest = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(Forwarding)));
            Assert.Equal($"ArrowCol collector config {config} (from {source}) SHA-256 {digest}", Assert.Single(logged));
            if (OperatingSystem.IsWindows()) Assert.Throws<IOException>(() => File.WriteAllText(config, "tampered"));
            Assert.Equal(new Dictionary<string, string?>
            {
                ["PATH"] = "path",
                ["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = "identity.key",
                ["RUST_LOG"] = "warn",
            }, Launched(deltaRoot: null));
        }
        finally
        {
            foreach (var stream in pinned) stream.Dispose();
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void CallerConfigMustKeepTheFixedLoopbackListeners()
    {
        WindowsLocalRuntime.ValidateCollectorConfig(Forwarding);
        WindowsLocalRuntime.ValidateCollectorConfig(Forwarding.Replace("\"127.0.0.1:32310\"", "127.0.0.1:32310 # Flight", StringComparison.Ordinal));
        string[] invalid =
        [
            Forwarding.Replace("\"127.0.0.1:32310\"", "\"0.0.0.0:32310\"", StringComparison.Ordinal),
            Forwarding.Replace("\"127.0.0.1:32311\"", "\"${env:ADMIN:-127.0.0.1:32311}\"", StringComparison.Ordinal),
            Forwarding.Replace("bind_address:", "# bind_address:", StringComparison.Ordinal),
            Forwarding + "\n          listening_addr: 127.0.0.1:4317",
            Forwarding.Replace("'http://127.0.0.1:8817'", "'http://127.0.0.1:9817'", StringComparison.Ordinal),
        ];

        Assert.All(invalid, yaml => Assert.Throws<InvalidDataException>(() => WindowsLocalRuntime.ValidateCollectorConfig(yaml)));
    }

    [Theory]
    [InlineData("off")]
    [InlineData("error")]
    [InlineData("warn")]
    [InlineData("info")]
    [InlineData("debug")]
    [InlineData("trace")]
    public void ChildLogOverrideChangesOnlyTheChildEnvironment(string level)
    {
        var parent = Environment.GetEnvironmentVariable("RUST_LOG");
        var child = new System.Diagnostics.ProcessStartInfo().Environment;
        child["RUST_LOG"] = "module=debug";

        WindowsLocalRuntime.SetEnvironment(child, "identity.key", null, level);

        Assert.Equal(level, child["RUST_LOG"]);
        Assert.Equal(parent, Environment.GetEnvironmentVariable("RUST_LOG"));
    }

    [Theory]
    [InlineData("")]
    [InlineData("INFO")]
    [InlineData("module=debug")]
    [InlineData("verbose")]
    public void InvalidChildLogOverrideFailsBeforeChangingEnvironment(string level)
    {
        var child = new Dictionary<string, string?> { ["ARROWCOL_DELTA_ROOT"] = "original" };
        Assert.Throws<ArgumentException>(() => WindowsLocalRuntime.SetEnvironment(child, "identity.key", null, level));
        Assert.Equal("original", child["ARROWCOL_DELTA_ROOT"]);
        Assert.Single(child);
    }

    [Fact]
    public void UnsetLogOverridePreservesInheritedFilter()
    {
        var child = new Dictionary<string, string?> { ["RUST_LOG"] = "arrowcol_catalog_rust=info,warn" };
        WindowsLocalRuntime.SetEnvironment(child, "identity.key", null);
        Assert.Equal("arrowcol_catalog_rust=info,warn", child["RUST_LOG"]);
    }

    [Theory]
    [InlineData("info", "debug", true, "info")]
    [InlineData("info", "debug", false, "debug")]
    [InlineData("off", "trace", true, "off")]
    [InlineData("off", "trace", false, "trace")]
    [InlineData(null, "debug", true, "module=warn")]
    [InlineData("info", null, false, "module=warn")]
    [InlineData(null, null, true, "module=warn")]
    [InlineData(null, null, false, "module=warn")]
    public void ProcessLogLevelsAreIndependent(string? catalogLevel, string? dataflowLevel, bool catalog, string expected)
    {
        var options = new WindowsLocalRuntimeOptions(@"C:\runtime")
        {
            CatalogProcessLogLevel = catalogLevel,
            DataflowProcessLogLevel = dataflowLevel,
        };
        var parent = Environment.GetEnvironmentVariable("RUST_LOG");
        var child = new Dictionary<string, string?> { ["RUST_LOG"] = "module=warn" };
        WindowsLocalRuntime.SetEnvironment(child, "identity.key", null,
            WindowsLocalRuntime.ResolveProcessLogLevel(options, catalog));
        Assert.Equal(expected, child["RUST_LOG"]);
        Assert.Equal(parent, Environment.GetEnvironmentVariable("RUST_LOG"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void UnsetProcessLogLevelDefaultsToWarn(bool catalog)
    {
        var child = new Dictionary<string, string?>();
        WindowsLocalRuntime.SetEnvironment(child, "identity.key", null,
            WindowsLocalRuntime.ResolveProcessLogLevel(new WindowsLocalRuntimeOptions(@"C:\runtime"), catalog));
        Assert.Equal("warn", child["RUST_LOG"]);
    }

    [Theory]
    [InlineData("", "info", "CatalogProcessLogLevel")]
    [InlineData("INFO", "debug", "CatalogProcessLogLevel")]
    [InlineData("info", "module=debug", "DataflowProcessLogLevel")]
    [InlineData("info", "verbose", "DataflowProcessLogLevel")]
    public void InvalidProcessLogLevelRejectsEitherRoleBeforeSelection(string catalogLevel, string dataflowLevel, string parameter)
    {
        var options = new WindowsLocalRuntimeOptions(@"C:\runtime")
        {
            CatalogProcessLogLevel = catalogLevel,
            DataflowProcessLogLevel = dataflowLevel,
        };
        foreach (var catalog in new[] { true, false })
        {
            var error = Assert.Throws<ArgumentException>(() => WindowsLocalRuntime.ResolveProcessLogLevel(options, catalog));
            Assert.Equal(parameter, error.ParamName);
        }
    }

    [Fact]
    public void ReadyCallbackCannotCompleteAfterStartupBudgetExpires()
    {
        using var startup = new CancellationTokenSource();
        var reported = false;

        var error = Assert.Throws<OperationCanceledException>(() =>
            WindowsLocalRuntime.ReportStartupReady(phase =>
            {
                Assert.Equal("ready", phase);
                reported = true;
                startup.CancelAfter(TimeSpan.FromMilliseconds(20));
                Assert.True(startup.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)),
                    "startup budget did not expire while the ready callback was blocked");
            }, startup.Token));

        Assert.True(reported);
        Assert.Equal(startup.Token, error.CancellationToken);
    }

    [Fact]
    public void ReadyCallbackPreservesCallerCancellation()
    {
        using var caller = new CancellationTokenSource();
        using var startup = CancellationTokenSource.CreateLinkedTokenSource(caller.Token);

        var error = Assert.Throws<OperationCanceledException>(() =>
            WindowsLocalRuntime.ReportStartupReady(_ => caller.Cancel(), startup.Token));

        Assert.True(caller.IsCancellationRequested);
        Assert.Equal(startup.Token, error.CancellationToken);
    }

    [Fact]
    public async Task PreparationTimeoutReportsTheActivePhaseAndSharedBudgetBeforeLaunchingChildren()
    {
        if (!OperatingSystem.IsWindows()) return;
        var root = Directory.CreateTempSubdirectory("arrowcol-startup-budget-");
        try
        {
            var logged = new List<string>();
            var options = new WindowsLocalRuntimeOptions(root.FullName)
            {
                StartupTimeout = TimeSpan.FromMilliseconds(20),
                Log = message =>
                {
                    logged.Add(message);
                    if (logged.Count == 1) Thread.Sleep(200);
                },
            };

            var error = await Assert.ThrowsAsync<TimeoutException>(() =>
                WindowsLocalRuntime.StartAsync(options, TestContext.Current.CancellationToken));

            Assert.Contains("phase=preparation", error.Message);
            Assert.Contains("elapsed_ms=", error.Message);
            Assert.Contains("total_budget_ms=20", error.Message);
            Assert.Contains("timed out", error.Message);
            Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);
            Assert.Equal(2, logged.Count);
            Assert.EndsWith("timed out", logged[1]);
            Assert.Empty(root.EnumerateFileSystemInfos());
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }
}
