using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.AccessControl;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Arrowcol.Client;
using Microsoft.Win32.SafeHandles;

namespace Arrowcol.Dmv;

/// <summary>Where the local runtime keeps its state, and which catalog it serves.</summary>
/// <param name="Root">Absolute, service-owned directory on local NTFS.</param>
public sealed record WindowsLocalRuntimeOptions(string Root)
{
    /// <summary>The packaged runtime; defaults to <c>&lt;AppContext.BaseDirectory&gt;/arrowcol-runtime</c>.</summary>
    public string? RuntimeDirectory { get; init; }
    /// <summary>Datasets to register; defaults to <see cref="DmvCatalog.LoadPackaged"/>.</summary>
    public DmvCatalog? Catalog { get; init; }
    /// <summary>
    /// Absolute path of a caller-owned collector config to run instead of the packaged Flight-to-Delta
    /// <c>config.sdk.yaml</c>. It is copied to <c>&lt;Root&gt;/collector.yaml</c> and must keep the runtime's fixed
    /// loopback listeners and catalog endpoint.
    /// </summary>
    public string? CollectorConfigPath { get; init; }
    /// <summary>
    /// Catalog and signed healthcheck RUST_LOG override: off, error, warn, info, debug or trace.
    /// Null preserves inherited RUST_LOG, falling back to warn.
    /// </summary>
    public string? CatalogProcessLogLevel { get; init; }
    /// <summary>
    /// DFE collector RUST_LOG override: off, error, warn, info, debug or trace.
    /// Null preserves inherited RUST_LOG, falling back to warn.
    /// </summary>
    public string? DataflowProcessLogLevel { get; init; }
    /// <summary>Total preparation, signed catalog readiness and collector readiness budget.</summary>
    public TimeSpan StartupTimeout { get; init; } = TimeSpan.FromMinutes(3);
    /// <summary>Bound for each process to exit during <see cref="WindowsLocalRuntime.StopAsync"/>.</summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(85);
    public Action<string>? Log { get; init; }
}

/// <summary>
/// Owns a loopback ArrowCol catalog and collector on Windows: verifies the packaged executables, registers every
/// catalog table, waits for readiness and drains the collector on stop. Child processes die with the owning process.
/// </summary>
public sealed class WindowsLocalRuntime : IAsyncDisposable
{
    public const string RuntimeFolder = "arrowcol-runtime";
    private const string CatalogExe = "arrowcol-catalog-rust.exe";
    private const string DataflowExe = "arrowcol-dataflow-rust.exe";
    private const string ConfigFile = "config.sdk.yaml";
    private const string CallerConfigFile = "collector.yaml";
    private const string CatalogListen = "127.0.0.1:8817";
    private const string ReadyUrl = "http://127.0.0.1:32311/readyz";
    private const string StatusUrl = "http://127.0.0.1:32312/api/v1/status";
    private const string ShutdownUrl = "http://127.0.0.1:32312/api/v1/groups/shutdown?wait=false&timeout_secs=60";
    private static readonly int[] Ports = [8817, 32310, 32311, 32312];
    private static readonly (string Key, string Address)[] CollectorListeners =
        [("listening_addr", "127.0.0.1:32310"), ("admin_listening_addr", "127.0.0.1:32311"), ("bind_address", "127.0.0.1:32312")];
    private static readonly Regex ListenerLine = new(
        @"^[ \t]*(?<key>listening_addr|admin_listening_addr|bind_address)[ \t]*:[ \t]*(?:""(?<value>[^""]*)""|'(?<value>[^']*)'|(?<value>[^\s#]+))",
        RegexOptions.Multiline | RegexOptions.CultureInvariant);
    private static readonly Regex CatalogLine = new(
        @"^[ \t]*endpoint[ \t]*:[ \t]*(?:""http://127\.0\.0\.1:8817""|'http://127\.0\.0\.1:8817'|http://127\.0\.0\.1:8817)[ \t]*(?:#.*)?\r?$",
        RegexOptions.Multiline | RegexOptions.CultureInvariant);
    private static readonly TimeSpan Poll = TimeSpan.FromMilliseconds(500);

    private readonly WindowsLocalRuntimeOptions options;
    private readonly string root;
    private readonly HttpClient http = new(new SocketsHttpHandler { UseProxy = false }) { Timeout = TimeSpan.FromSeconds(5) };
    private readonly TaskCompletionSource completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly List<FileStream> pinned = [];
    private readonly List<BoundedLog> logs = [];
    private FileStream? ownerLock;
    private JobHandle? job;
    private Process? catalogProcess;
    private Process? dataflowProcess;
    private BoundedLog? catalogLog;
    private BoundedLog? dataflowLog;
    private string runtimeDirectory = "";
    private string keyFile = "";
    private volatile bool running;
    private volatile bool stopping;
    private bool stopped;

    /// <summary>Flight endpoint for <see cref="DmvWriteOptions"/>.</summary>
    public string Endpoint => "http://127.0.0.1:32310";
    /// <summary>The served catalog; every dataset has a <see cref="DmvDataset.ContractPath"/>.</summary>
    public DmvCatalog Catalog { get; private set; } = null!;
    /// <summary>
    /// Catalog warehouse: <c>&lt;Root&gt;/delta/&lt;catalog&gt;/&lt;schema&gt;/&lt;table&gt;</c>. The packaged collector writes
    /// here; a caller collector config writes wherever its exporters point.
    /// </summary>
    public string DeltaRoot { get; private set; } = "";
    /// <summary>Completes after a clean stop; faults if a process exits unexpectedly or the drain fails.</summary>
    public Task Completion => completion.Task;

    private WindowsLocalRuntime(WindowsLocalRuntimeOptions options)
    {
        this.options = options;
        root = Path.GetFullPath(options.Root);
    }

    public static async Task<WindowsLocalRuntime> StartAsync(
        WindowsLocalRuntimeOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException("The ArrowCol local runtime requires Windows.");
        if (string.IsNullOrWhiteSpace(options.Root) || !Path.IsPathFullyQualified(options.Root))
            throw new ArgumentException("Root must be an absolute path.", nameof(options));
        if (options.StartupTimeout <= TimeSpan.Zero || options.DrainTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "Timeouts must be positive.");
        if (options.CollectorConfigPath is { } config && (string.IsNullOrWhiteSpace(config) || !Path.IsPathFullyQualified(config)))
            throw new ArgumentException("CollectorConfigPath must be an absolute path.", nameof(options));
        _ = ResolveProcessLogLevel(options, catalog: true);
        var runtime = new WindowsLocalRuntime(options);
        try
        {
            await runtime.StartCoreAsync(cancellationToken).ConfigureAwait(false);
            return runtime;
        }
        catch
        {
            runtime.Release();
            throw;
        }
    }

    [SupportedOSPlatform("windows")]
    private async Task StartCoreAsync(CancellationToken cancellationToken)
    {
        using var startup = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        startup.CancelAfter(options.StartupTimeout);
        var elapsed = Stopwatch.StartNew();
        var phase = "preparation";
        void SetPhase(string value)
        {
            phase = value;
            options.Log?.Invoke(StartupDiagnostic(phase, elapsed.Elapsed, options.StartupTimeout));
        }
        SetPhase(phase);
        try
        {
            startup.Token.ThrowIfCancellationRequested();
            await StartProcessesAsync(startup.Token, cancellationToken, SetPhase).ConfigureAwait(false);
        }
        catch (Exception error) when (error is TimeoutException or OperationCanceledException &&
            startup.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            var message = StartupDiagnostic(phase, elapsed.Elapsed, options.StartupTimeout) + " timed out";
            options.Log?.Invoke(message);
            throw new TimeoutException($"{message}. {error.Message}", error);
        }
    }

    internal static string StartupDiagnostic(string phase, TimeSpan elapsed, TimeSpan budget) =>
        $"ArrowCol startup phase={phase} elapsed_ms={elapsed.TotalMilliseconds:F0} total_budget_ms={budget.TotalMilliseconds:F0}";

    internal static void ReportStartupReady(Action<string> setPhase, CancellationToken startup)
    {
        setPhase("ready");
        startup.ThrowIfCancellationRequested();
    }

    [SupportedOSPlatform("windows")]
    private async Task StartProcessesAsync(CancellationToken startup, CancellationToken caller, Action<string> setPhase)
    {
        Directory.CreateDirectory(root);
        RejectReparsePoint(root);
        ownerLock = AcquireOwner(Path.Combine(root, "owner.lock"));
        runtimeDirectory = Path.GetFullPath(options.RuntimeDirectory ?? Path.Combine(AppContext.BaseDirectory, RuntimeFolder));
        VerifyRuntime();
        var state = Prepare("state");
        var ddl = Prepare("ddl");
        var contracts = Prepare("contracts");
        var logDirectory = Prepare("logs");
        DeltaRoot = Prepare("delta");
        var collectorConfig = PrepareCollectorConfig(root, runtimeDirectory, options.CollectorConfigPath, pinned, options.Log);
        keyFile = EnsureKey(Path.Combine(root, "identity.key"));
        foreach (var port in Ports) EnsurePortFree(port);

        Catalog = (options.Catalog ?? DmvCatalog.LoadPackaged()).CompileMissingContracts(contracts);
        foreach (var stale in Directory.EnumerateFiles(ddl, "*.sql")) File.Delete(stale);
        foreach (var dataset in Catalog.Datasets)
            File.WriteAllText(Path.Combine(ddl, dataset.Id + ".sql"), dataset.Ddl, new UTF8Encoding(false));
        startup.ThrowIfCancellationRequested();

        setPhase("catalog_signed_readiness");
        job = JobHandle.Create();
        catalogLog = OpenLog(Path.Combine(logDirectory, "catalog.log"));
        dataflowLog = OpenLog(Path.Combine(logDirectory, "dataflow.log"));
        catalogProcess = Launch(CatalogExe, catalogLog, DeltaRoot, ResolveProcessLogLevel(options, catalog: true),
            "--listen", CatalogListen, "--warehouse-root", new Uri(DeltaRoot).AbsoluteUri, "--state-dir", state,
            "--ddl-dir", ddl, "--ddl-auth-mode", "signed_identity", "--ingestion-layout", "--shutdown-on-stdin-eof");
        await WaitReadyAsync(catalogProcess, catalogLog, "catalog", CatalogHealthyAsync, startup, caller)
            .ConfigureAwait(false);
        setPhase("collector_readiness");
        // The Delta variables configure the packaged collector's Delta exporter; a caller config owns its exporters.
        dataflowProcess = Launch(DataflowExe, dataflowLog, options.CollectorConfigPath is null ? DeltaRoot : null,
            ResolveProcessLogLevel(options, catalog: false),
            "--config", collectorConfig);
        await WaitReadyAsync(dataflowProcess, dataflowLog, "collector", async token =>
            await OkAsync(ReadyUrl, token).ConfigureAwait(false) && await OkAsync(StatusUrl, token).ConfigureAwait(false),
            startup, caller).ConfigureAwait(false);
        ReportStartupReady(setPhase, startup);
        running = true;
        foreach (var (process, name, log) in new[] { (catalogProcess, "catalog", catalogLog), (dataflowProcess, "collector", dataflowLog) })
            process.Exited += (_, _) => Unexpected(process, name, log);
        foreach (var (process, name, log) in new[] { (catalogProcess, "catalog", catalogLog), (dataflowProcess, "collector", dataflowLog) })
            if (process.HasExited) Unexpected(process, name, log);
        options.Log?.Invoke(options.CollectorConfigPath is null
            ? $"ArrowCol runtime ready at {Endpoint} with {Catalog.Datasets.Count} tables under {DeltaRoot}"
            : $"ArrowCol runtime ready at {Endpoint} with {Catalog.Datasets.Count} tables using collector config {collectorConfig}");
    }

    /// <summary>
    /// Drains the collector through its exporters (to Delta with the packaged config), then the catalog, each bounded
    /// by the drain timeout. Stop producers first. Throws <see cref="ArrowcolException"/> if either process does not
    /// exit cleanly; the processes are gone either way.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (stopped) return;
            stopping = true;
            var failures = new List<string>();
            try
            {
                if (dataflowProcess is { HasExited: false })
                {
                    try
                    {
                        using var response = await http.PostAsync(ShutdownUrl, null, cancellationToken).ConfigureAwait(false);
                        if (response.StatusCode != HttpStatusCode.Accepted)
                            failures.Add($"collector shutdown returned HTTP {(int)response.StatusCode}");
                    }
                    catch (Exception error) when (error is HttpRequestException or TaskCanceledException && !cancellationToken.IsCancellationRequested)
                    {
                        failures.Add($"collector shutdown request failed: {error.Message}");
                    }
                }
                await ExitAsync(dataflowProcess, dataflowLog, "collector", failures, cancellationToken).ConfigureAwait(false);
                if (catalogProcess is { HasExited: false }) catalogProcess.StandardInput.Close();
                await ExitAsync(catalogProcess, catalogLog, "catalog", failures, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                stopped = true;
                Release();
            }
            if (failures.Count > 0)
            {
                var error = new ArrowcolException($"ArrowCol runtime did not drain cleanly: {string.Join("; ", failures)}");
                completion.TrySetException(error);
                throw error;
            }
            completion.TrySetResult();
        }
        finally
        {
            gate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopAsync().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            options.Log?.Invoke(error.Message);
        }
        gate.Dispose();
        http.Dispose();
    }

    private void Unexpected(Process process, string name, BoundedLog log)
    {
        if (!running || stopping) return;
        var error = new ArrowcolException($"ArrowCol {name} exited unexpectedly with code {process.ExitCode}{log.Tail()}");
        options.Log?.Invoke(error.Message);
        completion.TrySetException(error);
    }

    private async Task ExitAsync(Process? process, BoundedLog? log, string name, List<string> failures, CancellationToken cancellationToken)
    {
        if (process is null) return;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(options.DrainTimeout);
        try
        {
            await process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            failures.Add($"{name} did not exit within {options.DrainTimeout.TotalSeconds:0}s{log?.Tail()}");
            return;
        }
        if (process.ExitCode != 0) failures.Add($"{name} exited with code {process.ExitCode}{log?.Tail()}");
    }

    [SupportedOSPlatform("windows")]
    private Process Launch(string executable, BoundedLog log, string? deltaRoot, string? logLevel, params string[] arguments)
    {
        var info = new ProcessStartInfo(Path.Combine(runtimeDirectory, executable))
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            WorkingDirectory = root,
        };
        foreach (var argument in arguments) info.ArgumentList.Add(argument);
        SetEnvironment(info.Environment, keyFile, deltaRoot, logLevel);
        var process = new Process { StartInfo = info, EnableRaisingEvents = true };
        process.OutputDataReceived += (_, line) => log.Write(line.Data);
        process.ErrorDataReceived += (_, line) => log.Write(line.Data);
        process.Start();
        try
        {
            job!.Assign(process);
        }
        catch
        {
            process.Kill();
            process.Dispose();
            throw;
        }
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return process;
    }

    private static async Task WaitReadyAsync(
        Process process, BoundedLog log, string name, Func<CancellationToken, Task<bool>> probe,
        CancellationToken startup, CancellationToken caller)
    {
        while (true)
        {
            if (process.HasExited)
                throw new ArrowcolException($"ArrowCol {name} exited during startup with code {process.ExitCode}{log.Tail()}");
            try
            {
                if (await probe(startup).ConfigureAwait(false)) return;
                await Task.Delay(Poll, startup).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (startup.IsCancellationRequested && !caller.IsCancellationRequested)
            {
                throw new TimeoutException($"ArrowCol {name} did not become ready{log.Tail()}");
            }
        }
    }

    [SupportedOSPlatform("windows")]
    private async Task<bool> CatalogHealthyAsync(CancellationToken cancellationToken)
    {
        var info = new ProcessStartInfo(Path.Combine(runtimeDirectory, CatalogExe))
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var argument in new[] { "--listen", CatalogListen, "--ddl-auth-mode", "signed_identity", "--healthcheck" })
            info.ArgumentList.Add(argument);
        info.Environment["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = keyFile;
        SetProcessLogLevel(info.Environment, ResolveProcessLogLevel(options, catalog: true));
        using var check = new Process { StartInfo = info };
        check.OutputDataReceived += (_, _) => { };
        check.ErrorDataReceived += (_, _) => { };
        check.Start();
        job!.Assign(check);
        check.BeginOutputReadLine();
        check.BeginErrorReadLine();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        try
        {
            await check.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            check.Kill();
            if (cancellationToken.IsCancellationRequested) throw;
            return false;
        }
        return check.ExitCode == 0;
    }

    private async Task<bool> OkAsync(string url, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await http.GetAsync(url, cancellationToken).ConfigureAwait(false);
            return response.StatusCode == HttpStatusCode.OK;
        }
        catch (Exception error) when (error is HttpRequestException or TaskCanceledException && !cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>
    /// Replaces inherited <c>ARROWCOL_*</c> variables with the key file and, when <paramref name="deltaRoot"/> is set,
    /// the Delta root and hourly ingestion partitioning.
    /// </summary>
    internal static void SetEnvironment(
        IDictionary<string, string?> environment, string keyFile, string? deltaRoot, string? childProcessLogLevel = null)
    {
        ValidateProcessLogLevel(childProcessLogLevel, nameof(childProcessLogLevel));
        foreach (var name in environment.Keys.Where(key => key.StartsWith("ARROWCOL_", StringComparison.OrdinalIgnoreCase)).ToList())
            environment.Remove(name);
        environment["ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE"] = keyFile;
        if (deltaRoot is not null)
        {
            environment["ARROWCOL_DELTA_ROOT"] = deltaRoot.Replace('\\', '/');
            environment["ARROWCOL_PARTITION_GRANULARITY"] = "hour";
        }
        SetProcessLogLevel(environment, childProcessLogLevel);
    }

    private static void SetProcessLogLevel(IDictionary<string, string?> environment, string? level)
    {
        if (level is not null) environment["RUST_LOG"] = level;
        else if (!environment.ContainsKey("RUST_LOG")) environment["RUST_LOG"] = "warn";
    }

    internal static string? ResolveProcessLogLevel(WindowsLocalRuntimeOptions options, bool catalog)
    {
        ValidateProcessLogLevel(options.CatalogProcessLogLevel, nameof(options.CatalogProcessLogLevel));
        ValidateProcessLogLevel(options.DataflowProcessLogLevel, nameof(options.DataflowProcessLogLevel));
        return catalog ? options.CatalogProcessLogLevel : options.DataflowProcessLogLevel;
    }

    private static void ValidateProcessLogLevel(string? level, string name)
    {
        if (level is not (null or "off" or "error" or "warn" or "info" or "debug" or "trace"))
            throw new ArgumentException($"{name} must be off, error, warn, info, debug or trace.", name);
    }

    /// <summary>
    /// Returns the collector config to run: the verified packaged config, or the caller's config copied under
    /// <paramref name="root"/>, held open against writes, checked and logged with its SHA-256.
    /// </summary>
    internal static string PrepareCollectorConfig(
        string root, string runtimeDirectory, string? callerConfig, List<FileStream> pinned, Action<string>? log)
    {
        if (callerConfig is null) return Path.Combine(runtimeDirectory, ConfigFile);
        var path = Path.Combine(root, CallerConfigFile);
        if (File.Exists(path)) RejectReparsePoint(path);
        File.Copy(callerConfig, path, overwrite: true);
        var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        pinned.Add(stream);
        var bytes = new byte[stream.Length];
        stream.ReadExactly(bytes);
        ValidateCollectorConfig(Encoding.UTF8.GetString(bytes));
        log?.Invoke($"ArrowCol collector config {path} (from {callerConfig}) SHA-256 {Convert.ToHexString(SHA256.HashData(bytes))}");
        return path;
    }

    /// <summary>
    /// Requires the fixed loopback listeners and catalog endpoint that readiness, <see cref="Endpoint"/> and shutdown
    /// use. Expects block-style YAML with literal values; the collector validates everything else when it starts.
    /// </summary>
    internal static void ValidateCollectorConfig(string yaml)
    {
        var listeners = ListenerLine.Matches(yaml).Select(match => (Key: match.Groups["key"].Value, Address: match.Groups["value"].Value)).ToList();
        foreach (var (key, address) in CollectorListeners)
        {
            var found = listeners.Where(listener => listener.Key == key).Select(listener => listener.Address).ToList();
            if (found is not [var only] || only != address)
                throw new InvalidDataException(
                    $"Collector config must set {key}: {address} exactly once; found {(found.Count == 0 ? "none" : string.Join(", ", found))}");
        }
        if (!CatalogLine.IsMatch(yaml))
            throw new InvalidDataException($"Collector config must use the runtime catalog, endpoint: http://{CatalogListen}");
    }

    private void VerifyRuntime()
    {
        RejectReparsePoint(runtimeDirectory);
        var path = Path.Combine(runtimeDirectory, "runtime.json");
        if (!File.Exists(path))
            throw new FileNotFoundException("The ArrowCol Windows runtime is missing; reference Rust.Playground from a Windows x64 project.", path);
        var manifest = JsonSerializer.Deserialize<RuntimeManifest>(File.ReadAllBytes(path), DmvCatalog.Json);
        if (manifest is not { Version: 1, Files: { } files } || !new[] { CatalogExe, DataflowExe, ConfigFile }.All(files.ContainsKey))
            throw new InvalidDataException($"Unsupported ArrowCol runtime manifest {path}");
        foreach (var (name, digest) in files)
        {
            if (Path.GetFileName(name) != name) throw new InvalidDataException($"Invalid runtime file name {name}");
            var file = Path.Combine(runtimeDirectory, name);
            RejectReparsePoint(file);
            // Hold each verified file open without write or delete sharing so it cannot change before it runs.
            var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.Read);
            pinned.Add(stream);
            if (!string.Equals(Convert.ToHexString(SHA256.HashData(stream)), digest, StringComparison.OrdinalIgnoreCase))
                throw new InvalidDataException($"ArrowCol runtime file {name} does not match its SHA-256 in runtime.json");
        }
    }

    private string Prepare(string name)
    {
        var path = Path.Combine(root, name);
        Directory.CreateDirectory(path);
        RejectReparsePoint(path);
        return path;
    }

    private static void RejectReparsePoint(string path)
    {
        if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0)
            throw new IOException($"{path} is a reparse point; use a real local directory.");
    }

    private static FileStream AcquireOwner(string path)
    {
        try
        {
            var stream = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None, 1, FileOptions.DeleteOnClose);
            stream.Write(Encoding.ASCII.GetBytes(Environment.ProcessId.ToString(System.Globalization.CultureInfo.InvariantCulture)));
            stream.Flush();
            return stream;
        }
        catch (IOException error)
        {
            throw new IOException($"Another ArrowCol runtime owns {Path.GetDirectoryName(path)}.", error);
        }
    }

    [SupportedOSPlatform("windows")]
    private static string EnsureKey(string path)
    {
        if (File.Exists(path))
        {
            RejectReparsePoint(path);
            var existing = File.ReadAllText(path, Encoding.ASCII).TrimEnd('\r', '\n');
            if (existing.Length < 64 || !existing.All(Uri.IsHexDigit))
                throw new InvalidDataException($"{path} is not a 32-byte hex identity key; delete it to start over.");
            return path;
        }
        var security = new FileSecurity();
        security.SetAccessRuleProtection(isProtected: true, preserveInheritance: false);
        foreach (var identity in new IdentityReference[]
        {
            WindowsIdentity.GetCurrent().User!,
            new SecurityIdentifier(WellKnownSidType.LocalSystemSid, null),
            new SecurityIdentifier(WellKnownSidType.BuiltinAdministratorsSid, null),
        })
            security.AddAccessRule(new FileSystemAccessRule(identity, FileSystemRights.FullControl, AccessControlType.Allow));
        using var stream = new FileInfo(path).Create(FileMode.CreateNew, FileSystemRights.FullControl, FileShare.None, 4096, FileOptions.None, security);
        stream.Write(Encoding.ASCII.GetBytes(Convert.ToHexString(RandomNumberGenerator.GetBytes(32)).ToLowerInvariant()));
        return path;
    }

    private static void EnsurePortFree(int port)
    {
        var listener = new TcpListener(IPAddress.Loopback, port);
        try
        {
            listener.Start();
        }
        catch (SocketException error)
        {
            throw new IOException($"127.0.0.1:{port} is in use; stop the process that owns it before starting ArrowCol.", error);
        }
        finally
        {
            listener.Stop();
        }
    }

    private BoundedLog OpenLog(string path)
    {
        var log = new BoundedLog(path);
        logs.Add(log);
        return log;
    }

    private void Release()
    {
        running = false;
        stopping = true;
        foreach (var process in new[] { dataflowProcess, catalogProcess })
        {
            if (process is null) continue;
            try
            {
                if (!process.HasExited) process.Kill(entireProcessTree: true);
            }
            catch (InvalidOperationException)
            {
            }
            process.Dispose();
        }
        dataflowProcess = catalogProcess = null;
        job?.Dispose();
        job = null;
        foreach (var stream in pinned) stream.Dispose();
        pinned.Clear();
        foreach (var log in logs) log.Dispose();
        logs.Clear();
        ownerLock?.Dispose();
        ownerLock = null;
    }

    private sealed record RuntimeManifest(int Version, Dictionary<string, string>? Files);

    internal sealed class BoundedLog(string path, long limit = BoundedLog.DefaultLimit) : IDisposable
    {
        internal const long DefaultLimit = 1024L * 1024 * 1024;
        private static readonly Regex AnsiStyle = new(
            @"\x1B\[[0-9;:]*m", RegexOptions.CultureInvariant | RegexOptions.NonBacktracking);
        private readonly Queue<string> tail = new();
        private StreamWriter? writer = Open(path);
        private static StreamWriter Open(string path) =>
            new(new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.Read), new UTF8Encoding(false)) { AutoFlush = true };

        public void Write(string? line)
        {
            if (line is null) return;
            line = AnsiStyle.Replace(line, "");
            lock (tail)
            {
                if (writer is null) return;
                if (tail.Count == 20) tail.Dequeue();
                tail.Enqueue(line);
                writer.WriteLine(line);
                if (writer.BaseStream.Length < limit) return;
                writer.Dispose();
                File.Move(path, path + ".1", overwrite: true);
                writer = Open(path);
            }
        }

        public string Tail()
        {
            lock (tail) return tail.Count == 0 ? "" : $"; last output:{Environment.NewLine}{string.Join(Environment.NewLine, tail)}";
        }

        public void Dispose()
        {
            lock (tail)
            {
                writer?.Dispose();
                writer = null;
            }
        }
    }

    private sealed class JobHandle : SafeHandleZeroOrMinusOneIsInvalid
    {
        private const uint KillOnJobClose = 0x2000;
        private const int ExtendedLimitInformation = 9;

        private JobHandle() : base(ownsHandle: true)
        {
        }

        public static JobHandle Create()
        {
            var job = CreateJobObjectW(IntPtr.Zero, null);
            if (job.IsInvalid) throw new Win32Exception();
            var limits = new ExtendedLimits { Basic = new BasicLimits { LimitFlags = KillOnJobClose } };
            if (!SetInformationJobObject(job, ExtendedLimitInformation, ref limits, (uint)Marshal.SizeOf<ExtendedLimits>()))
            {
                var error = new Win32Exception();
                job.Dispose();
                throw error;
            }
            return job;
        }

        public void Assign(Process process)
        {
            if (!AssignProcessToJobObject(this, process.Handle)) throw new Win32Exception();
        }

        protected override bool ReleaseHandle() => CloseHandle(handle);

        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
        private static extern JobHandle CreateJobObjectW(IntPtr attributes, string? name);
        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool SetInformationJobObject(JobHandle job, int infoClass, ref ExtendedLimits info, uint length);
        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool AssignProcessToJobObject(JobHandle job, IntPtr process);
        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool CloseHandle(IntPtr handle);

        [StructLayout(LayoutKind.Sequential)]
        private struct BasicLimits
        {
            public long PerProcessUserTimeLimit;
            public long PerJobUserTimeLimit;
            public uint LimitFlags;
            public nuint MinimumWorkingSetSize;
            public nuint MaximumWorkingSetSize;
            public uint ActiveProcessLimit;
            public nuint Affinity;
            public uint PriorityClass;
            public uint SchedulingClass;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct ExtendedLimits
        {
            public BasicLimits Basic;
            public ulong ReadOperationCount, WriteOperationCount, OtherOperationCount;
            public ulong ReadTransferCount, WriteTransferCount, OtherTransferCount;
            public nuint ProcessMemoryLimit, JobMemoryLimit, PeakProcessMemoryUsed, PeakJobMemoryUsed;
        }
    }
}
