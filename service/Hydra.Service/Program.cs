using Hydra.Service;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using System.Runtime.InteropServices;

// Handle self-install / self-uninstall
if (args.Length > 0)
{
    switch (args[0].ToLowerInvariant())
    {
        case "--install":
        case "-i":
            InstallService();
            return;
        case "--uninstall":
        case "-u":
            UninstallService();
            return;
    }
}

var builder = Host.CreateApplicationBuilder(args);

// Windows Service configuration
builder.Services.AddWindowsService(options =>
{
    options.ServiceName = "HYDRA";
});

// Configuration
builder.Configuration
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("config.json", optional: true, reloadOnChange: true)
    .AddJsonFile($"config.{Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT")}.json", optional: true);

// Logging
builder.Logging.ClearProviders();
builder.Logging.AddEventLog(options =>
{
    options.SourceName = "HYDRA";
    options.LogName = "Application";
});
builder.Logging.AddConsole();
builder.Logging.SetMinimumLevel(LogLevel.Information);

// Services
builder.Services.AddSingleton<IpcServer>();
builder.Services.AddSingleton<CommandRouter>();
builder.Services.AddSingleton<EventPublisher>();
builder.Services.AddSingleton<ICommandHandler, FileCommands>();
builder.Services.AddSingleton<ICommandHandler, ProcessCommands>();
builder.Services.AddSingleton<ICommandHandler, RegistryCommands>();
builder.Services.AddSingleton<ICommandHandler, PowerCommands>();
builder.Services.AddSingleton<ICommandHandler, AudioCommands>();
builder.Services.AddSingleton<ICommandHandler, WindowCommands>();
builder.Services.AddSingleton<ICommandHandler, SystemCommands>();
builder.Services.AddSingleton<ICommandHandler, NetworkCommands>();
builder.Services.AddSingleton<ICommandHandler, InputCommands>();
builder.Services.AddSingleton<ICommandHandler, MediaCommands>();

builder.Services.AddHostedService<HydraService>();

var host = builder.Build();
await host.RunAsync();

const int SC_MANAGER_ALL_ACCESS = 0xF003F;
const int SERVICE_ALL_ACCESS = 0xF01FF;
const int SERVICE_WIN32_OWN_PROCESS = 0x00000010;
const int SERVICE_AUTO_START = 0x00000002;
const int SERVICE_ERROR_NORMAL = 0x00000001;
const int DELETE = 0x00010000;

void InstallService()
{
    var exePath = Path.GetFullPath(AppContext.BaseDirectory + "Hydra.Service.exe");
    var scm = OpenSCManager(null, null, SC_MANAGER_ALL_ACCESS);
    if (scm == IntPtr.Zero) { Console.WriteLine("Failed to open SCM. Run as administrator."); return; }
    try
    {
        var svc = CreateService(scm, "HYDRA", "HYDRA",
            SERVICE_ALL_ACCESS, SERVICE_WIN32_OWN_PROCESS, SERVICE_AUTO_START, SERVICE_ERROR_NORMAL,
            exePath, null, null, null, null, null);
        if (svc == IntPtr.Zero) { Console.WriteLine($"Failed to create service: {Marshal.GetLastWin32Error()}"); return; }
        CloseServiceHandle(svc);
        Console.WriteLine("Service 'HYDRA' installed successfully.");
    }
    finally { CloseServiceHandle(scm); }
}

void UninstallService()
{
    var scm = OpenSCManager(null, null, SC_MANAGER_ALL_ACCESS);
    if (scm == IntPtr.Zero) { Console.WriteLine("Failed to open SCM. Run as administrator."); return; }
    try
    {
        var svc = OpenService(scm, "HYDRA", DELETE);
        if (svc == IntPtr.Zero) { Console.WriteLine($"Service not found: {Marshal.GetLastWin32Error()}"); return; }
        if (!DeleteService(svc)) { Console.WriteLine($"Failed to delete service: {Marshal.GetLastWin32Error()}"); return; }
        Console.WriteLine("Service 'HYDRA' uninstalled successfully.");
    }
    finally { CloseServiceHandle(scm); }
}

[DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
static extern IntPtr OpenSCManager(string lpMachineName, string lpDatabaseName, int dwDesiredAccess);

[DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
static extern IntPtr CreateService(IntPtr hSCManager, string lpServiceName, string lpDisplayName,
    int dwDesiredAccess, int dwServiceType, int dwStartType, int dwErrorControl,
    string lpBinaryPathName, string lpLoadOrderGroup, string lpdwTagId,
    string lpDependencies, string lpServiceStartName, string lpPassword);

[DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
static extern IntPtr OpenService(IntPtr hSCManager, string lpServiceName, int dwDesiredAccess);

[DllImport("advapi32.dll", SetLastError = true)]
static extern bool DeleteService(IntPtr hService);

[DllImport("advapi32.dll", SetLastError = true)]
static extern bool CloseServiceHandle(IntPtr hSCObject);
