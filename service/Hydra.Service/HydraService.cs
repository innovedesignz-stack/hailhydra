using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Newtonsoft.Json.Linq;

namespace Hydra.Service;

public class HydraService : BackgroundService
{
    private readonly ILogger<HydraService> _logger;
    private readonly IpcServer _ipcServer;
    private readonly EventPublisher _eventPublisher;
    private readonly CommandRouter _router;
    private readonly IConfiguration _config;

    public HydraService(
        ILogger<HydraService> logger,
        IpcServer ipcServer,
        EventPublisher eventPublisher,
        CommandRouter router,
        IConfiguration config)
    {
        _logger = logger;
        _ipcServer = ipcServer;
        _eventPublisher = eventPublisher;
        _router = router;
        _config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("HYDRA Service starting...");

        // Start named pipe server
        var pipeName = _config["Service:PipeName"] ?? "HYDRA_IPC";
        await _ipcServer.StartAsync(pipeName, stoppingToken);

        // Subscribe to client messages
        _ipcServer.MessageReceivedAsync = OnMessageReceivedAsync;

        // Publish startup event
        await _eventPublisher.PublishAsync(new ServiceEvent
        {
            Type = "service.started",
            Timestamp = DateTimeOffset.UtcNow,
            Data = new { version = "5.0.0", pid = Process.GetCurrentProcess().Id }
        });

        _logger.LogInformation("HYDRA Service started. Pipe: {PipeName}", pipeName);

        // Keep running until cancellation
        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown
        }
        finally
        {
            _ipcServer.MessageReceivedAsync = null;
            await _ipcServer.StopAsync();
            await _eventPublisher.PublishAsync(new ServiceEvent
            {
                Type = "service.stopped",
                Timestamp = DateTimeOffset.UtcNow,
                Data = new { }
            });
            _logger.LogInformation("HYDRA Service stopped.");
        }
    }

    private async Task OnMessageReceivedAsync(IpcMessageReceivedEventArgs e)
    {
        var request = e.Request;
        var response = new IpcResponse { Id = request.Id, Type = "response" };

        try
        {
            _logger.LogDebug("Received command: {Command} (id: {Id})", request.Command, request.Id);

            // Check if command requires approval
            var requiresApproval = _router.RequiresApproval(request.Command);
            if (requiresApproval && !request.Approved)
            {
                // Send approval needed event to all connected clients
                await _eventPublisher.PublishAsync(new ServiceEvent
                {
                    Type = "approval.needed",
                    Timestamp = DateTimeOffset.UtcNow,
                    Data = new
                    {
                        requestId = request.Id,
                        command = request.Command,
                        payload = request.Payload,
                        summary = _router.GetApprovalSummary(request.Command, request.Payload)
                    }
                });

                response.Success = false;
                response.Error = "APPROVAL_REQUIRED";
                response.Data = new { requestId = request.Id };
                await _ipcServer.SendAsync(e.ClientId, response);
                return;
            }

            // Execute command
            var result = await _router.ExecuteAsync(request.Command, request.Payload, stoppingToken: CancellationToken.None);

            response.Success = true;
            response.Data = result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Command {Command} failed", request.Command);
            response.Success = false;
            response.Error = ex.Message;
        }

        await _ipcServer.SendAsync(e.ClientId, response);
    }
}

public class ServiceEvent
{
    public string Type { get; set; } = "";
    public DateTimeOffset Timestamp { get; set; }
    public object? Data { get; set; }
}

public class IpcRequest
{
    public string Id { get; set; } = Guid.NewGuid().ToString();
    public string Type { get; set; } = "request";
    public string Command { get; set; } = "";
    public JObject? Payload { get; set; }
    public bool Approved { get; set; }
}

public class IpcResponse
{
    public string Id { get; set; } = "";
    public string Type { get; set; } = "response";
    public bool Success { get; set; }
    public object? Data { get; set; }
    public string? Error { get; set; }
}

public class IpcMessageReceivedEventArgs : EventArgs
{
    public string ClientId { get; set; } = "";
    public IpcRequest Request { get; set; } = new();
}