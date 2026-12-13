using System.IO.Pipes;
using System.Text;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Hydra.Service;

public class IpcServer : IDisposable
{
    private readonly ILogger<IpcServer> _logger;
    private readonly Dictionary<string, NamedPipeServerStream> _clients = new();
    private readonly SemaphoreSlim _clientsLock = new(1, 1);
    private CancellationTokenSource? _cts;
    private Task? _listenTask;
    private string _pipeName = "";

    public Func<IpcMessageReceivedEventArgs, Task>? MessageReceivedAsync;

    public IpcServer(ILogger<IpcServer> logger)
    {
        _logger = logger;
    }

    public async Task StartAsync(string pipeName, CancellationToken stoppingToken)
    {
        _pipeName = pipeName;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        _listenTask = Task.Run(async () =>
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                var pipeServer = new NamedPipeServerStream(
                    pipeName,
                    PipeDirection.InOut,
                    NamedPipeServerStream.MaxAllowedServerInstances,
                    PipeTransmissionMode.Message,
                    PipeOptions.Asynchronous | PipeOptions.WriteThrough);

                try
                {
                    _logger.LogDebug("Waiting for client connection on pipe {PipeName}...", pipeName);
                    await pipeServer.WaitForConnectionAsync(_cts.Token);

                    var clientId = Guid.NewGuid().ToString();
                    await _clientsLock.WaitAsync();
                    _clients[clientId] = pipeServer;
                    _clientsLock.Release();

                    _logger.LogInformation("Client connected: {ClientId}", clientId);

                    // Start reading from this client
                    _ = Task.Run(() => ReadClientAsync(clientId, pipeServer, _cts.Token), _cts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error accepting client connection");
                    await Task.Delay(1000, _cts.Token);
                }
            }
        }, _cts.Token);

        await Task.CompletedTask;
    }

    private async Task ReadClientAsync(string clientId, NamedPipeServerStream pipe, CancellationToken token)
    {
        var buffer = new byte[4096];
        var stringBuilder = new StringBuilder();

        try
        {
            while (!token.IsCancellationRequested && pipe.IsConnected)
            {
                int bytesRead;
                try
                {
                    bytesRead = await pipe.ReadAsync(buffer, token);
                }
                catch (IOException)
                {
                    break; // Client disconnected
                }

                if (bytesRead == 0) break;

                stringBuilder.Append(Encoding.UTF8.GetString(buffer, 0, bytesRead));

                // Process complete messages (newline-delimited JSON)
                var content = stringBuilder.ToString();
                var lines = content.Split('\n');

                // Keep the last incomplete line
                stringBuilder.Clear();
                if (!content.EndsWith('\n'))
                {
                    stringBuilder.Append(lines[^1]);
                }

                for (int i = 0; i < lines.Length - (content.EndsWith('\n') ? 0 : 1); i++)
                {
                    var line = lines[i].Trim();
                    if (string.IsNullOrEmpty(line)) continue;

                    try
                    {
                        var request = JsonConvert.DeserializeObject<IpcRequest>(line);
                        if (request != null && MessageReceivedAsync != null)
                        {
                            await MessageReceivedAsync(new IpcMessageReceivedEventArgs
                            {
                                ClientId = clientId,
                                Request = request
                            });
                        }
                    }
                    catch (JsonException ex)
                    {
                        _logger.LogWarning(ex, "Invalid JSON from client {ClientId}: {Line}", clientId, line);
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error reading from client {ClientId}", clientId);
        }
        finally
        {
            await RemoveClientAsync(clientId);
        }
    }

    public async Task SendAsync(string clientId, IpcResponse response)
    {
        await _clientsLock.WaitAsync();
        try
        {
            if (_clients.TryGetValue(clientId, out var pipe) && pipe.IsConnected)
            {
                var json = JsonConvert.SerializeObject(response) + "\n";
                var bytes = Encoding.UTF8.GetBytes(json);
                await pipe.WriteAsync(bytes);
                await pipe.FlushAsync();
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error sending to client {ClientId}", clientId);
            await RemoveClientAsync(clientId);
        }
        finally
        {
            _clientsLock.Release();
        }
    }

    public async Task BroadcastAsync(ServiceEvent evt)
    {
        await _clientsLock.WaitAsync();
        try
        {
            var json = JsonConvert.SerializeObject(new
            {
                type = "event",
                @event = evt.Type,
                timestamp = evt.Timestamp,
                data = evt.Data
            }) + "\n";

            var bytes = Encoding.UTF8.GetBytes(json);

            var deadClients = new List<string>();
            foreach (var (clientId, pipe) in _clients)
            {
                try
                {
                    if (pipe.IsConnected)
                    {
                        await pipe.WriteAsync(bytes);
                        await pipe.FlushAsync();
                    }
                    else
                    {
                        deadClients.Add(clientId);
                    }
                }
                catch
                {
                    deadClients.Add(clientId);
                }
            }

            foreach (var id in deadClients)
            {
                _clients.Remove(id);
            }
        }
        finally
        {
            _clientsLock.Release();
        }
    }

    private async Task RemoveClientAsync(string clientId)
    {
        await _clientsLock.WaitAsync();
        try
        {
            if (_clients.TryGetValue(clientId, out var pipe))
            {
                try { pipe.Dispose(); } catch { }
                _clients.Remove(clientId);
                _logger.LogInformation("Client disconnected: {ClientId}", clientId);
            }
        }
        finally
        {
            _clientsLock.Release();
        }
    }

    public async Task StopAsync()
    {
        _cts?.Cancel();

        if (_listenTask != null)
        {
            try { await _listenTask; } catch { }
        }

        await _clientsLock.WaitAsync();
        try
        {
            foreach (var pipe in _clients.Values)
            {
                try { pipe.Dispose(); } catch { }
            }
            _clients.Clear();
        }
        finally
        {
            _clientsLock.Release();
        }
    }

    public void Dispose()
    {
        StopAsync().GetAwaiter().GetResult();
        _cts?.Dispose();
    }
}