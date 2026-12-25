using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;

namespace WebsocketTest.Services
{
    // Creates a chat messaging service, simple broadcast chat to all connected clients
    public class WebSocketChatService(ILogger<WebSocketChatService> logger)
    {
        private const int MaxMessageBytes = 64 * 1024;
        private readonly ConcurrentDictionary<Guid, Client> _clients = new();

        // A WebSocket allows only one send at a time, so each client has a lock
        private sealed record Client(WebSocket Socket)
        {
            public SemaphoreSlim SendLock { get; } = new(1, 1);
        }

        public async Task DoChat(WebSocket socket, CancellationToken ct)
        {
            var id = Guid.NewGuid();
            var client = new Client(socket);
            _clients[id] = client;
            logger.LogInformation("Client {Id} connected", id);

            var buffer = new byte[4096];
            using var message = new MemoryStream();

            try
            {
                while (socket.State == WebSocketState.Open)
                {
                    var result = await socket.ReceiveAsync(buffer.AsMemory(), ct);

                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        await CloseAsync(client, WebSocketCloseStatus.NormalClosure, "Bye");
                        break;
                    }

                    if (result.MessageType != WebSocketMessageType.Text)
                    {
                        await CloseAsync(client, WebSocketCloseStatus.InvalidMessageType, "Text only");
                        break;
                    }

                    if (message.Length + result.Count > MaxMessageBytes)
                    {
                        await CloseAsync(client, WebSocketCloseStatus.MessageTooBig, "Too big");
                        break;
                    }

                    // Large messages can arrive in several frames
                    message.Write(buffer, 0, result.Count);
                    if (!result.EndOfMessage) continue;

                    var text = Encoding.UTF8.GetString(message.ToArray());
                    message.SetLength(0);

                    await BroadcastAsync($"{id.ToString()[..8]}: {text}");
                }
            }
            catch (OperationCanceledException) { }
            catch (WebSocketException ex)
            {
                logger.LogWarning("Client {Id} dropped: {Message}", id, ex.Message);
            }
            finally
            {
                _clients.TryRemove(id, out _);
                logger.LogInformation("Client {Id} disconnected", id);
            }
        }

        private Task BroadcastAsync(string text)
        {
            var bytes = Encoding.UTF8.GetBytes(text);
            return Task.WhenAll(_clients.Values.Select(c => SendAsync(c, bytes)));
        }

        private async Task SendAsync(Client client, byte[] bytes)
        {
            await client.SendLock.WaitAsync();
            try
            {
                if (client.Socket.State != WebSocketState.Open) return;

                // Don't let one slow client stall everyone for long
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await client.Socket.SendAsync(
                    bytes.AsMemory(), WebSocketMessageType.Text, true, timeout.Token);
            }
            catch (Exception ex) when (ex is WebSocketException or OperationCanceledException
                                          or ObjectDisposedException)
            {
                logger.LogWarning("Send failed: {Message}", ex.Message);
            }
            finally
            {
                client.SendLock.Release();
            }
        }

        private static async Task CloseAsync(Client client, WebSocketCloseStatus status, string reason)
        {
            await client.SendLock.WaitAsync();
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await client.Socket.CloseOutputAsync(status, reason, timeout.Token);
            }
            finally
            {
                client.SendLock.Release();
            }
        }
    }
}



