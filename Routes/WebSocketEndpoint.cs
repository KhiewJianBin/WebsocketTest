using System.Net.WebSockets;
using System.Text;
using WebsocketTest.Services;

namespace WebsocketTest.Routes
{
    public static class WebSocketEndpoint
    {
        // Handles connection request to websocket endpoint - root
        // Sends a welcome message and then closes the connection
        public static async Task HandleWebSocket(HttpContext context, IHostApplicationLifetime lifetime)
        {
            // Check if connection type is websocket, otherwise return error
            if (!context.WebSockets.IsWebSocketRequest)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                await context.Response.WriteAsync("Error: your connection is not a WebSocket");
                return;
            }

            using var socket = await context.WebSockets.AcceptWebSocketAsync();

            byte[] responseMessage;

            // Send a basic welcome message
            responseMessage = Encoding.UTF8.GetBytes("Successfully connected to this server's Websocket");
            await socket.SendAsync(responseMessage, WebSocketMessageType.Text, endOfMessage: true, lifetime.ApplicationStopping);

            // Send a close Connection message
            responseMessage = Encoding.UTF8.GetBytes("Closing connection to this server's Websocket");
            await socket.SendAsync(responseMessage, WebSocketMessageType.Text, endOfMessage: true, lifetime.ApplicationStopping);

            // Close Connection
            await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Done", lifetime.ApplicationStopping);
        }


        // Handles connection request to websocket endpoint - chat
        public static async Task HandleWebSocketChat(HttpContext context, WebSocketChatService chat, IHostApplicationLifetime lifetime)
        {
            // Check if connection type is websocket, otherwise return error
            if (!context.WebSockets.IsWebSocketRequest)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                await context.Response.WriteAsync("Error: your connection is not a WebSocket");
                return;
            }

            using var socket = await context.WebSockets.AcceptWebSocketAsync();

            // Do For until cancelation token is triggered - on connection abort or server webapp stop
            using (var cts = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted, lifetime.ApplicationStopping))
            {
                // Another class will handle the connections websocket
                await chat.DoChat(socket, cts.Token);
            }
        }
    }
}
