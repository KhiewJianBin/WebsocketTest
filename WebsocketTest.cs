using WebsocketTest.Routes;
using WebsocketTest.Services;

// Setup
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<WebSocketChatService>(); // Creates only one instance of this class to be used
var webApp = builder.Build();

// Config
webApp.UseDefaultFiles(new DefaultFilesOptions 
{
    DefaultFileNames = new List<string> { "index.html" } 
});
webApp.UseStaticFiles();
webApp.UseWebSockets(new WebSocketOptions
{
    KeepAliveInterval = TimeSpan.FromSeconds(30) // connections are considered still alive for 30 sec, even when no activity/response
});

// Set Routes mapping
webApp.Map("/ws", WebSocketEndpoint.HandleWebSocket);
webApp.Map("/ws/chat", WebSocketEndpoint.HandleWebSocketChat);

webApp.Run();