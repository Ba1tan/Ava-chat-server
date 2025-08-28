using System.Net;
using System.Net.Sockets;

namespace Server;

class Program
{
    static async Task Main(string[] args)
    {
        var address = IPAddress.Parse(ChatServer.Host);
        ChatServer.ServerSocket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);

        // Enable socket reuse for Linux compatibility
        ChatServer.ServerSocket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);

        ChatServer.ServerSocket.Bind(new IPEndPoint(address, ChatServer.Port));
        ChatServer.ServerSocket.Listen(100);

        Console.WriteLine($"Server has been started on {ChatServer.Host}:{ChatServer.Port}");
        Console.WriteLine("Waiting for connections...");
        Console.WriteLine("Press Ctrl+C to stop the server");

        // MEMORY ADDITION: Track memory usage
        var lastMemoryReport = DateTime.MinValue;

        // Handle graceful shutdown
        Console.CancelKeyPress += (sender, e) =>
        {
            e.Cancel = true;
            ChatServer.Stop();
        };

        try
        {
            while (ChatServer.IsRunning)
            {
                // MEMORY ADDITION: Report memory usage every 5 minutes
                if (DateTime.Now - lastMemoryReport > TimeSpan.FromMinutes(5))
                {
                    var memoryUsage = GC.GetTotalMemory(false);
                    Console.WriteLine($"[MEMORY] Server memory usage: {memoryUsage:N0} bytes, Active users: {ChatServer.UserCount}");
                    lastMemoryReport = DateTime.Now;

                    // Force cleanup if memory usage is high
                    if (memoryUsage > 500 * 1024 * 1024) // > 500MB
                    {
                        Console.WriteLine($"[MEMORY] High memory usage detected, forcing garbage collection");
                        GC.Collect();
                        GC.WaitForPendingFinalizers();
                        GC.Collect();
                        var afterGC = GC.GetTotalMemory(true);
                        Console.WriteLine($"[MEMORY] After cleanup: {afterGC:N0} bytes");
                    }
                }

                var clientSocket = await AcceptAsync(ChatServer.ServerSocket);
                Console.WriteLine($"New connection: {clientSocket.RemoteEndPoint}");

                // Handle client asynchronously without blocking
                _ = Task.Run(() => new User(clientSocket));
            }
        }
        catch (ObjectDisposedException)
        {
            // Expected when server is shutting down
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Server error: {ex.Message}");
        }

        Console.WriteLine("Server closing...");
    }

    private static async Task<Socket> AcceptAsync(Socket serverSocket)
    {
        return await Task.Factory.FromAsync(
            serverSocket.BeginAccept,
            serverSocket.EndAccept,
            null);
    }
}