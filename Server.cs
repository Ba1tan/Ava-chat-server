using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Text.Json;

namespace Server;

public static class ChatServer
{
    // FIXED: Changed from ConcurrentBag to ConcurrentDictionary so we can actually remove files
    private static readonly ConcurrentDictionary<int, FileTransfer> _files = new();
    private static readonly ConcurrentDictionary<string, User> _users = new();
    private static readonly object _lockObject = new();
    private static int _nextFileId = 1; // FIXED: Proper file ID tracking

    public record FileTransfer(
        int Id,
        string FileName,
        string From,
        int FileSize,
        byte[] FileBuffer
    );

    public static Socket? ServerSocket { get; set; }
    public const string Host = "0.0.0.0";
    public const int Port = 2222;
    public static bool IsRunning { get; private set; } = true;

    public static int UserCount => _users.Count;
    public static int ActiveFileCount => _files.Count; // NEW: Track stored files

    public delegate void UserEventHandler(string userName);

    public static event UserEventHandler? UserConnected;
    public static event UserEventHandler? UserDisconnected;

    static ChatServer()
    {
        UserConnected += (userName) =>
        {
            Console.WriteLine($"User {userName} connected. Total users: {UserCount}");
            SendGlobalMessage($"Пользователь {userName} подключился к чату.", "Black");
            SendUserList();
        };

        UserDisconnected += (userName) =>
        {
            Console.WriteLine($"User {userName} disconnected. Total users: {UserCount}");
            SendGlobalMessage($"Пользователь {userName} отключился от чата.", "Black");
            SendUserList();
        };
    }

    public static void Stop()
    {
        IsRunning = false;
        try
        {
            ServerSocket?.Close();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error closing server socket: {ex.Message}");
        }

        // Disconnect all users
        foreach (var user in _users.Values)
        {
            user.Disconnect();
        }
        _users.Clear();

        // FIXED: Clear all files and report memory freed
        var fileCount = _files.Count;
        var totalFileSize = _files.Values.Sum(f => (long)f.FileSize);
        _files.Clear();
        Console.WriteLine($"[MEMORY] Server shutdown: Cleared {fileCount} files ({totalFileSize:N0} bytes)");
    }

    // FIXED: Use the dictionary instead of FirstOrDefault
    public static FileTransfer? GetFileById(int id)
    {
        _files.TryGetValue(id, out var file);
        return file;
    }

    // FIXED: Add memory tracking
    public static void AddFile(FileTransfer file)
    {
        _files.TryAdd(file.Id, file);
        Console.WriteLine($"[MEMORY] Added file to server: {file.FileName} ({file.FileSize:N0} bytes). Total files: {_files.Count}");

        var totalStoredSize = _files.Values.Sum(f => (long)f.FileSize);
        Console.WriteLine($"[MEMORY] Total files in server memory: {totalStoredSize:N0} bytes");
    }

    // FIXED: Actually remove files from memory!
    public static bool RemoveFile(int fileId)
    {
        if (_files.TryRemove(fileId, out var file))
        {
            var memoryBefore = GC.GetTotalMemory(false);
            Console.WriteLine($"[MEMORY] Removed file from server: {file.FileName} ({file.FileSize:N0} bytes). Remaining files: {_files.Count}");

            // Force immediate garbage collection for better memory visibility
            if (file.FileSize > 10 * 1024 * 1024) // > 10MB
            {
                Console.WriteLine($"[MEMORY] Forcing immediate garbage collection...");
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();

                var memoryAfter = GC.GetTotalMemory(true); // Force full collection
                var memoryFreed = memoryBefore - memoryAfter;
                Console.WriteLine($"[MEMORY] GC complete: {memoryBefore:N0} → {memoryAfter:N0} bytes (freed: {memoryFreed:N0})");
            }

            var totalStoredSize = _files.Values.Sum(f => (long)f.FileSize);
            Console.WriteLine($"[MEMORY] Total files remaining in server memory: {totalStoredSize:N0} bytes");

            return true;
        }
        return false;
    }

    // OBSOLETE: Keep for compatibility but make it work
    public static void RemoveFile(FileTransfer file)
    {
        RemoveFile(file.Id);
    }

    // FIXED: Proper file ID generation
    public static int GetNextFileId()
    {
        return Interlocked.Increment(ref _nextFileId);
    }

    public static bool AddUser(User user)
    {
        return _users.TryAdd(user.Username, user);
    }

    public static bool RemoveUser(string username)
    {
        if (_users.TryRemove(username, out var user))
        {
            user.Disconnect();
            UserDisconnected?.Invoke(username);
            return true;
        }
        return false;
    }

    public static User? GetUser(string username)
    {
        _users.TryGetValue(username, out var user);
        return user;
    }

    public static void OnUserConnected(string username)
    {
        UserConnected?.Invoke(username);
    }

    public static void SendUserList()
    {
        var usernames = _users.Keys.ToList();
        var userListMessage = "#userlist|" + string.Join(",", usernames);

        SendToAllUsers(userListMessage);
    }

    public static void SendGlobalMessage(string content, string color)
    {
        foreach (var user in _users.Values)
        {
            user.SendMessage(content, color);
        }
    }

    public static void SendToAllUsers(byte[] data)
    {
        foreach (var user in _users.Values)
        {
            user.Send(data);
        }
    }

    public static void SendToAllUsers(string data)
    {
        foreach (var user in _users.Values)
        {
            user.Send(data);
        }
    }
}