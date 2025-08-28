using System;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Security.Cryptography;

namespace Server;

public class User : IDisposable
{
    private readonly Socket _socket;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private readonly Task _listenerTask;
    private bool _isAuthenticated = false;
    private bool _disposed = false;

    // Buffer for accumulating incoming data
    private readonly MemoryStream _dataBuffer = new();

    // File transfer state
    private ReceiveState _state = ReceiveState.ReceivingCommands;
    private long _expectedFileSize = 0;
    private long _receivedFileSize = 0;
    private byte[]? _currentFileData = null;
    private string? _pendingFileName = null;
    private string? _pendingFileTarget = null;
    //private FileStream? _tempFileStream = null;
    //private string? _tempFilePath = null;
    private string? _currentFileTransferId = null;
    private DateTime _fileTransferStartTime = DateTime.MinValue;
    private DateTime _lastMemoryCleanup = DateTime.MinValue;
    private SHA256? _fileHasher = null;

    // Recursion prevention
    private bool _isProcessingBuffer = false;

    private enum ReceiveState
    {
        ReceivingCommands,
        WaitingForFileTransferStart,
        ReceivingFile
    }

    public string Username { get; private set; } = string.Empty;
    public bool IsConnected => _socket?.Connected ?? false;

    public User(Socket socket)
    {
        _socket = socket ?? throw new ArgumentNullException(nameof(socket));

        _listenerTask = Task.Run(ListenAsync, _cancellationTokenSource.Token);
    }

    private async Task ListenAsync()
    {
        var buffer = new byte[65536]; // 64KB

        try
        {
            while (IsConnected && !_cancellationTokenSource.Token.IsCancellationRequested)
            {
                var bytesReceived = await ReceiveAsync(buffer);
                if (bytesReceived == 0)
                    break;

                // Debug logging - but NEVER for file data
                if (_state == ReceiveState.ReceivingCommands && bytesReceived < 200)
                {
                    
                    bool hasCommandMarker = false;
                    for (int i = 0; i < Math.Min(bytesReceived - 1, 20); i += 2)
                    {
                        if (buffer[i] == 0x23 && buffer[i + 1] == 0x00)
                        {
                            hasCommandMarker = true;
                            break;
                        }
                    }

                    if (hasCommandMarker)
                    {
                        var debugText = Encoding.Unicode.GetString(buffer, 0, Math.Min(bytesReceived, 100));
                        Console.WriteLine($"[DEBUG] Received from {Username}: {debugText.Replace("\n", "\\n").Replace("\r", "\\r")}");
                    }
                }

                
                _dataBuffer.Write(buffer, 0, bytesReceived);

                // Process data based on current state
                await ProcessDataBuffer();
            }
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"Socket error for user {Username}: {ex.Message}");
        }
        catch (ObjectDisposedException)
        {
            // Expected when socket is disposed
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error in listener for user {Username}: {ex.Message}");
        }
        finally
        {
            await DisconnectAsync();
        }
    }

    private async Task ProcessDataBuffer()
    {
        // Prevent recursion
        if (_isProcessingBuffer)
        {
            Console.WriteLine($"[WARN] Prevented recursive ProcessDataBuffer call for {Username}");
            return;
        }

        _isProcessingBuffer = true;
        try
        {
            bool madeProgress = true;

            while (madeProgress && _dataBuffer.Length > 0)
            {
                madeProgress = false;

                if (_state == ReceiveState.ReceivingCommands)
                {
                    // Try to process text commands
                    madeProgress = await TryProcessTextCommands();
                }
                else if (_state == ReceiveState.WaitingForFileTransferStart)
                {
                    // Check for file transfer timeout
                    if (DateTime.Now - _fileTransferStartTime > TimeSpan.FromSeconds(5))
                    {
                        Console.WriteLine($"[FILE] File transfer timeout for {Username}, switching to file receive mode");
                        _state = ReceiveState.ReceivingFile;
                        _fileHasher = SHA256.Create();
                        madeProgress = true;
                    }
                    else
                    {
                        // Look for start file transfer command
                        madeProgress = TryProcessFileStartCommand();
                    }
                }
                else if (_state == ReceiveState.ReceivingFile)
                {
                    // Process file data - NEVER interpret as text
                    madeProgress = TryProcessFileData();
                }
            }

            // MEMORY ADDITION: Periodic memory cleanup check
            if (_lastMemoryCleanup == DateTime.MinValue || DateTime.Now - _lastMemoryCleanup > TimeSpan.FromMinutes(1))
            {
                CleanupMemoryPeriodically();
                _lastMemoryCleanup = DateTime.Now;
            }
        }
        finally
        {
            _isProcessingBuffer = false;
        }
    }

    private bool TryProcessFileStartCommand()
    {
        // Look for the start file transfer command
        _dataBuffer.Position = 0;
        var data = _dataBuffer.ToArray();

        // Need at least 4 bytes for "#x" command start
        if (data.Length < 4)
            return false;

        // Find the start command marker
        int commandStartPos = -1;
        for (int i = 0; i <= data.Length - 2; i += 2)
        {
            if (data[i] == 0x23 && data[i + 1] == 0x00) // '#' in Unicode
            {
                commandStartPos = i;
                break;
            }
        }

        if (commandStartPos == -1)
        {
            // Check if we're receiving binary data (file started without command)
            if (data.Length > 100)
            {
                Console.WriteLine($"[FILE] Assuming file data started for {Username}");
                _state = ReceiveState.ReceivingFile;
                return true;
            }
            return false;
        }

        // Try to parse the command
        var commandText = "";
        try
        {
            var maxLength = Math.Min(data.Length - commandStartPos, 200);
            commandText = Encoding.Unicode.GetString(data, commandStartPos, maxLength);

            if (commandText.StartsWith("#startfile|"))
            {
                var parts = commandText.Split('|');
                if (parts.Length >= 2 && parts[1] == _currentFileTransferId)
                {
                    Console.WriteLine($"[FILE] File transfer started for {Username}");
                    _state = ReceiveState.ReceivingFile;
                    _fileHasher = SHA256.Create();

                    // Remove the command from buffer
                    var commandBytes = Encoding.Unicode.GetBytes(commandText.Split('|')[0] + "|" + parts[1]);
                    RemoveBytesFromBuffer(commandBytes.Length);
                    return true;
                }
                else
                {
                    Console.WriteLine($"[FILE] Invalid file transfer ID from {Username}");
                    SendFileTransferError("Invalid file transfer ID");
                    ResetFileTransferState();
                    return true;
                }
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[FILE] Error parsing start command from {Username}: {ex.Message}");
        }

        // If we've been waiting too long, assume file data started
        if (DateTime.Now - _fileTransferStartTime > TimeSpan.FromSeconds(10))
        {
            Console.WriteLine($"[FILE] Timeout waiting for start command, assuming file data for {Username}");
            _state = ReceiveState.ReceivingFile;
            _fileHasher = SHA256.Create();
            return true;
        }

        return false;
    }

    private async Task<bool> TryProcessTextCommands()
    {
        // SAFETY CHECK: Ensure we're in the right state
        if (_state != ReceiveState.ReceivingCommands)
        {
            Console.WriteLine($"[ERROR] TryProcessTextCommands called in wrong state: {_state}");
            return false;
        }

        // Get current buffer content
        _dataBuffer.Position = 0;
        var data = _dataBuffer.ToArray();

        // Need at least 4 bytes for "#x" command start
        if (data.Length < 4)
            return false;

        // Find the first command marker (#)
        int commandStartPos = -1;
        for (int i = 0; i <= data.Length - 2; i += 2)
        {
            if (data[i] == 0x23 && data[i + 1] == 0x00) // '#' in Unicode
            {
                commandStartPos = i;
                break;
            }
        }

        if (commandStartPos == -1)
        {
            // No command marker found - this is garbage data
            Console.WriteLine($"[ERROR] No command marker in buffer for {Username}. Clearing {data.Length} bytes.");
            _dataBuffer.SetLength(0);
            return false;
        }

        if (commandStartPos > 0)
        {
            // Remove garbage before the first command
            Console.WriteLine($"[WARN] Removing {commandStartPos} bytes of garbage before command");
            RemoveBytesFromBuffer(commandStartPos);
            return true;
        }

        // Find the end of the command (next # or reasonable limit)
        int commandEndPos = -1;
        int searchLimit = Math.Min(data.Length, 1000); // Max 500 Unicode chars

        for (int i = commandStartPos + 2; i < searchLimit - 1; i += 2)
        {
            if (data[i] == 0x23 && data[i + 1] == 0x00) // Found next '#'
            {
                commandEndPos = i;
                break;
            }
        }

        // Determine how much to process
        int bytesToProcess;
        bool hasEndMarker = false;

        if (commandEndPos > 0)
        {
            bytesToProcess = commandEndPos;
            hasEndMarker = true;
        }
        else
        {
            // No end marker - be conservative
            bytesToProcess = Math.Min(searchLimit, 500);
            if (bytesToProcess % 2 != 0) bytesToProcess--;
        }

        // Convert to text and extract command
        var commandText = Encoding.Unicode.GetString(data, 0, bytesToProcess);
        if (!commandText.StartsWith("#"))
        {
            Console.WriteLine($"[ERROR] Invalid command format");
            _dataBuffer.SetLength(0);
            return false;
        }

        var cmd = commandText.Substring(1);

        // Check if this is a complete command
        if (!hasEndMarker && !IsCompleteCommand(cmd))
        {
            // Incomplete command - wait for more data
            return false;
        }

        // Process the command
        await HandleCommandAsync(cmd);

        // Calculate bytes to remove
        int bytesToRemove;
        if (hasEndMarker)
        {
            bytesToRemove = commandEndPos + 2; // Include the end marker
        }
        else
        {
            bytesToRemove = Encoding.Unicode.GetBytes("#" + cmd).Length;
        }

        RemoveBytesFromBuffer(bytesToRemove);

        // If we switched to waiting or file mode, stop processing text commands
        if (_state == ReceiveState.WaitingForFileTransferStart)
        {
            Console.WriteLine($"[FILE] Switched to waiting for file transfer start. Buffer has {_dataBuffer.Length} bytes.");
        }
        else if (_state == ReceiveState.ReceivingFile)
        {
            Console.WriteLine($"[FILE] Switched to file receive mode. Buffer has {_dataBuffer.Length} bytes.");
        }

        return true;
    }

    private bool TryProcessFileData()
    {
        if (_expectedFileSize == 0)
        {
            Console.WriteLine($"Error: In file receive state but no file expected");
            ResetFileTransferState();
            return false;
        }

        // Get available data
        _dataBuffer.Position = 0;
        var availableBytes = (int)_dataBuffer.Length;
        var remainingBytes = _expectedFileSize - _receivedFileSize;
        var bytesToCopy = (int)Math.Min(availableBytes, remainingBytes);

        if (bytesToCopy > 0)
        {
            var tempBuffer = new byte[bytesToCopy];
            _dataBuffer.Read(tempBuffer, 0, bytesToCopy);

            // Update hash
            _fileHasher?.TransformBlock(tempBuffer, 0, bytesToCopy, null, 0);

            // RAM-ONLY: Always store in memory
            if (_currentFileData == null)
            {
                _currentFileData = new byte[_expectedFileSize];
                Console.WriteLine($"[MEMORY] Allocated {_expectedFileSize:N0} bytes for file in RAM");
            }

            Array.Copy(tempBuffer, 0, _currentFileData, _receivedFileSize, bytesToCopy);
            _receivedFileSize += bytesToCopy;

            // Remove processed bytes
            RemoveBytesFromBuffer(bytesToCopy);

            // Send progress updates for large files
            if (_expectedFileSize > 1048576 && _receivedFileSize > 0)
            {
                var progress = (_receivedFileSize * 100) / _expectedFileSize;
                if (progress % 20 == 0 || _receivedFileSize == _expectedFileSize)
                {
                    Send($"#fileprogress|{_currentFileTransferId}|{progress}");
                    Console.WriteLine($"[FILE] Receiving {_pendingFileName}: {progress}% ({_receivedFileSize:N0}/{_expectedFileSize:N0} bytes in RAM)");
                }
            }

            // Check if file is complete
            if (_receivedFileSize >= _expectedFileSize)
            {
                Console.WriteLine($"[FILE] Completed receiving {_pendingFileName} ({_receivedFileSize:N0} bytes) in RAM");
                ProcessCompleteFile();
                return true;
            }

            return true;
        }

        return false;
    }

    private void ProcessCompleteFile()
    {
        if (string.IsNullOrEmpty(_pendingFileTarget) || string.IsNullOrEmpty(_pendingFileName))
        {
            Console.WriteLine("Error: File data incomplete");
            SendFileTransferError("File data incomplete");
            ResetFileTransferState();
            return;
        }

        var targetUser = ChatServer.GetUser(_pendingFileTarget);
        if (targetUser == null)
        {
            SendMessage($"Пользователь {_pendingFileTarget} не найден!", "Red");
            ResetFileTransferState();
            return;
        }

        byte[] fileData;
        string fileHash = "";

        try
        {
            // Report memory usage before processing
            var memoryBefore = GC.GetTotalMemory(false);
            Console.WriteLine($"[MEMORY] Processing file completion, memory before: {memoryBefore:N0} bytes");

            // Finalize hash calculation
            _fileHasher?.TransformFinalBlock(new byte[0], 0, 0);
            fileHash = _fileHasher?.Hash != null ? Convert.ToBase64String(_fileHasher.Hash) : "";

            // RAM-ONLY: All files are stored in memory
            if (_currentFileData != null)
            {
                fileData = new byte[_receivedFileSize];
                Array.Copy(_currentFileData, 0, fileData, 0, _receivedFileSize);
                Console.WriteLine($"[MEMORY] File data copied from RAM buffer ({_receivedFileSize:N0} bytes)");
            }
            else
            {
                Console.WriteLine("Error: No file data available in RAM");
                SendFileTransferError("No file data available");
                ResetFileTransferState();
                return;
            }

            var fileTransfer = new ChatServer.FileTransfer(
                ChatServer.GetNextFileId(),
                _pendingFileName,
                Username,
                (int)Math.Min(_receivedFileSize, int.MaxValue),
                fileData
            );

            ChatServer.AddFile(fileTransfer);
            targetUser.SendFileNotification(fileTransfer);

            // Send success confirmation to sender
            Send($"#filesuccess|{_currentFileTransferId}|{fileHash}");

            Console.WriteLine($"File {_pendingFileName} sent from {Username} to {_pendingFileTarget} (Hash: {fileHash.Substring(0, 8)}...)");

            // Report memory usage after processing
            var memoryAfter = GC.GetTotalMemory(false);
            Console.WriteLine($"[MEMORY] File processing complete, memory after: {memoryAfter:N0} bytes");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error processing complete file: {ex.Message}");
            SendFileTransferError($"Error processing file: {ex.Message}");
        }
        finally
        {
            // Always clean up with memory reporting
            var memoryBeforeCleanup = GC.GetTotalMemory(false);
            ResetFileTransferState();
            var memoryAfterCleanup = GC.GetTotalMemory(false);
            Console.WriteLine($"[MEMORY] Cleanup complete: {memoryBeforeCleanup:N0} → {memoryAfterCleanup:N0} bytes (freed: {memoryBeforeCleanup - memoryAfterCleanup:N0})");
        }
    }

    private void SendFileTransferError(string error)
    {
        Send($"#fileerror|{_currentFileTransferId ?? "unknown"}|{error}");
    }

    private void ResetFileTransferState()
    {
        Console.WriteLine($"[MEMORY] Cleaning up file transfer state for {Username}");

        // Dispose and clear file data with memory logging
        if (_currentFileData != null)
        {
            var fileSize = _currentFileData.Length;
            _currentFileData = null;
            Console.WriteLine($"[MEMORY] Cleared {fileSize:N0} bytes of file data from RAM");

            // Force garbage collection for large files
            if (fileSize > 50 * 1024 * 1024) // > 50MB
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                Console.WriteLine($"[MEMORY] Forced garbage collection after large file");
            }
        }

        // Clear the state variables
        _state = ReceiveState.ReceivingCommands;
        _expectedFileSize = 0;
        _receivedFileSize = 0;
        _pendingFileName = null;
        _pendingFileTarget = null;
        _currentFileTransferId = null;
        _fileTransferStartTime = DateTime.MinValue;

        // Clean up hasher with logging
        if (_fileHasher != null)
        {
            _fileHasher.Dispose();
            _fileHasher = null;
            Console.WriteLine($"[MEMORY] Disposed file hasher");
        }

        // Compact data buffer if it's gotten too large
        if (_dataBuffer.Length > 1024 * 1024) // > 1MB
        {
            var oldSize = _dataBuffer.Length;
            _dataBuffer.SetLength(0);
            Console.WriteLine($"[MEMORY] Reset oversized buffer from {oldSize:N0} bytes to 0");
        }

        Console.WriteLine($"[MEMORY] File transfer state reset complete for {Username}");
    }

    private bool IsCompleteCommand(string command)
    {
        if (string.IsNullOrEmpty(command))
            return false;

        // Check for complete non-parameterized commands
        if (command == "setnamesuccess" || command == "setnamefailed" || command == "endsession")
            return true;

        // Check for parameterized commands
        if (!command.Contains('|'))
            return false;

        var parts = command.Split('|');
        var commandType = parts[0];

        return commandType switch
        {
            "setname" => parts.Length >= 2 && !string.IsNullOrEmpty(parts[1]),
            "message" => parts.Length >= 2,
            "private" => parts.Length >= 3,
            "sendfileto" => parts.Length >= 4,
            "startfile" => parts.Length >= 2,
            "yy" => parts.Length >= 2,
            _ => true // Unknown commands are considered complete
        };
    }

    private void CleanupMemoryPeriodically()
    {
        // Check if we should clean up memory
        var memoryBeforeGC = GC.GetTotalMemory(false);

        // If buffer is getting large, trim it
        if (_dataBuffer.Length > 2 * 1024 * 1024) // > 2MB
        {
            Console.WriteLine($"[MEMORY] Buffer getting large ({_dataBuffer.Length:N0} bytes) for {Username}, trimming...");

            // Keep only the last reasonable amount of data
            var currentData = _dataBuffer.ToArray();
            var keepSize = Math.Min(currentData.Length, 64 * 1024); // Keep max 64KB

            _dataBuffer.SetLength(0);
            if (keepSize > 0)
            {
                _dataBuffer.Write(currentData, currentData.Length - keepSize, keepSize);
            }

            Console.WriteLine($"[MEMORY] Buffer trimmed from {currentData.Length:N0} to {_dataBuffer.Length:N0} bytes");
        }

        // If we're using too much memory overall, force cleanup
        if (memoryBeforeGC > 100 * 1024 * 1024) // > 100MB
        {
            GC.Collect();
            var memoryAfterGC = GC.GetTotalMemory(true);
            Console.WriteLine($"[MEMORY] Memory cleanup: {memoryBeforeGC:N0} → {memoryAfterGC:N0} bytes");
        }
    }

    private async Task HandleCommandAsync(string command)
    {
        try
        {
            if (string.IsNullOrEmpty(command))
                return;

            // Skip corrupted commands
            if (command.Length > 50000 || ContainsBinaryData(command))
            {
                Console.WriteLine($"Skipping corrupted command from {Username} (length: {command.Length})");
                return;
            }

            // Log command (but not file transfers)
            if (!command.StartsWith("sendfileto") && !command.StartsWith("startfile"))
            {
                var logCmd = command.Length > 100 ? command.Substring(0, 100) + "..." : command;
                Console.WriteLine($"[CMD] From {Username}: {logCmd}");
            }

            // Handle authentication first
            if (!_isAuthenticated)
            {
                if (command.StartsWith("setname"))
                {
                    var parts = command.Split('|');
                    if (parts.Length >= 2 && SetUsername(parts[1]))
                    {
                        Send("#setnamesuccess");
                    }
                    else
                    {
                        Send("#setnamefailed");
                    }
                }
                return;
            }

            // Handle authenticated commands
            await ProcessAuthenticatedCommandAsync(command);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error handling command from {Username}: {ex.Message}");
        }
    }

    private async Task ProcessAuthenticatedCommandAsync(string command)
    {
        var parts = command.Split('|');
        if (parts.Length == 0)
            return;

        var commandType = parts[0];

        switch (commandType)
        {
            case "yy": // Download file
                if (parts.Length >= 2 && int.TryParse(parts[1], out var fileId))
                {
                    var file = ChatServer.GetFileById(fileId);
                    if (file != null)
                    {
                        if (_state != ReceiveState.ReceivingCommands)
                        {
                            SendMessage("Ошибка: дождитесь завершения текущей передачи файла", "Red");
                            break;
                        }

                        Console.WriteLine($"[MEMORY] Sending file {file.FileName} ({file.FileSize:N0} bytes) to {Username}");
                        var memoryBefore = GC.GetTotalMemory(false);
                        Console.WriteLine($"[MEMORY] Memory before file send: {memoryBefore:N0} bytes");

                        Send(file.FileBuffer);

                        // FIXED: Actually remove the file from server memory
                        ChatServer.RemoveFile(file.Id);

                        Console.WriteLine($"User {Username} downloaded file {file.FileName} ({file.FileSize:N0} bytes)");

                        var memoryAfter = GC.GetTotalMemory(false);
                        Console.WriteLine($"[MEMORY] Memory after file send and removal: {memoryAfter:N0} bytes");
                    }
                    else
                    {
                        SendMessage("Ошибка при передаче файла...", "Red");
                    }
                }
                break;

            case "message": // Global message
                if (parts.Length >= 2)
                {
                    var messageContent = parts[1];

                    if (messageContent.Length > 10000 || ContainsBinaryData(messageContent))
                    {
                        Console.WriteLine($"Rejected corrupt message from {Username}");
                        break;
                    }

                    ChatServer.SendGlobalMessage($"[{Username}]: {messageContent}", "Black");
                }
                break;

            case "sendfileto": // Prepare to receive file
                if (parts.Length >= 4 && long.TryParse(parts[2], out var fileSize))
                {
                    if (fileSize <= 0 || fileSize > 5L * 1024 * 1024 * 1024) // Max 2GB for RAM-only
                    {
                        Console.WriteLine($"Invalid file size from {Username}: {fileSize:N0} bytes");
                        SendMessage("Недопустимый размер файла (макс. 2GB для RAM)", "Red");
                        break;
                    }

                    if (_state != ReceiveState.ReceivingCommands)
                    {
                        Console.WriteLine($"Warning: New file transfer before previous completed");
                        SendFileTransferError("Previous transfer not completed");
                        ResetFileTransferState();
                    }

                    // Generate unique transfer ID
                    _currentFileTransferId = Guid.NewGuid().ToString("N")[0..8];

                    // Set up file receiving - RAM ONLY
                    _pendingFileTarget = parts[1];
                    _expectedFileSize = fileSize;
                    _pendingFileName = parts[3];
                    _receivedFileSize = 0;
                    _fileTransferStartTime = DateTime.Now;
                    _currentFileData = null; // Will be allocated when first data arrives

                    Console.WriteLine($"[FILE] Prepared to receive {_pendingFileName} ({fileSize:N0} bytes) from {Username} to {_pendingFileTarget} (RAM-ONLY)");

                    // Switch state and send acknowledgment
                    _state = ReceiveState.WaitingForFileTransferStart;
                    Console.WriteLine($"[FILE] Sending fileready with transfer ID: {_currentFileTransferId}");
                    Send($"#fileready|{_currentFileTransferId}");
                }
                break;

            case "private": // Private message
                if (parts.Length >= 3)
                {
                    var targetUsername = parts[1];
                    var privateMessage = parts[2];

                    var targetUser = ChatServer.GetUser(targetUsername);
                    if (targetUser != null && targetUser != this)
                    {
                        targetUser.SendMessage($"-[Получено][{Username}]: {privateMessage}", "Black");
                        SendMessage($"-[Отправлено][{targetUsername}]: {privateMessage}", "Black");
                    }
                    else
                    {
                        SendMessage($"Пользователь {targetUsername} не найден", "Red");
                    }
                }
                break;

            case "endsession":
                await DisconnectAsync();
                break;
        }
    }

    private bool ContainsBinaryData(string text)
    {
        if (string.IsNullOrEmpty(text))
            return false;

        int nonPrintableCount = 0;
        foreach (char c in text)
        {
            if (char.IsControl(c) && c != '\n' && c != '\r' && c != '\t')
            {
                nonPrintableCount++;
            }

            if (c == '\0')
            {
                return true;
            }
        }

        return nonPrintableCount > text.Length * 0.05;
    }

    private void RemoveBytesFromBuffer(int count)
    {
        if (count <= 0)
            return;

        if (count >= _dataBuffer.Length)
        {
            _dataBuffer.SetLength(0);
            _dataBuffer.Position = 0;
        }
        else
        {
            var remainingData = new byte[_dataBuffer.Length - count];
            _dataBuffer.Position = count;
            _dataBuffer.Read(remainingData, 0, remainingData.Length);

            _dataBuffer.SetLength(0);
            _dataBuffer.Position = 0;
            _dataBuffer.Write(remainingData, 0, remainingData.Length);
        }

        _dataBuffer.Position = 0;
    }

    private async Task<int> ReceiveAsync(byte[] buffer)
    {
        return await Task.Factory.FromAsync(
            (callback, state) => _socket.BeginReceive(buffer, 0, buffer.Length, SocketFlags.None, callback, state),
            _socket.EndReceive,
            null);
    }

    public void Send(string message)
    {
        if (!IsConnected) return;

        try
        {
            var buffer = Encoding.Unicode.GetBytes(message);
            _socket.Send(buffer);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error sending to {Username}: {ex.Message}");
        }
    }

    public void Send(byte[] data)
    {
        if (!IsConnected) return;

        try
        {
            _socket.Send(data);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error sending to {Username}: {ex.Message}");
        }
    }

    public void SendMessage(string message, string color)
    {
        Send($"#msg|{message}|{color}");
    }

    public void SendFileNotification(ChatServer.FileTransfer file)
    {
        Send($"#gfile|{file.FileName}|{file.From}|{file.FileSize}|{file.Id}");
        Console.WriteLine($"Sending {file.FileName} from {file.From} to {Username}");
    }

    private bool SetUsername(string username)
    {
        if (string.IsNullOrWhiteSpace(username))
            return false;

        Username = username.Trim();

        if (ChatServer.AddUser(this))
        {
            _isAuthenticated = true;
            ChatServer.OnUserConnected(Username);
            return true;
        }

        return false; // Username already taken
    }

    public void Disconnect()
    {
        _ = Task.Run(() => DisconnectAsync());
    }

    public async Task DisconnectAsync()
    {
        if (_disposed) return;

        try
        {
            _cancellationTokenSource.Cancel();

            if (!string.IsNullOrEmpty(Username))
            {
                ChatServer.RemoveUser(Username);
            }

            await _listenerTask.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error during disconnect: {ex.Message}");
        }
    }

    public void Dispose()
    {
        if (_disposed) return;

        Console.WriteLine($"[DISPOSE] Cleaning up user {Username}");

        _disposed = true;

        try
        {
            // Clean up file transfer state first
            ResetFileTransferState();

            _cancellationTokenSource.Cancel();
            _socket?.Close();
            _cancellationTokenSource.Dispose();
            _dataBuffer?.Dispose();

            Console.WriteLine($"[DISPOSE] User {Username} cleanup complete");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error disposing user {Username}: {ex.Message}");
        }

        GC.SuppressFinalize(this);
    }
}