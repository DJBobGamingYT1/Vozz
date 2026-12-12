using System;
using System.IO;
using System.Net.Http;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Vozz.Server
{
    public sealed class CloudflareWorkerClient : IAsyncDisposable
    {
        private const string ClientKeyEnvName = "VOZZ_CLIENT_KEY";
        private const string HeaderName = "X-Vozz-Key";

        private readonly HttpClient _httpClient = new HttpClient();
        private readonly SemaphoreSlim _sendLock = new SemaphoreSlim(1, 1);
        private readonly string _httpBaseUrl;
        private readonly string _wsUrl;
        private readonly string? _clientKey;

        private ClientWebSocket? _socket;
        private CancellationTokenSource? _receiveCts;
        private Task? _receiveLoopTask;
        private int _disconnectNotified;

        public event Action<string>? OnMessageReceived;
        public event Action<string>? OnDisconnected;

        public bool IsConnected => _socket?.State == WebSocketState.Open;
        public string? CurrentRoom { get; private set; }
        public string? CurrentUser { get; private set; }

        public CloudflareWorkerClient(string workerUrl, string? envFilePath = null)
        {
            string trimmed = workerUrl.Trim().TrimEnd('/');

            if (trimmed.StartsWith("wss://", StringComparison.OrdinalIgnoreCase))
            {
                _wsUrl = trimmed;
                _httpBaseUrl = "https://" + trimmed.Substring(6);
            }
            else if (trimmed.StartsWith("ws://", StringComparison.OrdinalIgnoreCase))
            {
                _wsUrl = trimmed;
                _httpBaseUrl = "http://" + trimmed.Substring(5);
            }
            else if (trimmed.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            {
                _httpBaseUrl = trimmed;
                _wsUrl = "wss://" + trimmed.Substring(8);
            }
            else if (trimmed.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                _httpBaseUrl = trimmed;
                _wsUrl = "ws://" + trimmed.Substring(7);
            }
            else
            {
                _httpBaseUrl = "https://" + trimmed;
                _wsUrl = "wss://" + trimmed;
            }

            _clientKey = LoadClientKey(envFilePath);

            if (!string.IsNullOrEmpty(_clientKey))
            {
                _httpClient.DefaultRequestHeaders.Remove(HeaderName);
                _httpClient.DefaultRequestHeaders.Add(HeaderName, _clientKey);
            }
        }

        public async Task<string> GetAsync(string path = "", CancellationToken ct = default)
        {
            string url = BuildHttpUrl(path);
            using HttpResponseMessage response = await _httpClient.GetAsync(url, ct).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            return await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        }

        public async Task<string> PostJsonAsync(string path, object payload, CancellationToken ct = default)
        {
            string url = BuildHttpUrl(path);
            string json = JsonSerializer.Serialize(payload);
            using var content = new StringContent(json, Encoding.UTF8, "application/json");
            using HttpResponseMessage response = await _httpClient.PostAsync(url, content, ct).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            return await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        }

        // Connects to a Durable Object room via your Worker (?room=...&user=...)
        public Task ConnectToRoomAsync(string room, string user, string path = "", CancellationToken ct = default)
        {
            string cleanRoom = string.IsNullOrWhiteSpace(room) ? "general" : room.Trim();
            string cleanUser = string.IsNullOrWhiteSpace(user) ? "anon" : user.Trim();

            CurrentRoom = cleanRoom;
            CurrentUser = cleanUser;

            string basePart = BuildSocketPath(path);
            string sep = basePart.Contains('?') ? "&" : "?";
            string query = $"{basePart}{sep}room={Uri.EscapeDataString(cleanRoom)}&user={Uri.EscapeDataString(cleanUser)}";

            return ConnectWebSocketAsync(query, ct);
        }

        public async Task ConnectWebSocketAsync(string pathOrQuery = "", CancellationToken ct = default)
        {
            await DisconnectAsync(notify: false).ConfigureAwait(false);

            string cleanPath = BuildSocketPath(pathOrQuery);
            var uri = new Uri(_wsUrl + cleanPath);

            var socket = new ClientWebSocket();
            if (!string.IsNullOrEmpty(_clientKey))
            {
                socket.Options.SetRequestHeader(HeaderName, _clientKey);
            }

            await socket.ConnectAsync(uri, ct).ConfigureAwait(false);

            _socket = socket;
            Interlocked.Exchange(ref _disconnectNotified, 0);

            _receiveCts = new CancellationTokenSource();
            _receiveLoopTask = Task.Run(() => ReceiveLoopAsync(socket, _receiveCts.Token));
        }

        public async Task SendTextAsync(string message, CancellationToken ct = default)
        {
            ClientWebSocket? socket = _socket;
            if (socket == null || socket.State != WebSocketState.Open)
                throw new InvalidOperationException("WebSocket is not connected.");

            byte[] bytes = Encoding.UTF8.GetBytes(message);

            await _sendLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (socket.State != WebSocketState.Open)
                    throw new InvalidOperationException("WebSocket is not connected.");

                await socket.SendAsync(
                    new ArraySegment<byte>(bytes),
                    WebSocketMessageType.Text,
                    endOfMessage: true,
                    ct).ConfigureAwait(false);
            }
            finally
            {
                _sendLock.Release();
            }
        }

        public Task SendJsonAsync(object payload, CancellationToken ct = default)
        {
            string json = JsonSerializer.Serialize(payload);
            return SendTextAsync(json, ct);
        }

        // Sends a standard room chat payload if room/user are already set
        public Task SendChatAsync(string text, CancellationToken ct = default)
        {
            return SendJsonAsync(new
            {
                type = "chat",
                room = CurrentRoom ?? "general",
                user = CurrentUser ?? "anon",
                text
            }, ct);
        }

        private void NotifyDisconnected(string reason)
        {
            if (Interlocked.Exchange(ref _disconnectNotified, 1) == 0)
            {
                CurrentRoom = null;
                OnDisconnected?.Invoke(reason);
            }
        }

        private async Task ReceiveLoopAsync(ClientWebSocket socket, CancellationToken ct)
        {
            byte[] buffer = new byte[4096];
            var sb = new StringBuilder();

            try
            {
                while (!ct.IsCancellationRequested && socket.State == WebSocketState.Open)
                {
                    sb.Clear();
                    WebSocketReceiveResult result;

                    do
                    {
                        result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), ct).ConfigureAwait(false);

                        if (result.MessageType == WebSocketMessageType.Close)
                        {
                            NotifyDisconnected(string.IsNullOrWhiteSpace(result.CloseStatusDescription)
                                ? "Closed by server"
                                : result.CloseStatusDescription);
                            return;
                        }

                        sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
                    }
                    while (!result.EndOfMessage);

                    OnMessageReceived?.Invoke(sb.ToString());
                }
            }
            catch (OperationCanceledException)
            {
                // Normal local disconnect
            }
            catch (Exception ex)
            {
                NotifyDisconnected(ex.Message);
            }
        }

        public Task DisconnectAsync() => DisconnectAsync(notify: false);

        private async Task DisconnectAsync(bool notify)
        {
            if (_receiveCts != null)
            {
                _receiveCts.Cancel();
                _receiveCts.Dispose();
                _receiveCts = null;
            }

            if (_receiveLoopTask != null)
            {
                try { await _receiveLoopTask.ConfigureAwait(false); }
                catch { }
                _receiveLoopTask = null;
            }

            if (_socket != null)
            {
                if (_socket.State == WebSocketState.Open || _socket.State == WebSocketState.CloseReceived)
                {
                    try
                    {
                        await _socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closing", CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                    catch { }
                }

                _socket.Dispose();
                _socket = null;
            }

            if (notify)
            {
                NotifyDisconnected("Disconnected");
            }
            else
            {
                CurrentRoom = null;
            }
        }

        private string BuildHttpUrl(string path)
        {
            if (string.IsNullOrWhiteSpace(path))
                return _httpBaseUrl;

            string trimmed = path.Trim();
            if (trimmed.StartsWith("?"))
                return _httpBaseUrl + "/" + trimmed;

            return _httpBaseUrl + "/" + trimmed.TrimStart('/');
        }

        private static string BuildSocketPath(string path)
        {
            if (string.IsNullOrWhiteSpace(path))
                return "";

            string trimmed = path.Trim();
            if (trimmed.StartsWith("?"))
                return "/" + trimmed;

            return "/" + trimmed.TrimStart('/');
        }

        private static string? LoadClientKey(string? explicitEnvFilePath)
        {
            string? resolvedEnvPath = explicitEnvFilePath ?? FindEnvFile();
            if (!string.IsNullOrEmpty(resolvedEnvPath) && File.Exists(resolvedEnvPath))
            {
                string? fromFile = ReadKeyFromEnvFile(resolvedEnvPath, ClientKeyEnvName);
                if (!string.IsNullOrEmpty(fromFile))
                    return fromFile;
            }

            return Environment.GetEnvironmentVariable(ClientKeyEnvName);
        }

        private static string? FindEnvFile()
        {
            string? current = AppContext.BaseDirectory;
            for (int i = 0; i < 8 && !string.IsNullOrEmpty(current); i++)
            {
                string candidate = Path.Combine(current, ".env");
                if (File.Exists(candidate))
                    return candidate;

                current = Directory.GetParent(current)?.FullName;
            }

            string cwdEnv = Path.Combine(Directory.GetCurrentDirectory(), ".env");
            return File.Exists(cwdEnv) ? cwdEnv : null;
        }

        private static string? ReadKeyFromEnvFile(string filePath, string keyName)
        {
            foreach (string rawLine in File.ReadLines(filePath))
            {
                string line = rawLine.Trim();
                if (string.IsNullOrEmpty(line) || line.StartsWith("#"))
                    continue;

                if (line.StartsWith("export ", StringComparison.OrdinalIgnoreCase))
                    line = line.Substring(7).TrimStart();

                int equalsIndex = line.IndexOf('=');
                if (equalsIndex <= 0)
                    continue;

                string name = line.Substring(0, equalsIndex).Trim();
                if (!string.Equals(name, keyName, StringComparison.Ordinal))
                    continue;

                string value = line.Substring(equalsIndex + 1).Trim();
                if (value.Length >= 2 &&
                    ((value.StartsWith("\"") && value.EndsWith("\"")) ||
                     (value.StartsWith("'") && value.EndsWith("'"))))
                {
                    value = value.Substring(1, value.Length - 2);
                }

                return value;
            }

            return null;
        }

        public async ValueTask DisposeAsync()
        {
            await DisconnectAsync(notify: false).ConfigureAwait(false);
            _httpClient.Dispose();
            _sendLock.Dispose();
        }
    }
}