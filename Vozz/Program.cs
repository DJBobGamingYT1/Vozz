using Photino.NET;
using System.ComponentModel;
using System.Drawing;
using System.Globalization;
using System.Reflection;
using System.Text;
using Vozz.Server;
using Vozz.Notifications;

namespace Vozz.Client
{
    // NOTE: To hide the console window, go to the project properties and change the Output Type to Windows Application.
    // Or edit the .csproj file and change the <OutputType> tag from "WinExe" to "Exe".

    class CommandRunner(CloudflareWorkerClient client)
    {
        // Structure for commands is ["commandName"] = [(arg1, arg2... and so on) => function(arg1, arg2), argAmount, isAsync]
        private bool _initialized;

        public Dictionary<string, object[]> cloudCommands = new()
        {
            ["connectRoom"] = [(string room, string user) => client.ConnectToRoomAsync(room, user), 2, true],
            ["disconnectRoom"] = [() => client.DisconnectAsync(), 0, true],
            ["sendMessage"] = [(string message) => client.SendChatAsync(message), 1, true]
        };

        public Dictionary<string, object[]> regularCommands = new()
        {
            ["closeWindow"] = [() => Program.window?.Close(), 0, false],
            ["maximizeWindow"] = [() => Program.window?.SetMaximized(true), 0, false],
            ["minimizeWindow"] = [() => Program.window?.SetMinimized(true), 0, false],
            ["restoreWindow"] = [() => Program.window?.SetMaximized(false), 0, false],
            ["resizeWindow"] = [(int x, int y) => Program.window?.SetSize(x, y), 2, false],
            ["moveWindow"] = [(int x, int y) => Program.window?.SetLocation(new Point(x, y)), 2, false],
        };

        public Dictionary<string, object[]> commands = new();

        public void Init()
        {
            if (_initialized) return;
            _initialized = true;

            commands = regularCommands
                .Concat(cloudCommands)
                .GroupBy(kvp => kvp.Key)
                .ToDictionary(g => g.Key, g => g.Last().Value);
        }

        private object? runAction(Delegate action, params object?[] args)
        {
            ParameterInfo[] parameters = action.Method.GetParameters();
            object?[] prepared = new object?[parameters.Length];

            for (int i = 0; i < Math.Min(parameters.Length, args.Length); i++)
            {
                prepared[i] = ConvertToParameterType(args[i], parameters[i].ParameterType);
            }

            return action.DynamicInvoke(prepared);
        }

        private object? ConvertToParameterType(object? value, Type paramType)
        {
            if (value is null)
                return null;

            if (paramType.IsInstanceOfType(value))
                return value;

            Type nonNullable = Nullable.GetUnderlyingType(paramType) ?? paramType;

            if (nonNullable.IsInstanceOfType(value))
                return value;

            if (value is string text)
            {
                if (nonNullable == typeof(string))
                    return text;

                if (nonNullable.IsEnum)
                    return Enum.Parse(nonNullable, text, ignoreCase: true);

                var converter = TypeDescriptor.GetConverter(nonNullable);
                if (converter.CanConvertFrom(typeof(string)))
                    return converter.ConvertFromString(null, CultureInfo.InvariantCulture, text);
            }

            if (value is IConvertible && typeof(IConvertible).IsAssignableFrom(nonNullable))
                return Convert.ChangeType(value, nonNullable, CultureInfo.InvariantCulture);

            throw new ArgumentException($"Cannot convert '{value.GetType().Name}' to '{paramType.Name}'.");
        }

        public async Task<object?> runActionAsync(Delegate action, params object?[] args)
        {
            var parameters = action.Method.GetParameters();
            object?[] prepared = new object?[parameters.Length];

            for (int i = 0; i < Math.Min(parameters.Length, args.Length); i++)
            {
                prepared[i] = ConvertToParameterType(args[i], parameters[i].ParameterType);
            }

            object? result = action.DynamicInvoke(prepared);

            if (result is Task task)
            {
                await task;
                return null;
            }

            if (result is ValueTask valueTask)
            {
                await valueTask;
                return null;
            }

            return result;
        }

        public async Task<object?> runCommand(string commandString)
        {
            if (string.IsNullOrWhiteSpace(commandString))
                return null;

            List<string> command = [];
            var onString = false;
            var escaped = false;
            var commandParserOutput = new StringBuilder();

            foreach (var character in commandString)
            {
                if (escaped)
                {
                    commandParserOutput.Append(character);
                    escaped = false;
                    continue;
                }

                if (character == '\\' && onString)
                {
                    escaped = true;
                    continue;
                }

                if (character == '"')
                {
                    onString = !onString;

                    if (!onString)
                    {
                        command.Add(commandParserOutput.ToString());
                        commandParserOutput.Clear();
                    }

                    continue;
                }

                if (character == ' ' && !onString)
                {
                    if (commandParserOutput.Length > 0)
                    {
                        command.Add(commandParserOutput.ToString());
                        commandParserOutput.Clear();
                    }

                    continue;
                }

                commandParserOutput.Append(character);
            }

            if (commandParserOutput.Length > 0)
            {
                command.Add(commandParserOutput.ToString());
            }

            if (command.Count == 0)
            {
                return null;
            }

            var commandName = command[0];
            List<string> commandArgs = command[1..];

            if (!commands.TryGetValue(commandName, out var commandArray))
            {
                return $"Unknown command: {commandName}";
            }

            var commandAction = (Delegate)commandArray[0];
            var commandArgsAmount = (int)commandArray[1];
            var commandAwaitable = (bool)commandArray[2];

            if (commandArgs.Count != commandArgsAmount)
            {
                return $"Too {(commandArgs.Count > commandArgsAmount ? "Much" : "Few")} args in the command, got {commandArgs.Count} arguments in {commandName} wich takes {commandArgsAmount} arguments";
            }

            // Spread commandArgs into individual elements instead of passing List<string> as one argument
            object?[] unpackedArgs = [.. commandArgs];

            Console.WriteLine($"[Command Runner] Running command: {commandString}");

            if (commandAwaitable)
            {
                return await runActionAsync(commandAction, unpackedArgs);
            }
            else
            {
                return runAction(commandAction, unpackedArgs);
            }
        }
    }

    internal class Program
    {
        public static PhotinoWindow? window;

        private static string ResolveIndexPath(string relativePath)
        {
            string basePath = Path.Combine(AppContext.BaseDirectory, relativePath);
            return File.Exists(basePath) ? basePath : relativePath;
        }

        [STAThread]
        static void Main(string[] args)
        {
            string windowTitle = "Vozz";
            CloudflareWorkerClient cloudflareWorkerClient = new CloudflareWorkerClient("https://vozz-server.djbob.workers.dev/");
            CommandRunner commandRunner = new CommandRunner(cloudflareWorkerClient);
            commandRunner.Init();

            DesktopNotifier desktopNotifier = new DesktopNotifier("Vozz");

            window = new PhotinoWindow()
                .SetTitle(windowTitle)
                .SetUseOsDefaultSize(false)
                .SetSize(new Size(1024, 800))
                .Center()
                .SetResizable(true)
                .RegisterCustomSchemeHandler("app", (object sender, string scheme, string url, out string contentType) =>
                {
                    contentType = "text/javascript";
                    return new MemoryStream(Encoding.UTF8.GetBytes(@"
                        (() =>{
                            window.setTimeout(() => {
                                alert(`🎉 Dynamically inserted JavaScript.`);
                            }, 1000);
                        })();
                    "));
                })
                .RegisterWebMessageReceivedHandler(async (object sender, string message) =>
                {
                    var targetWindow = (PhotinoWindow)sender;

                    try
                    {
                        var commandResult = await commandRunner.runCommand(message);

                        if (commandResult != null)
                        {
                            targetWindow.SendWebMessage($"result {message} {commandResult}");
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.Error.WriteLine($"Command error: {ex}");
                        targetWindow.SendWebMessage($"error {ex.Message}");
                    }
                })
                .Load(ResolveIndexPath("wwwroot/index.html"));

            cloudflareWorkerClient.OnMessageReceived += async (ChatPacket chatPacket) =>
            {
                try
                {
                    Console.WriteLine(chatPacket.Room);
                    Console.WriteLine(chatPacket.Sender);
                    Console.WriteLine(chatPacket.Text);
                    chatPacket.Deconstruct(out var chatPacketType, out var room, out var sender, out var text);
                    window?.SendWebMessage($"chatMessageAppeared \"{room}\" \"{sender}\" \"{text}\"");

                    if (window?.Minimized == true)
                    {
                        await desktopNotifier.ShowChatNotificationAsync(chatPacket);
                    }
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"Message handler error: {ex}");
                }
            };

            cloudflareWorkerClient.OnDisconnected += (string reason) =>
            {
                window?.SendWebMessage($"disconnected \"{reason}\"");
            };

            window.WaitForClose();
        }
    }
}