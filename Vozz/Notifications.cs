using DesktopNotifications;
#if WINDOWS
using DesktopNotifications.Windows;
#endif
#if LINUX
using DesktopNotifications.FreeDesktop;
#endif

using Vozz.Server;

namespace Vozz.Notifications
{
    public interface INotifier
    {
        Task InitializeAsync();
        Task ShowChatNotificationAsync(ChatPacket chatPacket);
    }

    public sealed class DesktopNotifier : INotifier, IAsyncDisposable
    {
        private readonly string _appName;
        private INotificationManager? _manager;
        private bool _initialized;

        public DesktopNotifier(string appName = "Vozz")
        {
            _appName = appName;
        }

        public async Task InitializeAsync()
        {
            if (_initialized)
                return;

            INotificationManager? manager = null;

#if WINDOWS
            if (OperatingSystem.IsWindows())
            {
                // WindowsApplicationContext handles AUMID & Start Menu shortcut registration
                var context = WindowsApplicationContext.FromCurrentProcess();
                manager = new WindowsNotificationManager(context);
            }
#endif

#if LINUX
            if (OperatingSystem.IsLinux())
            {
                var context = FreeDesktopApplicationContext.FromCurrentProcess();
                manager = new FreeDesktopNotificationManager(context);
            }
#endif

            if (manager != null)
            {
                await manager.Initialize();
                _manager = manager;
            }

            _initialized = true;
        }

        public async Task ShowChatNotificationAsync(ChatPacket chatPacket)
        {
            if (!_initialized)
                await InitializeAsync();

            if (_manager == null)
                return;

            var notification = new Notification
            {
                Title = $"#{chatPacket.Room} - {chatPacket.Sender}",
                Body = chatPacket.Text
            };

            await _manager.ShowNotification(notification, DateTimeOffset.Now);
        }

        public ValueTask DisposeAsync()
        {
            _manager?.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}