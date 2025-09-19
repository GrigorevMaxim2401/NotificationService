using System.Net.WebSockets;
using System.Text;
using System.Collections.Concurrent;

namespace NotificationServiceApi.Services
{
    /// <summary>
    /// Сервис для управления подключениями WebSocket и рассылки сообщений всем клиентам
    /// </summary>
    public class WebSocketNotifierService
    {
        private readonly ConcurrentDictionary<Guid, WebSocket> _sockets = new();

        /// <summary>
        /// Регистрирует новое WebSocket-подключение и возвращает его уникальный идентификатор
        /// </summary>
        public Guid AddSocket(WebSocket socket)
        {
            var id = Guid.NewGuid();
            _sockets[id] = socket;
            return id;
        }

        /// <summary>
        /// Удаляет отключённый WebSocket по его идентификатору
        /// </summary>
        public void RemoveSocket(Guid id)
        {
            _sockets.TryRemove(id, out _);
        }

        /// <summary>
        /// Отправляет текстовое уведомление всем подключённым WebSocket клиентам
        /// </summary>
        public async Task NotifyAllAsync(string message)
        {
            var buffer = Encoding.UTF8.GetBytes(message);
            var tasks = _sockets.Select(async kvp =>
            {
                if (kvp.Value.State == WebSocketState.Open)
                {
                    await kvp.Value.SendAsync(buffer, WebSocketMessageType.Text, true, CancellationToken.None);
                }
            });

            await Task.WhenAll(tasks);
        }
    }
}
