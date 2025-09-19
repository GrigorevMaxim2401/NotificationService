using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace NotificationServiceApi.Services
{
    /// <summary>
    ///Фоновый сервис для прослушивания Kafka топика payment_status_changed
    /// </summary>
    public class KafkaConsumerService : BackgroundService
    {
        private readonly ILogger<KafkaConsumerService> _logger;
        private readonly WebSocketNotifierService _notifier;

        /// <summary>
        /// Словарь для сопоставления статуса платежа с текстом уведомления
        /// </summary>
        private readonly Dictionary<string, Func<PaymentMessage, string>> _statusMessages =
            new()
            {
                { "Success", msg => $"Оплата успешно. Заказ ID={msg.Id}, сумма={msg.Amount}" },
                { "Cancel", msg => $"Оплата не выполнена. Заказ ID={msg.Id}" },
                { "Pending", msg => $"Заказ ID={msg.Id} ожидает оплаты" }
            };

        public KafkaConsumerService(ILogger<KafkaConsumerService> logger, WebSocketNotifierService notifier)
        {
            _logger = logger;
            _notifier = notifier;
        }
        /// <summary>
        /// Основной метод, выполняемый в фоне: подписка на топик Kafka, обработка сообщений и отправка уведомлений
        /// </summary>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                GroupId = "notification-service-group",
                BootstrapServers = "localhost:9092",
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            consumer.Subscribe("payment_status_changed");

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var cr = consumer.Consume(stoppingToken);
                        var message = JsonSerializer.Deserialize<PaymentMessage>(cr.Message.Value);

                        if (message != null)
                        {
                            var notification = _statusMessages.TryGetValue(message.Status, out var func)
                                ? func(message)
                                : $"Заказ ID={message.Id}, статус: {message.Status}";

                            _logger.LogInformation(notification);

                            await _notifier.NotifyAllAsync(notification);
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Ошибка при получении сообщения из Kafka");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                consumer.Close();
            }
        }
    }

    /// <summary>
    /// Сообщение платежа из Kafka
    /// </summary>
    public record PaymentMessage(int Id, decimal Amount, string Status);
}
