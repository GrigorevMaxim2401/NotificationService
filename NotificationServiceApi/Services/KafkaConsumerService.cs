using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace NotificationServiceApi.Services
{
    public class KafkaConsumerService : BackgroundService
    {
        private readonly ILogger<KafkaConsumerService> _logger;

        public KafkaConsumerService(ILogger<KafkaConsumerService> logger)
        {
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                GroupId = "notification-service-group-" + Guid.NewGuid(),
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
                            switch (message.Status)
                            {
                                case "Success":
                                    _logger.LogInformation("Оплата совершена успешно. Заказ ID={Id} оплачен.", message.Id);
                                    break;
                                case "Cancel":
                                    _logger.LogInformation("Оплата не совершена. Заказ ID={Id} отменён.", message.Id);
                                    break;
                                case "Pending":
                                    _logger.LogInformation("Заказ ID={Id} ожидает оплаты.", message.Id);
                                    break;
                            }
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Ошибка при получении сообщения из Kafka");
                    }

                    await Task.Delay(100, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                consumer.Close();
            }
        }
    }

    public record PaymentMessage(int Id, decimal Amount, string Status);
}
