using NotificationServiceApi.Services;
/// <summary>
/// Настройка и запуск NotificationService с поддержкой WebSocket и Kafka Consumer
/// </summary>
var builder = WebApplication.CreateBuilder(args);

// Регистрируем сервис для рассылки уведомлений через WebSocket
builder.Services.AddSingleton<WebSocketNotifierService>();
// Регистрируем фоновый сервис для прослушивания Kafka топика
builder.Services.AddHostedService<KafkaConsumerService>();
// Подключаем контроллеры и Swagger для документации
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();
// Включаем Swagger UI
app.UseSwagger();
app.UseSwaggerUI();
// Настройка маршрутизации и поддержки WebSocket
app.UseRouting();
app.UseWebSockets();

// Обработка WebSocket соединений по маршруту /ws
app.Map("/ws", async context =>
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = 400;// Не WebSocket запрос
        return;
    }

    var socket = await context.WebSockets.AcceptWebSocketAsync();
    var notifier = app.Services.GetRequiredService<WebSocketNotifierService>();
    var id = notifier.AddSocket(socket);

    var buffer = new byte[1024 * 4];
    var result = await socket.ReceiveAsync(buffer, CancellationToken.None);
    while (!result.CloseStatus.HasValue)
    {
        // Чтение сообщений от клиента (при необходимости)
        result = await socket.ReceiveAsync(buffer, CancellationToken.None);
    }
    // Закрытие WebSocket соединения и удаление из списка активных
    await socket.CloseAsync(result.CloseStatus.Value, result.CloseStatusDescription, CancellationToken.None);
    notifier.RemoveSocket(id);
});
// Запуск приложения
app.Run();
