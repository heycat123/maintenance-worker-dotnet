using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Microsoft.EntityFrameworkCore;

namespace MaintenanceWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly ConnectionFactory _factory;
    private readonly IConfiguration _config; 

    public Worker(ILogger<Worker> logger, IConfiguration config)
    {
        _logger = logger;
        _config = config;

        // 🚀 Looks for "RABBITMQ_HOST". 
        // Falls back to "localhost" if nothing is found (local dev).
        var host = _config["RABBITMQ_HOST"] ?? "localhost";
        _factory = new ConnectionFactory { HostName = host };
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("🚀 .NET Worker Service Starting...");

        try
        {
            await using var connection = await _factory.CreateConnectionAsync(stoppingToken);
            await using var channel = await connection.CreateChannelAsync(null, stoppingToken);

            // 1. Declare Work Queue
            await channel.QueueDeclareAsync("maintenance_jobs", true, false, false, null, false, false, stoppingToken);
            
            // 2. Declare Notification Queue (for Node.js to hear when we're done)
            await channel.QueueDeclareAsync("job_notifications", false, false, false, null, false, false, stoppingToken);

            var consumer = new AsyncEventingBasicConsumer(channel);
            
            consumer.ReceivedAsync += async (_, ea) =>
            {
                var message = Encoding.UTF8.GetString(ea.Body.ToArray());
                _logger.LogInformation("🚨 [WORKER] Received Raw JSON: {Message}", message);

                // FIX: Case-Insensitive parsing so 'propertyId' matches 'PropertyId'
                var options = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };
                var ticketData = JsonSerializer.Deserialize<MaintenanceTicket>(message, options);

                // Extract ID or default to Shard A if parsing fails
                string propertyId = ticketData?.PropertyId ?? "00000";
                _logger.LogInformation("🛠️ PARSED DATA -> PropertyId: [{Id}], Issue: [{Issue}]", 
                    propertyId, ticketData?.IssueType);

                // 3. SHARDING LOGIC: If ID starts with 5, go to Shard B
                string connA = _config["CONNECTION_STRING_A"];
                string connB = _config["CONNECTION_STRING_B"];

                string connectionString = propertyId.StartsWith("5") ? connB : connA;

                _logger.LogInformation("🎯 ROUTING DECISION: {Target}", propertyId.StartsWith("5") ? "Shard B" : "Shard A");

                try 
                {
                    using (var db = new MaintenanceDbContext(connectionString))
                    {
                        // IMPORTANT: Creates the "Tickets" table if it doesn't exist yet
                        await db.Database.EnsureCreatedAsync(stoppingToken);

                        var newTicket = new MaintenanceTicket {
                            PropertyId = propertyId,
                            IssueType = ticketData?.IssueType ?? "General Maintenance",
                            ProcessedAt = DateTime.UtcNow
                        };

                        db.Tickets.Add(newTicket);
                        await db.SaveChangesAsync(stoppingToken);
                        
                        _logger.LogInformation("💾 SUCCESS: Ticket saved to {Target}!", propertyId.StartsWith("5") ? "Shard B" : "Shard A");

                        // 4. BROADCAST: Tell the Node.js API we finished a job
                        var notification = Encoding.UTF8.GetBytes("TICKET_PROCESSED");
                        await channel.BasicPublishAsync(
                            exchange: string.Empty, 
                            routingKey: "job_notifications", 
                            body: notification, 
                            cancellationToken: stoppingToken
                        );
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "❌ DATABASE ERROR: Failed to save to {Target}", propertyId.StartsWith("5") ? "Shard B" : "Shard A");
                }

                // Acknowledge the message so it's removed from RabbitMQ
                await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
            };

            // Start consuming the queue
            await channel.BasicConsumeAsync(
                queue: "maintenance_jobs",
                autoAck: false,
                consumerTag: string.Empty,
                noLocal: false,
                exclusive: false,
                arguments: null,
                consumer: consumer,
                cancellationToken: stoppingToken
            );

            // Keep the service alive
            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(5000, stoppingToken);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "❌ FATAL: Worker Service crashed during setup");
        }
    }
}