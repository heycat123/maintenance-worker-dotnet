using Microsoft.EntityFrameworkCore;

namespace MaintenanceWorker;

public class MaintenanceTicket
{
    public int Id { get; set; }
    public string? PropertyId { get; set; }
    public string? IssueType { get; set; }
    public DateTime ProcessedAt { get; set; }
}

public class MaintenanceDbContext : DbContext
{
    private readonly string _connectionString;

    // We pass the connection string in through the constructor
    public MaintenanceDbContext(string connectionString)
    {
        _connectionString = connectionString;
    }

    public DbSet<MaintenanceTicket> Tickets => Set<MaintenanceTicket>();

    protected override void OnConfiguring(DbContextOptionsBuilder options)
        => options.UseNpgsql(_connectionString);
}