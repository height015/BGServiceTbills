using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Quartz;
using TbillsBgService.Jobs;
using TbillsBgService.Scheduling;

var host = Host.CreateDefaultBuilder(args)
    .UseWindowsService(options =>
    {
        options.ServiceName = "Tbills Background Service";
    })
    .ConfigureAppConfiguration((hostingContext, config) =>
    {
        // Ensure we load AppSettings.json (case-insensitive on Windows, but explicit for clarity)
        config.AddJsonFile("AppSettings.json", optional: true, reloadOnChange: true);
    })
    .ConfigureServices((context, services) =>
    {
        var cron = context.Configuration["Quartz:Schedule"] ?? "0 0 6-18 ? * MON-FRI"; // default: hourly 6am-6pm, Mon-Fri

        // Quartz scheduler
        services.AddQuartz(q =>
        {
            q.UseMicrosoftDependencyInjectionJobFactory();

            var jobKey = new JobKey("SessionIdUpdateJob");
            q.AddJob<SessionIdUpdateJob>(opts => opts.WithIdentity(jobKey));

            q.AddTrigger(t => t
                .ForJob(jobKey)
                .WithIdentity("SessionIdUpdateTrigger")
                .WithSchedule(CronScheduleBuilder.CronSchedule(cron))
            );
        });
        services.AddQuartzHostedService(options =>
        {
            options.WaitForJobsToComplete = true;
        });

        // Watch for schedule changes and reschedule dynamically
        services.AddHostedService<QuartzScheduleReloader>();

        // Logging
        services.AddLogging(logging =>
        {
            logging.AddConsole();
        });

        // Configuration binding for connection string
        services.Configure<DbOptions>(context.Configuration.GetSection("Database"));
    })
    .Build();

await host.RunAsync();
