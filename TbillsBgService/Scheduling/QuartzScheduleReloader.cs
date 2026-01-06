using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Quartz;

namespace TbillsBgService.Scheduling
{
    public class QuartzScheduleReloader : IHostedService, IDisposable
    {
        private readonly IConfiguration _configuration;
        private readonly ISchedulerFactory _schedulerFactory;
        private readonly ILogger<QuartzScheduleReloader> _logger;
        private IDisposable? _changeSubscription;

        public QuartzScheduleReloader(IConfiguration configuration, ISchedulerFactory schedulerFactory, ILogger<QuartzScheduleReloader> logger)
        {
            _configuration = configuration;
            _schedulerFactory = schedulerFactory;
            _logger = logger;
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            RegisterWatcher();
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _changeSubscription?.Dispose();
            _changeSubscription = null;
            return Task.CompletedTask;
        }

        private void RegisterWatcher()
        {
            _changeSubscription = _configuration.GetReloadToken().RegisterChangeCallback(async _ =>
            {
                try
                {
                    await ApplyScheduleAsync();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to reschedule Quartz job from updated configuration.");
                }
                finally
                {
                    // Re-register to continue listening for further changes
                    RegisterWatcher();
                }
            }, null);
        }

        private async Task ApplyScheduleAsync()
        {
            var cron = _configuration["Quartz:Schedule"]; // e.g., "0 0 6-18 ? * MON-FRI"
            if (string.IsNullOrWhiteSpace(cron))
            {
                _logger.LogWarning("Quartz:Schedule not set. Skipping reschedule.");
                return;
            }

            var scheduler = await _schedulerFactory.GetScheduler();
            var jobKey = new JobKey("SessionIdUpdateJob");
            var triggerKey = new TriggerKey("SessionIdUpdateTrigger");

            try
            {
                var newTrigger = TriggerBuilder.Create()
                    .ForJob(jobKey)
                    .WithIdentity(triggerKey)
                    .WithSchedule(CronScheduleBuilder.CronSchedule(cron))
                    .Build();

                await scheduler.RescheduleJob(triggerKey, newTrigger);
                _logger.LogInformation("Rescheduled {Job} with new cron: {Cron}", jobKey.Name, cron);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Invalid cron or reschedule failed for {Job}. Cron: {Cron}", jobKey.Name, cron);
            }
        }

        public void Dispose()
        {
            _changeSubscription?.Dispose();
        }
    }
}
