using System;
using System.Data;
using System.Data.SqlClient;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Quartz;

namespace TbillsBgService.Jobs
{
    public class DbOptions
    {
        public string? ConnectionString { get; set; }
    }

    public class SessionIdUpdateJob : IJob
    {
        private readonly ILogger<SessionIdUpdateJob> _logger;
        private readonly string _connectionString;

        public SessionIdUpdateJob(ILogger<SessionIdUpdateJob> logger, IOptions<DbOptions> options)
        {
            _logger = logger;
            _connectionString = options.Value.ConnectionString ?? throw new ArgumentNullException("ConnectionString");
        }

        public async Task Execute(IJobExecutionContext context)
        {
            try
            {
                var yesterday = DateTime.Today.AddDays(-1);
                var start = yesterday.Date;
                var end = yesterday.Date.AddDays(1).AddTicks(-1);

                using var conn = new SqlConnection(_connectionString);
                await conn.OpenAsync(context.CancellationToken);

                // Select rows from yesterday
                using var selectCmd = new SqlCommand(@"
                    SELECT [SN], [SessionID]
                    FROM [nibssip].[dbo].[Ebills_tran_Details]
                    WHERE [EntryDate] >= @start AND [EntryDate] <= @end", conn);
                selectCmd.Parameters.Add(new SqlParameter("@start", SqlDbType.DateTime) { Value = start });
                selectCmd.Parameters.Add(new SqlParameter("@end", SqlDbType.DateTime) { Value = end });

                using var reader = await selectCmd.ExecuteReaderAsync(context.CancellationToken);

                var updates = new System.Collections.Generic.List<(long Sn, string NewSessionId)>();

                while (await reader.ReadAsync(context.CancellationToken))
                {
                    var sn = reader.GetInt64(0);
                    var oldSessionId = reader.GetString(1);

                    var newSessionId = BuildNewSessionId(oldSessionId);
                    updates.Add((sn, newSessionId));
                }

                await reader.CloseAsync();

                foreach (var upd in updates)
                {
                    using var updateCmd = new SqlCommand(@"
                        UPDATE [nibssip].[dbo].[Ebills_tran_Details]
                        SET [SessionID] = @sid
                        WHERE [SN] = @sn", conn);
                    updateCmd.Parameters.Add(new SqlParameter("@sid", SqlDbType.VarChar, 35) { Value = upd.NewSessionId });
                    updateCmd.Parameters.Add(new SqlParameter("@sn", SqlDbType.BigInt) { Value = upd.Sn });
                    var rows = await updateCmd.ExecuteNonQueryAsync(context.CancellationToken);
                    _logger.LogInformation("Updated SN {Sn} rows affected {Rows}", upd.Sn, rows);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error running SessionIdUpdateJob");
                throw;
            }
        }

        private static string BuildNewSessionId(string old)
        {
            // Build a 6-digit prefix from the first digits in the old value (numeric only)
            Span<char> prefixBuf = stackalloc char[6];
            int count = 0;
            foreach (var ch in old)
            {
                if (char.IsDigit(ch))
                {
                    prefixBuf[count++] = ch;
                    if (count == 6) break;
                }
            }
            while (count < 6) prefixBuf[count++] = '0';
            var prefix = new string(prefixBuf);

            // Next 4 characters: current year (local time)
            var yearPart = DateTime.Now.Year.ToString(CultureInfo.InvariantCulture);

            // Fill remaining with random digits to reach length 35
            const int totalLength = 35;
            var currentLength = prefix.Length + yearPart.Length;
            var remaining = totalLength - currentLength;
            if (remaining < 0) remaining = 0;

            Span<char> buffer = remaining <= 256 ? stackalloc char[remaining] : new char[remaining];
            var bytes = new byte[remaining];
            System.Security.Cryptography.RandomNumberGenerator.Fill(bytes);
            for (int i = 0; i < remaining; i++)
            {
                buffer[i] = (char)('0' + (bytes[i] % 10));
            }
            var randomDigits = new string(buffer);

            return prefix + yearPart + randomDigits;
        }
    }
}
