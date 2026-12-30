using MediaBrowser.Controller.Plugins;
using MediaBrowser.Model.Logging;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    /// <summary>
    /// "Timed runs" on a source (owner 2026-12-12): besides every full sync, the source gets a Run
    /// Group of its own every 1, 3, 6, 12 or 24 hours (TagConfig.TimedRunHours), at whole hours in
    /// server time (every 3 hours = 00:00, 03:00, 06:00 …; every 24 hours = midnight).
    ///
    /// Started by a timer in the plugin (TimedRunsEntryPoint), not by a scheduled task in Emby. A
    /// period counts as done once the source has been run in it: by a timed run, a full sync or a
    /// Run Group (timed-runs-state.txt). So a source the nightly sync has just updated is not run
    /// again, and a period missed while the server was off is caught up once after it starts.
    ///
    /// Logged like Random pick: the page's log and its "Last run" are left as they are, one line in
    /// the plugin's log per run, the source card's warnings are updated as after a Run Group.
    ///
    /// Sources: External, Smart Playlist, Local Collection and Local Playlist. Not Manual (nothing
    /// changes by itself), not Rotating from existing (its own rotation), not Your Next Watch, not
    /// AI (it keeps its own "Refresh every N days"). Recently Added TV (RecentTv) has no setting for it:
    /// it is always looked at every hour, and run only when its row would change.
    /// </summary>
    internal static class TimedRuns
    {
        internal static readonly int[] Choices = { 1, 3, 6, 12, 24 };

        internal static bool Applies(TagConfig t)
        {
            var s = t.SourceType ?? "";
            return s.Length == 0 || s == "External" || s == "MediaInfo" || s == "LocalCollection" || s == "LocalPlaylist" || RecentTv.Is(t);
        }

        /// <summary>The source's interval in hours, 0 when it has none (or one this build does not know).</summary>
        internal static int Hours(TagConfig t) => RecentTv.Is(t) ? 1 : Applies(t) && Choices.Contains(t.TimedRunHours) ? t.TimedRunHours : 0;

        internal static bool On(TagConfig t) => Hours(t) > 0;

        /// <summary>When the period that holds <paramref name="now"/> began: the last whole hour divisible by the interval.</summary>
        internal static DateTime PeriodStart(int hours, DateTime now) => now.Date.AddHours(now.Hour / hours * hours);

        /// <summary>
        /// A run (full sync, Run Group, timed run) that started at <paramref name="started"/> has
        /// updated these sources: their period is done. Never called for a dry run.
        /// </summary>
        internal static void Done(IEnumerable<TagConfig> sources, DateTime started)
        {
            var keys = sources.Where(On).Select(HomeScreenCompanionTask.GroupKey).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            if (keys.Count > 0) TimedRunState.Save(keys, started);
        }
    }

    /// <summary>
    /// When each source with Timed runs was last run (timed-runs-state.txt: one "group key TAB
    /// local time" line per source). Written by real runs, never by a dry run or a preview. A
    /// renamed source has a new key and is simply run at the next whole hour.
    /// </summary>
    internal static class TimedRunState
    {
        private static readonly object Gate = new object();
        private const string TimeFormat = "yyyy-MM-ddTHH:mm:ss";

        private static string? FilePath => Plugin.Instance == null ? null : Path.Combine(Plugin.Instance.DataFolderPath, "timed-runs-state.txt");

        internal static Dictionary<string, DateTime> Load()
        {
            var result = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
            lock (Gate)
            {
                try
                {
                    var path = FilePath;
                    if (path == null || !File.Exists(path)) return result;
                    foreach (var line in File.ReadAllLines(path))
                    {
                        var p = line.Split('\t');
                        if (p.Length == 2 && p[0].Length > 0 &&
                            DateTime.TryParseExact(p[1], TimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out var when))
                            result[p[0]] = when;
                    }
                }
                catch (Exception ex) { PluginLog.Swallowed(ex); }
            }
            return result;
        }

        internal static void Save(IEnumerable<string> keys, DateTime started)
        {
            lock (Gate)
            {
                try
                {
                    var path = FilePath;
                    if (path == null) return;
                    var all = Load();
                    foreach (var k in keys)
                        if (!all.TryGetValue(k, out var had) || had < started) all[k] = started;
                    Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                    File.WriteAllLines(path, all.OrderBy(k => k.Key, StringComparer.OrdinalIgnoreCase)
                        .Select(k => k.Key + "\t" + k.Value.ToString(TimeFormat, CultureInfo.InvariantCulture)));
                }
                catch (Exception ex) { PluginLog.Swallowed(ex); }
            }
        }
    }

    /// <summary>
    /// The timer behind Timed runs: wakes a few seconds after each whole hour (and once two minutes
    /// after the server starts, to catch up a missed period) and runs the sources whose period has
    /// no run yet, one after the other. Each waits for a running sync (RunGate) and is left out
    /// when that sync updated it. Reads the saved settings each time (rule 7: a run then works on
    /// the settings it started with). Cheap when nothing is due: a comparison of times.
    /// </summary>
    public class TimedRunsEntryPoint : IServerEntryPoint
    {
        private static readonly TimeSpan StartupDelay = TimeSpan.FromMinutes(2);

        private readonly PluginLogger _logger;
        private readonly object _lock = new object();
        private readonly CancellationTokenSource _stop = new CancellationTokenSource();
        private Timer? _timer;
        private bool _checking, _again;

        // Periods a dry run has simulated (key → period start), so a dry run logs each one once.
        private readonly Dictionary<string, DateTime> _simulated = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);

        public TimedRunsEntryPoint(ILogManager logManager)
        {
            _logger = PluginLog.Wrap(logManager.GetLogger("HomeScreenCompanion_TimedRuns"), "Timed runs");
        }

        public void Run() => Arm(StartupDelay);

        public void Dispose()
        {
            _stop.Cancel();
            lock (_lock) { _timer?.Dispose(); _timer = null; }
        }

        private void Arm(TimeSpan delay)
        {
            lock (_lock)
            {
                if (_stop.IsCancellationRequested) return;
                if (_timer == null) _timer = new Timer(_ => Fire(), null, delay, Timeout.InfiniteTimeSpan);
                else _timer.Change(delay, Timeout.InfiniteTimeSpan);
            }
        }

        // A few seconds past the next whole hour, worked out again each time (clock changes, DST).
        private static TimeSpan UntilNextHour()
        {
            var now = DateTime.Now;
            var next = now.Date.AddHours(now.Hour + 1).AddSeconds(5);
            var wait = next - now;
            return wait > TimeSpan.Zero ? wait : TimeSpan.FromSeconds(5);
        }

        private void Fire()
        {
            Arm(UntilNextHour());
            lock (_lock)
            {
                // Still working through an earlier hour (long runs): look again when it is done.
                if (_checking) { _again = true; return; }
                _checking = true;
            }
            Task.Run(async () =>
            {
                try
                {
                    bool more;
                    do
                    {
                        await CheckAsync(_stop.Token).ConfigureAwait(false);
                        lock (_lock) { more = _again; _again = false; }
                    } while (more && !_stop.IsCancellationRequested);
                }
                catch (OperationCanceledException) { }
                catch (Exception ex) { _logger.Error("Timed runs: check failed: " + ex.Message); }
                finally { lock (_lock) _checking = false; }
            });
        }

        private async Task CheckAsync(CancellationToken cancellationToken)
        {
            var config = Plugin.Instance?.Configuration;
            var task = HomeScreenCompanionTask.Instance;
            if (config == null || task == null) return;

            var now = DateTime.Now;
            var done = TimedRunState.Load();
            var due = new List<(TagConfig Source, string Key, DateTime Period)>();
            foreach (var group in (config.Tags ?? new List<TagConfig>())
                .Where(t => TimedRuns.On(t) && t.Active && !string.IsNullOrWhiteSpace(t.Tag)
                    && HomeScreenCompanionTask.IsScheduleActive(t.ActiveIntervals, now))
                .GroupBy(HomeScreenCompanionTask.GroupKey, StringComparer.OrdinalIgnoreCase))
            {
                var t = group.First();
                var period = TimedRuns.PeriodStart(TimedRuns.Hours(t), now);
                if (done.TryGetValue(group.Key, out var last) && last >= period) continue;
                if (config.DryRunMode)
                {
                    lock (_simulated)
                    {
                        if (_simulated.TryGetValue(group.Key, out var sim) && sim == period) continue;
                        _simulated[group.Key] = period;
                    }
                }
                due.Add((t, group.Key, period));
            }

            foreach (var (t, key, period) in due)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string name = string.IsNullOrWhiteSpace(t.Name) ? t.Tag.Trim() : t.Name.Trim();
                try
                {
                    var (ran, gs, dry) = await task.RunTimedAsync(name, key, period, cancellationToken).ConfigureAwait(false);
                    if (!ran) continue;   // a sync updated it while this waited
                    if (gs == null) { _logger.Info("Timed run: not run ({0})", name); continue; }
                    _logger.Info("{0}Timed run: {1} ({2})", dry ? "Dry run — " : "", Describe(gs, dry), name);
                    foreach (var e in gs.Errors) _logger.Warn("Timed run ({0}): {1}", name, e);
                    foreach (var w in gs.Warnings) _logger.Warn("Timed run ({0}): {1}", name, w);
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) { _logger.Warn("Timed run: failed ({0}): {1}", name, ex.Message); }
            }
        }

        // "+3 −2, collection +3 −2, 1 home row" — what the run changed, as in Random pick's line.
        private static string Describe(HomeScreenCompanionTask.GroupRunStats gs, bool dry)
        {
            if (gs.ErrorMessage != null) return "failed — " + gs.ErrorMessage;
            var parts = new List<string>();
            if (gs.EnableTag && !gs.BoxSetHse) parts.Add($"tag +{gs.TagsAdded} −{gs.TagsRemoved}");
            if (gs.EnableCollection && (gs.CollectionItemsAdded > 0 || gs.CollectionItemsRemoved > 0))
                parts.Add($"collection +{gs.CollectionItemsAdded} −{gs.CollectionItemsRemoved}");
            if (parts.Count == 0) parts.Add(dry ? "nothing would change" : "no changes");
            return string.Join(", ", parts);
        }
    }
}
