using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Logging;
using MediaBrowser.Model.Serialization;
using MediaBrowser.Model.Tasks;
using MediaBrowser.Model.Users;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    // A row of a source user's home screen, as the Copy selected picker lists it.
    public class HomeSyncRowChoice
    {
        public string Key { get; set; } = "";
        public string Title { get; set; } = "";
        public string Kind { get; set; } = "";   // "source", "playlist", "toplist" or "emby"
    }

    public class HomeSectionSyncTask : IScheduledTask
    {
        private readonly IUserManager _userManager;
        private readonly ILibraryManager _libraryManager;
        private readonly IJsonSerializer _jsonSerializer;
        private readonly PluginLogger _logger;

        public static string LastSyncTime { get; private set; } = "Never";
        public static bool IsRunning { get; private set; } = false;
        public static string LastSyncResult { get; private set; } = "";
        public static int LastSectionsCopied { get; private set; } = 0;
        public static List<string> ExecutionLog { get; } = new List<string>();
        public static DateTime? LastStartedUtc { get; private set; }
        /// <summary>The step a running sync is on, shown next to "Running" on the page.</summary>
        internal static RunProgress Progress { get; } = new RunProgress();
        private RunLog _log;

        private static void PersistLog() => LogStore.Save(LogStore.HomeScreen, ExecutionLog, LastSyncResult, LastStartedUtc,
            new Dictionary<string, string>
            {
                ["LastSyncTime"] = LastSyncTime,
                ["SectionsCopied"] = LastSectionsCopied.ToString(System.Globalization.CultureInfo.InvariantCulture)
            });

        // Brings back the last run's log and status after a server restart.
        internal static void RestoreLog()
        {
            var saved = LogStore.Load(LogStore.HomeScreen);
            if (saved == null || IsRunning) return;
            lock (ExecutionLog)
            {
                if (ExecutionLog.Count > 0) return;
                ExecutionLog.AddRange(saved.Lines ?? new List<string>());
            }
            LastSyncResult = LogStore.RestoredStatus(saved.Status);
            LastStartedUtc = saved.StartedUtc;
            var extra = saved.Extra ?? new Dictionary<string, string>();
            if (extra.TryGetValue("LastSyncTime", out var t) && !string.IsNullOrEmpty(t)) LastSyncTime = t;
            if (extra.TryGetValue("SectionsCopied", out var c) && int.TryParse(c, out var n)) LastSectionsCopied = n;
        }

        public HomeSectionSyncTask(IUserManager userManager, ILibraryManager libraryManager, IJsonSerializer jsonSerializer, ILogManager logManager)
        {
            _userManager = userManager;
            _libraryManager = libraryManager;
            _jsonSerializer = jsonSerializer;
            _logger = PluginLog.Wrap(logManager.GetLogger("HomeScreenCompanion_HSC"), "Home Screen");
            _log = new RunLog(ExecutionLog, _logger, "[Home Screen]", false);
        }

        public string Key => "HomeSectionSyncTask";
        public string Name => "Home Screen Sync";
        public string Description => "Copies home screen sections from each profile's source user to its target users.";
        public string Category => "Home Screen Companion";

        public IEnumerable<TaskTriggerInfo> GetDefaultTriggers()
        {
            return Array.Empty<TaskTriggerInfo>();
        }

        public async Task Execute(CancellationToken cancellationToken, IProgress<double> progress)
        {
            // One run at a time (see RunGate): a running sync / Run Group finishes first. Shown as
            // running ("Waiting for … to finish") meanwhile.
            IsRunning = true;
            if (RunGate.Busy) Progress.Set($"Waiting for {RunGate.Holder} to finish");
            IDisposable gate;
            try { gate = await RunGate.EnterAsync(Name, _logger, cancellationToken).ConfigureAwait(false); }
            catch { IsRunning = false; Progress.Clear(); throw; }
            using (gate) await ExecuteCore(cancellationToken, progress).ConfigureAwait(false);
        }

        private Task ExecuteCore(CancellationToken cancellationToken, IProgress<double> progress)
        {
            IsRunning = true;
            lock (ExecutionLog) { ExecutionLog.Clear(); }
            _memberOps.Clear();
            LastStartedUtc = DateTime.UtcNow;
            try
            {
                var config = Plugin.Instance?.Configuration;
                if (config == null) return Task.CompletedTask;

                bool debug = config.ExtendedConsoleOutput;
                _log = new RunLog(ExecutionLog, _logger, "[Home Screen]", debug, Progress);
                var startTime = DateTime.Now;
                _log.Rule();
                _log.Info($"Home Screen Sync  ·  {startTime:yyyy-MM-dd HH:mm}");
                // (Not when it is switched off: it then writes nothing.)
                if (config.HomeSyncEnabled) GentleMode.Announce(_log);
                _log.Rule();

                // Dry run: the whole run works on a copy of the settings (memberships, tracking and
                // HomeSyncAdditions change only there and are never saved), every write to Emby is
                // only logged, and a rotating row's turn is not moved on.
                _dry = config.DryRunMode;
                if (_dry)
                {
                    _log.Warn(DryRun.Header);
                    PluginConfiguration? copy = null;
                    try { copy = _jsonSerializer.DeserializeFromString<PluginConfiguration>(_jsonSerializer.SerializeToString(config)); }
                    catch (Exception ex) { _log.Debug($"  Settings could not be copied: {ex.Message}"); }
                    if (copy == null)
                    {
                        _log.Error("Dry run: the settings could not be copied for the simulation — nothing done");
                        LastSyncResult = "Dry run failed.";
                        return Task.CompletedTask;
                    }
                    config = copy;
                }

                if (!config.HomeSyncEnabled)
                {
                    _log.Skip("Home Screen Sync is disabled in Settings — nothing to do");
                    return Task.CompletedTask;
                }

                var profiles = config.EffectiveHomeSyncProfiles()
                    .Where(p => p.Active && !string.IsNullOrWhiteSpace(p.SourceUserId)).ToList();
                if (profiles.Count == 0)
                {
                    _log.Warn("No active profile with a source user in Settings — nothing to sync");
                    LastSyncResult = "No source user configured.";
                    // The last profile removed: what Copy & Sync added for its users still goes.
                    var none = new SyncTotals();
                    RemoveStaleAdditions(config, ManagedRows.Build(config, _libraryManager, _jsonSerializer), UserStatus.Read(_userManager), new HashSet<string>(), new HashSet<string>(), none);
                    if (none.ConfigChanged) SaveRunChanges(config);
                    return Task.CompletedTask;
                }

                var managed = ManagedRows.Build(config, _libraryManager, _jsonSerializer);
                var userStatus = UserStatus.Read(_userManager);
                // A user gets their home screen from one profile only, and a source user is never
                // overwritten by another profile (the page prevents both; old or hand-edited
                // settings are guarded here).
                var sourceKeys = new HashSet<string>(profiles.Select(p => NormId(p.SourceUserId)));
                var handledTargets = new HashSet<string>();
                var totals = new SyncTotals();
                progress.Report(5);

                for (int pi = 0; pi < profiles.Count; pi++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    // One profile failing (e.g. its source user was deleted) never stops the others,
                    // nor the save of what they changed.
                    try { SyncProfile(config, profiles[pi], managed, userStatus, sourceKeys, handledTargets, totals, cancellationToken); }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        totals.Failed++;
                        _log.Error($"Profile of {UserName(NormId(profiles[pi].SourceUserId))} could not be synced — {ex.Message}");
                    }
                    progress.Report(5 + (int)(95.0 * (pi + 1) / profiles.Count));
                }
                RemoveStaleAdditions(config, managed, userStatus, handledTargets, sourceKeys, totals);
                if (totals.ConfigChanged) SaveRunChanges(config);

                int usersDone = totals.Targets - totals.Skipped - totals.Failed;
                int sourceCount = sourceKeys.Count;   // several profiles may share a source user
                if (!_dry)
                {
                    LastSectionsCopied = totals.Copied;
                    LastSyncTime = DateTime.Now.ToString("yyyy-MM-dd HH:mm");
                }
                LastSyncResult = (_dry ? $"Dry run — {totals.Copied} section(s) would be copied to {totals.Targets - totals.Skipped} user(s)"
                                       : $"OK — {totals.Copied} section(s) copied to {totals.Targets - totals.Skipped} user(s)")
                    + (sourceCount > 1 ? $" from {sourceCount} source users." : ".");
                _log.Rule();
                _log.Info(_dry ? "Summary (dry run: nothing was changed)" : "Summary");
                _log.Info($"  Sections:      {totals.Copied} {(_dry ? "would be copied" : "copied")} to {RunLog.Plural(usersDone, "user")}{(totals.Unchanged > 0 ? $", {totals.Unchanged} unchanged" : "")}{(sourceCount > 1 ? $" from {RunLog.Plural(sourceCount, "source user")}" : "")}{(totals.Failed > 0 ? $", {RunLog.Plural(totals.Failed, "user")} failed" : "")}");
                if (userStatus.SummaryLine() is string disabledLine) _log.Info("  " + disabledLine);
                GentleMode.WriteSummary(_log, "  ");
                _log.Info($"  Done in {RunLog.Elapsed(DateTime.Now - startTime)}  ·  {(totals.Failed > 0 ? "✖ Completed with " + RunLog.Plural(totals.Failed, "error") : "✔ Completed")}");
                _log.Rule();
                progress.Report(100);
            }
            catch (OperationCanceledException)
            {
                LastSyncResult = "Cancelled.";
                _log.Warn("Sync was cancelled");
            }
            catch (Exception ex)
            {
                LastSyncResult = $"Error: {ex.Message}";
                _log.Error($"Sync aborted: {ex.Message}");
            }
            finally
            {
                IsRunning = false;
                Progress.Clear();
                PersistLog();
            }

            return Task.CompletedTask;
        }

        private sealed class SyncTotals
        {
            public int Copied, Unchanged, Targets, Failed, Skipped;
            public bool ConfigChanged;   // top-list or source row tracking updated
        }

        // Who this run put on or took off which source / top-list (AddMember, RemoveMember).
        private sealed class MemberOp
        {
            public string Key = "", List = "", UserId = "";
            public bool On;
        }
        private readonly List<MemberOp> _memberOps = new List<MemberOp>();

        // This run is a dry run (set at its start; see ExecuteCore).
        private bool _dry;

        // A log line about a change: marked when the run only simulates it.
        // (After the line's indent, so the log stays lined up.)
        private string D(string text)
        {
            if (!_dry) return text;
            int indent = text.Length - text.TrimStart(' ').Length;
            return text.Substring(0, indent) + "[Dry run] " + text.Substring(indent);
        }

        // Saves what this run changed. The run works on the settings it started with: when they
        // were saved on the page meanwhile, the server holds a new copy, so the run's membership
        // changes and its record of them (HomeSyncAdditions) are carried over to it first. Row
        // tracking is not: the next run finds the rows again.
        private void SaveRunChanges(PluginConfiguration config)
        {
            // Dry run: the changes were made on a copy of the settings and go nowhere.
            if (_dry) { _log.Debug("Dry run — the settings are not saved"); return; }
            var plugin = Plugin.Instance;
            if (plugin == null) return;
            var live = plugin.Configuration;
            if (live != null && !ReferenceEquals(live, config))
            {
                foreach (var op in _memberOps)
                {
                    string userKey = NormId(op.UserId);
                    foreach (var l in UserLists(live, op.Key, op.List))
                    {
                        if (op.On) { if (!IsOn(l, userKey)) l.Add(op.UserId); }
                        else l.RemoveAll(u => NormId(u) == userKey);
                    }
                }
                live.HomeSyncAdditions = (config.HomeSyncAdditions ?? new List<HomeSyncAddition>()).ToList();
                RotatingRow.CarryTracking(config);
                _log.Debug("Settings were saved during the run: its changes to source and top-list users were carried over");
            }
            plugin.SaveUsersAndRows();
        }

        // One profile: the source user's home screen (and library order) to its target users.
        private void SyncProfile(PluginConfiguration config, HomeSyncProfile profile, ManagedRows managed, UserStatus userStatus, HashSet<string> sourceKeys,
            HashSet<string> handledTargets, SyncTotals totals, CancellationToken cancellationToken)
        {
            string sourceKey = NormId(profile.SourceUserId);
            string sourceName = UserName(sourceKey);
            _log.Blank();
            _log.Info($"» {sourceName}");
            if (!Guid.TryParse(profile.SourceUserId, out var srcGuid) || _userManager.GetUserById(srcGuid) == null)
            {
                _log.Warn("The source user of this profile no longer exists in Emby — profile skipped (pick a new source user in Settings)");
                // Its targets are left as they are (what Copy & Sync added for them stays too).
                foreach (var t in profile.TargetUserIds ?? new List<string>()) if (NormId(t).Length > 0) handledTargets.Add(NormId(t));
                return;
            }

            // Targets this profile may write: not the source user of any profile, not already
            // written by an earlier profile.
            var targets = new List<string>();
            foreach (var t in profile.TargetUserIds ?? new List<string>())
            {
                var key = NormId(t);
                if (key.Length == 0) continue;
                if (sourceKeys.Contains(key)) { _log.Warn($"{UserName(key)}: skipped — is the source user of a profile"); continue; }
                if (!handledTargets.Add(key)) { _log.Warn($"{UserName(key)}: skipped — already gets its home screen from another profile"); continue; }
                targets.Add(t);
            }
            if (targets.Count == 0)
            {
                _log.Warn($"No target users selected for {sourceName} — nothing to copy");
                return;
            }

            var sourceSections = _userManager.GetHomeSections(_userManager.GetInternalId(profile.SourceUserId), cancellationToken);
            if (sourceSections?.Sections == null || sourceSections.Sections.Length == 0)
            {
                _log.Warn($"Master user {sourceName} has no home screen sections — nothing to copy");
                return;
            }

            _log.Info($"  Master: {sourceName}  ·  {RunLog.Plural(sourceSections.Sections.Length, "section")}  ·  {RunLog.Plural(targets.Count, "target user")}");
            _log.Section($"Master sections ({sourceName})");
            foreach (var s in sourceSections.Sections)
                _log.Debug($"  [{s.SectionType}] \"{s.CustomName ?? s.Name}\"");

            // The master's rows by identity (RowKey), and those this profile copies.
            var masterRows = sourceSections.Sections.Select(s => (Section: s, Key: managed.RowKey(config, s, sourceKey))).ToList();
            bool selectedOnly = profile.CopiesSelected();
            bool mirror = !selectedOnly && !profile.KeepOwnRows;
            var selected = new HashSet<string>(profile.SelectedRows ?? new List<string>(), StringComparer.OrdinalIgnoreCase);
            var wanted = selectedOnly ? masterRows.Where(r => selected.Contains(r.Key)).ToList() : masterRows;
            var wantedKeys = new HashSet<string>(wanted.Select(r => r.Key), StringComparer.OrdinalIgnoreCase);
            _log.Info("  " + (selectedOnly ? $"Copies {RunLog.Plural(wanted.Count, "selected row")}"
                : mirror ? "Copies everything (exact copy)" : "Copies everything (keeps each user's own rows)"));
            foreach (var key in selected.Where(k => !masterRows.Any(r => string.Equals(r.Key, k, StringComparison.OrdinalIgnoreCase))))
                _log.Skip($"Selected row {RowKeyLabel(key)} is not on {sourceName}'s home screen — not copied");

            for (int i = 0; i < targets.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                _log.Count($"Home Screen Sync — {sourceName}:", i + 1, targets.Count, "users");
                totals.Targets++;

                var targetIdStr = targets[i];
                string targetName = UserName(NormId(targetIdStr));
                // Disabled in Emby: their home screen is left as it is.
                if (userStatus.Skip(targetIdStr))
                {
                    totals.Skipped++;
                    _log.Skip($"{targetName}: skipped — disabled in Emby (home screen left as it is)");
                    continue;
                }
                try
                {
                    var targetInternalId = _userManager.GetInternalId(targetIdStr);
                    string targetKey = NormId(targetIdStr);

                    // The sources and top-lists of the rows this user gets: on them (Copy & Sync
                    // remembers whom it added), and off what it added for rows no longer copied.
                    // An exact copy also takes the user off every other source and top-list, so
                    // the full sync does not put those rows back.
                    if (UpdateMemberships(config, managed, masterRows, wanted, wantedKeys, selectedOnly ? selected : null, mirror, profile.AddToSources, targetIdStr, targetName, targetInternalId, sourceKey, sourceName, cancellationToken))
                        totals.ConfigChanged = true;

                    var notCopied = new List<string>();   // rows this user does not get (said in the log)
                    int copiedHere = selectedOnly
                        ? CopySelectedRows(config, managed, profile, sourceSections.Sections, wanted, targetIdStr, targetName, targetInternalId, totals, notCopied, cancellationToken)
                        : CopyAllRows(config, managed, sourceKey, sourceSections.Sections, mirror, targetIdStr, targetName, targetInternalId, totals, notCopied, cancellationToken);

                    // This user's top-list rows: the one copied from the master, else their
                    // own (put back above), else a new one at the list's Position. Tracked, so the
                    // top-list sync keeps updating it and never adds a second one.
                    foreach (var tl in managed.TopLists)
                    {
                        if (!managed.IsTopListUser(tl, targetKey)) continue;
                        var before = _userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                        var row = before.FirstOrDefault(s => managed.TopListRow(s) == tl);
                        if (row == null && _dry)
                        {
                            _log.Debug($"  [Dry run] {targetName}: + top-list row of '{tl.TagName}' would be added (they have none)");
                            copiedHere++;
                            continue;
                        }
                        if (row == null)
                        {
                            GentleMode.Unpaced();
                            _userManager.AddHomeSection(targetInternalId, managed.NewTopListRow(tl, _jsonSerializer, _libraryManager), cancellationToken);
                            row = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                                .FirstOrDefault(s => !string.IsNullOrEmpty(s.Id) && !before.Any(b => b.Id == s.Id));
                            if (row == null) continue;
                            // Back where it was, else (a new one) at the list's Position.
                            if (!HomeScreenCompanionTask.RestoreRowPosition(_userManager, _jsonSerializer, TopListRowKey(tl), targetIdStr, targetInternalId, row.Id, cancellationToken))
                                HomeScreenCompanionTask.PlaceNewRow(_userManager, targetInternalId, row.Id, RowPlacement.PositionIn(tl.HomeSectionSettings), cancellationToken,
                                    TopListSyncTask.OtherUsers(tl, targetIdStr), row.CustomName);
                            _log.Debug($"  {targetName}: + '{row.CustomName ?? row.Name}' added (top-list row; they had none)");
                            copiedHere++;
                        }
                        var tracked = (tl.HomeSectionTracked ??= new List<HomeSectionTracking>()).FirstOrDefault(t => NormId(t.UserId) == targetKey);
                        if (tracked == null) tl.HomeSectionTracked.Add(new HomeSectionTracking { UserId = targetIdStr, SectionId = row.Id });
                        else if (tracked.SectionId != row.Id) tracked.SectionId = row.Id;
                        else continue;
                        totals.ConfigChanged = true;
                    }

                    // Source rows tracked for this user, so the full sync updates the row it finds
                    // here (copied or kept) and never adds a second one.
                    if (TrackSourceRows(config, managed, targetIdStr, targetInternalId, cancellationToken))
                        totals.ConfigChanged = true;

                    _log.Ok($"{targetName}: {RunLog.Plural(copiedHere, selectedOnly ? "selected row" : "section")} {(_dry ? "would be copied" : "copied")}"
                        + (notCopied.Count > 0 ? $"  ·  not copied: {string.Join(", ", notCopied)}" : ""));
                    // Gentle mode: this user's home screen is done; the pause comes now.
                    GentleMode.UnitDone(cancellationToken);
                }
                catch (Exception ex)
                {
                    totals.Failed++;
                    _log.Error($"{targetName}: could not copy home screen — {ex.Message}");
                }
            }

            if (profile.LibraryOrder) CopyLibraryOrder(profile.SourceUserId, sourceName, targets, userStatus);
        }

        // A row as Emby stores it, without its id: to tell whether a user's rows already are the master's.
        private string RowKey(ContentSection section)
        {
            try
            {
                var c = _jsonSerializer.DeserializeFromString<ContentSection>(_jsonSerializer.SerializeToString(section));
                typeof(ContentSection).GetProperty("Id")?.SetValue(c, null);
                return _jsonSerializer.SerializeToString(c);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return Guid.NewGuid().ToString("N"); }
        }

        // Copy all: the user's home screen replaced by the master's. Rows of sources and top-lists
        // the user is on and the master is not are kept (put back at their place), unless it is
        // an exact copy (mirror: the user is already off those, see UpdateMemberships).
        private int CopyAllRows(PluginConfiguration config, ManagedRows managed, string sourceKey, ContentSection[] masterSections, bool mirror,
            string targetIdStr, string targetName, long targetInternalId, SyncTotals totals, List<string> notCopied, CancellationToken cancellationToken)
        {
            var existing = _userManager.GetHomeSections(targetInternalId, cancellationToken);
            string targetKey = NormId(targetIdStr);

            // Per-user HSC playlist rows (e.g. Your Next Watch) that an earlier sync copied
            // here pointing at another user's playlist: say what is re-pointed or removed.
            foreach (var s in existing?.Sections ?? Array.Empty<ContentSection>())
            {
                var row = managed.PlaylistRow(s);
                if (row == null) continue;
                string label = s.CustomName ?? s.Name ?? row.Name;
                if (!managed.PlaylistOwners.TryGetValue(s.ParentId, out var owner) || owner == targetKey) continue;
                string ownerName = UserName(owner);
                if (row.PlaylistFor(targetKey) != null)
                    _log.Info($"  {targetName}: '{label}' row pointed at {ownerName}'s playlist — now points at {targetName}'s own");
                else
                    _log.Skip($"{targetName}: removed copied '{label}' row (belongs to {ownerName})");
            }

            // Top-list rows: only for the list's own users. A row of a list the master
            // is not on is kept (put back below at its place); one copied here earlier
            // for a list this user is not on goes.
            // A source's row (tag / collection / playlist row) the same way: a user of the
            // source keeps it when the master is not one of its users.
            var kept = new List<KeptRow>();
            var existingSections = existing?.Sections ?? Array.Empty<ContentSection>();
            for (int idx = 0; idx < existingSections.Length; idx++)
            {
                var s = existingSections[idx];
                var tl = managed.TopListRow(s);
                if (tl != null)
                {
                    if (!managed.IsTopListUser(tl, targetKey))
                        _log.Skip($"{targetName}: removed copied '{s.CustomName ?? s.Name}' row (top-list for other users)");
                    else if (!mirror && !managed.MasterHasRow(tl, masterSections) && !kept.Any(k => k.TopList == tl))
                        kept.Add(new KeptRow { Index = idx, Row = s, TopList = tl, PositionKey = TopListRowKey(tl) });
                    continue;
                }
                if (mirror) continue;
                // (Not a copied playlist row that shows another user's playlist.)
                if (managed.RotatingRowOf(s, targetKey) == null && managed.PlaylistRow(s) != null && managed.PlaylistOwners.TryGetValue(s.ParentId, out var plOwner) && plOwner != targetKey) continue;
                var tc = managed.SourceRow(config, s, targetKey);
                if (tc != null && !managed.MasterHasSourceRow(config, tc, sourceKey, masterSections) && !kept.Any(k => k.Source == tc))
                    kept.Add(new KeptRow { Index = idx, Row = s, Source = tc, PositionKey = SourceRowKey(tc) });
            }
            if (!_dry)
                foreach (var k in kept)
                    HomeScreenCompanionTask.RememberRowPosition(_userManager, _jsonSerializer, k.PositionKey, targetIdStr, targetInternalId, k.Row.Id, cancellationToken);

            var copies = new List<(ContentSection Section, ContentSection Copy)>();
            foreach (var section in masterSections)
            {
                var copy = PrepareCopy(config, managed, section, sourceKey, targetIdStr, targetKey, targetName, notCopied);
                if (copy != null) copies.Add((section, copy));
            }
            // Row shuffle: the rows of its sets in this user's own order (as Schedule Switch puts them),
            // not the master's, so a user with fewer of a set's rows is not written again every time.
            var shuffled = RowShuffle.CopyOrder(config, copies.Select(c => managed.RowKey(config, c.Section, sourceKey)).ToList(), RunGate.ScheduleNow);
            copies = shuffled.Select(i => copies[i]).ToList();
            // The user's rows already are the master's (the same rows in the same order, none kept
            // aside): nothing is written. Deleting and adding them all again would write every row
            // of every user on every sync, and give each row a new id.
            if (kept.Count == 0 && existingSections.Length == copies.Count
                && existingSections.Select(RowKey).SequenceEqual(copies.Select(c => RowKey(c.Copy))))
            {
                _log.Debug($"  {targetName}: {RunLog.Plural(copies.Count, "section")} already as the master's — nothing written");
                totals.Unchanged += copies.Count;
                // (The same rows in the same order: each copy is the user's row at its index.)
                if (RecordCopyAllRows(config, targetIdStr, copies.Select((c, i) => (managed.RowKey(config, c.Section, sourceKey), existingSections[i].Id ?? "")).ToList()))
                    totals.ConfigChanged = true;
                return 0;
            }

            if (existingSections.Length > 0 && _dry)
                _log.Debug($"  [Dry run] {targetName}: {existingSections.Length} existing sections would be replaced");
            else if (existingSections.Length > 0)
            {
                _log.Debug($"  {targetName}: replacing {existingSections.Length} existing sections");
                var idsToDelete = existingSections
                    .Where(s => !string.IsNullOrEmpty(s.Id))
                    .Select(s => s.Id)
                    .ToArray();
                if (idsToDelete.Length > 0)
                    _userManager.DeleteHomeSections(targetInternalId, idsToDelete, cancellationToken);
            }

            int copiedHere = 0;
            var recorded = new List<(string Key, string SectionId)>();
            foreach (var (section, copy) in copies)
            {
                _log.Debug(D($"  {targetName}: + [{section.SectionType}] \"{copy.CustomName ?? copy.Name}\""));
                if (_dry) { totals.Copied++; copiedHere++; continue; }
                var rotating = managed.RotatingRowOf(section, sourceKey);
                string rowKey = managed.RowKey(config, section, sourceKey);
                bool record = IsRecordedKey(config, rowKey, targetKey);
                var beforeAdd = rotating != null || record ? _userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>() : null;
                GentleMode.Unpaced();
                _userManager.AddHomeSection(targetInternalId, copy, cancellationToken);
                if (rotating != null && TrackRotatingRow(rotating, beforeAdd!, copy, targetIdStr, targetInternalId, cancellationToken)) totals.ConfigChanged = true;
                if (record)
                {
                    var added = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                        .FirstOrDefault(s => !string.IsNullOrEmpty(s.Id) && !beforeAdd!.Any(b => b.Id == s.Id));
                    if (added != null) recorded.Add((rowKey, added.Id));
                }
                totals.Copied++;
                copiedHere++;
            }
            if (!_dry && RecordCopyAllRows(config, targetIdStr, recorded)) totals.ConfigChanged = true;

            // The kept rows back at their places, top to bottom (each lands at its old index).
            foreach (var k in kept.OrderBy(k => k.Index))
            {
                var before = _userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                // (Not when a row copied from the master already is that source's row.)
                ContentSection? row = k.Source != null
                    ? before.FirstOrDefault(s => managed.TopListRow(s) == null && managed.SourceRow(config, s, targetKey) == k.Source)
                    : null;
                // Dry run: nothing was replaced, so the kept row is still there as it was.
                if (_dry) { _log.Debug($"  [Dry run] {targetName}: = '{k.Row.CustomName ?? k.Row.Name}' would be kept ({(k.Source != null ? "source row; the master is not one of its users" : "top-list row")})"); continue; }
                if (row == null)
                {
                    GentleMode.Unpaced();
                    _userManager.AddHomeSection(targetInternalId, CopySection(k.Row), cancellationToken);
                    row = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                        .FirstOrDefault(s => !string.IsNullOrEmpty(s.Id) && !before.Any(b => b.Id == s.Id));
                    if (row == null) continue;
                    HomeScreenCompanionTask.RestoreRowPosition(_userManager, _jsonSerializer, k.PositionKey, targetIdStr, targetInternalId, row.Id, cancellationToken);
                    copiedHere++;
                    // A kept rotating row has a new id now, and is known only by its id.
                    if (RotatingRow.Is(k.Source)) { RotatingRow.Track(k.Source!, managed.SourceUserId(k.Source!, targetKey) ?? targetIdStr, row.Id, row); totals.ConfigChanged = true; }
                }
                _log.Debug($"  {targetName}: = '{row.CustomName ?? row.Name}' kept ({(k.Source != null ? "source row; the master is not one of its users" : "top-list row")})");
            }
            return copiedHere;
        }

        // Copy selected: only the selected rows, each updated where the user has it, else added
        // next to the row above it on the master's home screen. The user's other rows stay.
        private int CopySelectedRows(PluginConfiguration config, ManagedRows managed, HomeSyncProfile profile, ContentSection[] masterSections, List<(ContentSection Section, string Key)> wanted,
            string targetIdStr, string targetName, long targetInternalId, SyncTotals totals, List<string> notCopied, CancellationToken cancellationToken)
        {
            string targetKey = NormId(targetIdStr);
            string sourceKey = NormId(profile.SourceUserId);
            var additions = config.HomeSyncAdditions ??= new List<HomeSyncAddition>();
            int copiedHere = 0;
            // Rows already written this run: two master rows with the same key (e.g. the same
            // title) each get their own row instead of the second overwriting the first.
            var done = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var (section, key) in wanted)
            {
                var copy = PrepareCopy(config, managed, section, sourceKey, targetIdStr, targetKey, targetName, notCopied);
                if (copy == null) continue;
                var rotating = managed.RotatingRowOf(section, sourceKey);
                string label = copy.CustomName ?? copy.Name ?? section.SectionType ?? "";
                var current = _userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                // A row of no source or top-list, or of a source the user is not on, is known only
                // by the row Copy & Sync added (its record): a row of the user's own with the same
                // title is never taken. Older records without the row's id: by the key, once.
                bool recorded = IsRecordedKey(config, key, targetKey);
                ContentSection? match = null;
                if (recorded)
                {
                    var records = additions.Where(a => a.List == HomeSyncAddition.Row && NormId(a.UserId) == targetKey && string.Equals(a.Key, key, StringComparison.OrdinalIgnoreCase)).ToList();
                    // (A record whose row the user deleted goes.)
                    foreach (var r in records.Where(r => !string.IsNullOrEmpty(r.SectionId) && !current.Any(s => s.Id == r.SectionId)).ToList())
                    {
                        additions.Remove(r); records.Remove(r); totals.ConfigChanged = true;
                    }
                    foreach (var r in records)
                    {
                        match = string.IsNullOrEmpty(r.SectionId)
                            ? current.FirstOrDefault(s => !done.Contains(s.Id ?? "") && IsRow(config, managed, s, key, targetKey, sourceKey))
                            : current.FirstOrDefault(s => s.Id == r.SectionId && !done.Contains(s.Id ?? ""));
                        if (match == null)
                        {
                            if (string.IsNullOrEmpty(r.SectionId)) { additions.Remove(r); totals.ConfigChanged = true; }
                            continue;
                        }
                        if (r.SectionId != match.Id) { r.SectionId = match.Id; totals.ConfigChanged = true; }
                        // A row Copy all copied here: Copy selected's own from now on (unticking removes it).
                        if (r.FromCopyAll && !_dry) { r.FromCopyAll = false; totals.ConfigChanged = true; }
                        break;
                    }
                }
                else match = current.FirstOrDefault(s => !done.Contains(s.Id ?? "") && IsRow(config, managed, s, key, targetKey, sourceKey));
                if (_dry)
                {
                    if (match != null) done.Add(match.Id ?? "");
                    _log.Debug(match != null ? $"  [Dry run] {targetName}: = '{label}' would be updated"
                                             : $"  [Dry run] {targetName}: + [{section.SectionType}] \"{label}\" would be added");
                }
                else if (match != null)
                {
                    typeof(ContentSection).GetProperty("Id")?.SetValue(copy, match.Id);
                    // The user's row already as the master's: not written again.
                    bool changed = HomeScreenCompanionTask.SectionKey(_jsonSerializer, copy) != HomeScreenCompanionTask.SectionKey(_jsonSerializer, match);
                    if (changed)
                    {
                        GentleMode.Unpaced();
                        _userManager.UpdateHomeSection(targetInternalId, copy, cancellationToken);
                    }
                    done.Add(match.Id ?? "");
                    if (rotating != null) { RotatingRow.Track(rotating, managed.SourceUserId(rotating, targetKey) ?? targetIdStr, match.Id ?? "", copy); totals.ConfigChanged = true; }
                    _log.Debug($"  {targetName}: = '{label}' {(changed ? "updated" : "unchanged")}");
                }
                else
                {
                    GentleMode.Unpaced();
                    _userManager.AddHomeSection(targetInternalId, copy, cancellationToken);
                    var added = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                        .FirstOrDefault(s => !string.IsNullOrEmpty(s.Id) && !current.Any(b => b.Id == s.Id));
                    if (added != null)
                    {
                        done.Add(added.Id);
                        if (rotating != null) { RotatingRow.Track(rotating, managed.SourceUserId(rotating, targetKey) ?? targetIdStr, added.Id, copy); totals.ConfigChanged = true; }
                        // Below the row that is above it on the master's home screen. When this user
                        // does not have that row, PlaceNewRow looks on the master's screen (the
                        // reference user) for the nearest row above it that this user has; else the top.
                        int at = Array.FindIndex(masterSections, s => s.Id == section.Id);
                        string position = at > 0 ? "after:" + HomeScreenCompanionTask.PositionKeysOf(_userManager, _userManager.GetInternalId(profile.SourceUserId), masterSections)(masterSections[at - 1]) : "top";
                        HomeScreenCompanionTask.PlaceNewRow(_userManager, targetInternalId, added.Id, position, cancellationToken,
                            new[] { profile.SourceUserId }, copy.CustomName);
                        // Remembered (with the row's id), so it is updated next time and unticking
                        // removes this row again.
                        if (recorded)
                        {
                            additions.Add(new HomeSyncAddition { List = HomeSyncAddition.Row, Key = key, UserId = targetIdStr, SectionId = added.Id });
                            totals.ConfigChanged = true;
                        }
                    }
                    _log.Debug($"  {targetName}: + [{section.SectionType}] \"{label}\"");
                }
                totals.Copied++;
                copiedHere++;
            }
            return copiedHere;
        }

        // A row only Copy & Sync can tell apart from a row of the user's own (no source or top-list
        // the user is on): known by the record of the row it added (HomeSyncAdditions, "row").
        private static bool IsRecordedKey(PluginConfiguration config, string key, string targetKey)
            => key.StartsWith(RowPrefix, StringComparison.Ordinal)
               || (key.StartsWith(SrcPrefix, StringComparison.Ordinal) && !UserLists(config, key, HomeSyncAddition.Home).Any(l => IsOn(l, targetKey)));

        // Copy all: this user's records of the rows it copied (FromCopyAll), replaced by the rows it
        // copied now, so a later switch to Copy selected finds them by id instead of adding them
        // again. Only the rows IsRecordedKey says are known that way. True when they changed.
        private bool RecordCopyAllRows(PluginConfiguration config, string targetIdStr, List<(string Key, string SectionId)> rows)
        {
            if (_dry) return false;
            string targetKey = NormId(targetIdStr);
            var additions = config.HomeSyncAdditions ??= new List<HomeSyncAddition>();
            var mine = additions.Where(a => a.List == HomeSyncAddition.Row && a.FromCopyAll && NormId(a.UserId) == targetKey).ToList();
            var want = rows.Where(r => !string.IsNullOrEmpty(r.SectionId) && IsRecordedKey(config, r.Key, targetKey)).ToList();
            if (mine.Count == want.Count && mine.Zip(want, (a, w) => string.Equals(a.Key, w.Key, StringComparison.OrdinalIgnoreCase) && a.SectionId == w.SectionId).All(same => same))
                return false;
            foreach (var a in mine) additions.Remove(a);
            foreach (var w in want)
                additions.Add(new HomeSyncAddition { List = HomeSyncAddition.Row, Key = w.Key, UserId = targetIdStr, SectionId = w.SectionId, FromCopyAll = true });
            return true;
        }

        // The copy of a master row for this user; null when they do not get it (said in notCopied).
        // Per-user HSC playlist rows show the user's own playlist, top-list rows go only to the
        // list's own users, a rotating row only to the source's own users (with what that user may
        // see; a copy for anyone else would never move on); every other row is copied as it is.
        private ContentSection? PrepareCopy(PluginConfiguration config, ManagedRows managed, ContentSection section, string masterKey, string targetIdStr, string targetKey, string targetName, List<string> notCopied)
        {
            var copy = CopySection(section);
            var rotating = managed.RotatingRowOf(section, masterKey);
            if (rotating != null)
            {
                string title = section.CustomName ?? section.Name ?? "";
                if (managed.SourceUserId(rotating, targetKey) == null)
                {
                    _log.Debug($"  {targetName}: – '{title}' skipped (rotating row for other users)");
                    notCopied.Add($"'{title}' (rotating row: not one of its users)");
                    return null;
                }
                var pick = RotatingRow.PickFor(rotating, targetIdStr, RotatingRow.Turn(rotating, _userManager, _libraryManager, _jsonSerializer, save: !_dry), _userManager, _libraryManager, _jsonSerializer);
                if (pick == null)
                {
                    _log.Debug($"  {targetName}: – '{title}' skipped (rotating row: nothing in its list they may see)");
                    notCopied.Add($"'{title}' (rotating row: nothing in its list they may see)");
                    return null;
                }
                return RotatingRow.Build(rotating, pick, config, _libraryManager, _jsonSerializer, copy);
            }
            var row = managed.PlaylistRow(section);
            if (row != null)
            {
                var own = row.PlaylistFor(targetKey);
                if (own == null)
                {
                    _log.Debug($"  {targetName}: – '{section.CustomName ?? section.Name}' skipped (no own playlist from that source yet)");
                    notCopied.Add($"'{section.CustomName ?? section.Name}' (no own playlist yet: made by the next full sync)");
                    return null;
                }
                copy.ParentId = own;
            }
            var topList = managed.TopListRow(section);
            if (topList != null && !managed.IsTopListUser(topList, targetKey))
            {
                _log.Debug($"  {targetName}: – '{section.CustomName ?? section.Name}' skipped (top-list for other users)");
                notCopied.Add($"'{section.CustomName ?? section.Name}' (top-list: not one of its users)");
                return null;
            }
            return copy;
        }

        // A rotating row just added for the user: tracked by its new id, right away (it has no title
        // the source could find it by later).
        private bool TrackRotatingRow(TagConfig rotating, ContentSection[] before, ContentSection written, string targetIdStr, long targetInternalId, CancellationToken cancellationToken)
        {
            var added = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                .FirstOrDefault(s => !string.IsNullOrEmpty(s.Id) && !before.Any(b => b.Id == s.Id));
            if (added == null) return false;
            string targetKey = NormId(targetIdStr);
            RotatingRow.Track(rotating, (rotating.HomeSectionUserIds ?? new List<string>()).FirstOrDefault(u => NormId(u) == targetKey) ?? targetIdStr, added.Id, written);
            return true;
        }

        // The user on the sources and top-lists of the rows they get from the master (remembered
        // in HomeSyncAdditions when Copy & Sync put them there), and off what Copy & Sync added
        // for rows they no longer get. Copy selected also removes those rows (Copy all replaces
        // the whole home screen anyway). An exact copy (mirror) takes the user off every other
        // source and top-list too. selected: the ticked rows (Copy selected), null for Copy all.
        // True when the settings changed.
        private bool UpdateMemberships(PluginConfiguration config, ManagedRows managed, List<(ContentSection Section, string Key)> masterRows,
            List<(ContentSection Section, string Key)> wanted, HashSet<string> wantedKeys, HashSet<string>? selected,
            bool mirror, bool addToSources, string targetIdStr, string targetName, long targetInternalId, string sourceKey, string sourceName, CancellationToken cancellationToken)
        {
            string targetKey = NormId(targetIdStr);
            bool selectedOnly = selected != null;
            var additions = config.HomeSyncAdditions ??= new List<HomeSyncAddition>();
            bool changed = false;
            // The master's rows that are no source's or top-list's row (see MirrorMayRemove).
            var unknownMasterRows = masterRows.Where(w => w.Key.StartsWith(RowPrefix, StringComparison.Ordinal)).Select(w => w.Section).ToArray();

            // Rows no longer copied here: what Copy & Sync added for them goes. Not while a row the
            // profile still copies is only missing from the master's home screen for now (its
            // source switched off or outside its schedule, its list not made yet): the user would
            // lose the membership, and the row its place, until the master has it again.
            var gone = additions.Where(a => NormId(a.UserId) == targetKey
                && (!wantedKeys.Contains(a.Key) || (a.List == HomeSyncAddition.Row && !selectedOnly && !a.FromCopyAll))
                && !(a.List != HomeSyncAddition.Row && (selected == null || selected.Contains(a.Key))
                     && UserLists(config, a.Key, a.List).Count > 0 && !MirrorMayRemove(config, managed, a.Key, unknownMasterRows))).ToList();
            if (gone.Count > 0)
            {
                if (selectedOnly)
                {
                    // Removed: a row unticked (or no longer on the master's home screen while ticked),
                    // and a row of the user's own playlist (the full sync deletes the playlist). A row
                    // only left out by a switch from Copy all stays, as a plain copy (see RemoveMember).
                    // Found before the user is taken off the source (a source row is known by its users).
                    // (A row Copy all recorded and that is not ticked stays too: FromCopyAll.)
                    var removed = gone.Where(a => (a.List == HomeSyncAddition.Row && !a.FromCopyAll) || a.List == HomeSyncAddition.Playlist
                        || a.Picked || selected!.Contains(a.Key)).ToList();
                    // A row Copy & Sync added is known by its id (never a row of the user's own with
                    // the same title), the others by their key.
                    bool ById(HomeSyncAddition a) => a.List == HomeSyncAddition.Row && !string.IsNullOrEmpty(a.SectionId);
                    var goneIds = new HashSet<string>(removed.Where(ById).Select(a => a.SectionId));
                    var goneKeys = new HashSet<string>(removed.Where(a => !ById(a)).Select(a => a.Key), StringComparer.OrdinalIgnoreCase);
                    var rows = (_userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                        .Where(s => !string.IsNullOrEmpty(s.Id) && (goneIds.Contains(s.Id) || goneKeys.Any(k => IsRow(config, managed, s, k, targetKey, sourceKey)))).ToList();
                    if (rows.Count > 0 && _dry)
                        foreach (var s in rows) _log.Skip($"[Dry run] {targetName}: '{s.CustomName ?? s.Name}' row would be removed (no longer selected)");
                    else if (rows.Count > 0)
                    {
                        _userManager.DeleteHomeSections(targetInternalId, rows.Select(s => s.Id).ToArray(), cancellationToken);
                        foreach (var s in rows) _log.Skip($"{targetName}: removed '{s.CustomName ?? s.Name}' row (no longer selected)");
                    }
                }
                foreach (var a in gone)
                {
                    if (a.List != HomeSyncAddition.Row && RemoveMember(config, managed, a.Key, a.List, targetKey, untrack: true))
                        _log.Info(D($"  {targetName}: taken off {ListLabel(a.Key, a.List)} again (no longer gets that row through Copy & Sync)"));
                    additions.Remove(a);
                }
                changed = true;
            }

            // On the lists of the rows they get, when the profile says so (AddToSources). Else a
            // top-list row goes only to the list's own users (PrepareCopy), as before 4.4.3.
            foreach (var (section, key) in wanted)
            {
                if (!addToSources) break;
                if (!key.StartsWith(SrcPrefix, StringComparison.Ordinal) && !key.StartsWith(TlPrefix, StringComparison.Ordinal)) continue;
                changed |= AddMember(config, managed, key, HomeSyncAddition.Home, targetIdStr, targetName, sourceName);
                if (managed.PlaylistRow(section) != null)
                    changed |= AddMember(config, managed, key, HomeSyncAddition.Playlist, targetIdStr, targetName, sourceName);
            }

            // Which rows are ticked now (Copy selected), so only those are removed when unticked.
            foreach (var a in additions.Where(a => NormId(a.UserId) == targetKey && a.List != HomeSyncAddition.Row))
            {
                bool picked = selectedOnly && selected!.Contains(a.Key);
                if (a.Picked != picked) { a.Picked = picked; changed = true; }
            }

            // An exact copy that may change the lists (AddToSources): off every source and top-list
            // whose row the master does not have, when the master would have it now if it were on it
            // (see MirrorMayRemove). Without AddToSources nobody's lists change: the home screen is
            // only replaced, and the user's own rows come back with the full sync, as before 4.4.3.
            if (mirror && addToSources)
            {
                foreach (var key in MemberKeys(config, targetKey).Where(k => !wantedKeys.Contains(k)).ToList())
                {
                    if (!MirrorMayRemove(config, managed, key, unknownMasterRows))
                    {
                        _log.Debug($"  {targetName}: stays on {ListLabel(key, HomeSyncAddition.Home)} (switched off, outside its schedule, or the master's row could not be told apart)");
                        continue;
                    }
                    if (RemoveMember(config, managed, key, HomeSyncAddition.Home, targetKey, untrack: true))
                        _log.Info(D($"  {targetName}: taken off {ListLabel(key, HomeSyncAddition.Home)} (exact copy of {sourceName}'s home screen)"));
                    additions.RemoveAll(a => NormId(a.UserId) == targetKey && string.Equals(a.Key, key, StringComparison.OrdinalIgnoreCase));
                    changed = true;
                }
            }
            return changed;
        }

        // An exact copy takes the user off a source or top-list only when its row would be on the
        // master's home screen now if the master were one of its users. Not for a source switched
        // off, nor one outside its schedule whose row is removed then (a tag row stays, titled
        // [INACTIVE], and is copied like any row), nor when the master has a row with the source's
        // title that is no source's row (it may be this source's row, copied to the master by hand),
        // nor while no user has the row yet (a new source or top-list before the full sync made
        // its rows or library): the user would lose a membership for good.
        private bool MirrorMayRemove(PluginConfiguration config, ManagedRows managed, string key, ContentSection[] unknownMasterRows)
        {
            if (key.StartsWith(SrcPrefix, StringComparison.Ordinal))
            {
                var entries = (config.Tags ?? new List<TagConfig>()).Where(t => string.Equals(SourceKey(t.Name, t.Tag), key, StringComparison.OrdinalIgnoreCase)).ToList();
                if (entries.Count == 0) return false;
                if (!entries.Any(tc => (tc.HomeSectionTracked?.Count ?? 0) > 0)) return false;
                foreach (var tc in entries)
                {
                    if (!tc.Active) return false;
                    if (!HomeScreenCompanionTask.IsScheduleActive(tc.ActiveIntervals, RunGate.ScheduleNow) && !HomeScreenCompanionTask.IsTagRow(tc, _jsonSerializer)) return false;
                    if (unknownMasterRows.Any(s => managed.CouldBeSourceRow(s, tc))) return false;
                }
                return true;
            }
            if (key.StartsWith(TlPrefix, StringComparison.Ordinal))
            {
                var tl = (config.TopLists ?? new List<TopListHomeSection>()).FirstOrDefault(t => IsTopList(t.TagName, key));
                if (tl == null) return false;
                if (string.IsNullOrEmpty(tl.HomeSectionLibraryId) || tl.HomeSectionLibraryId == "auto" || (tl.HomeSectionTracked?.Count ?? 0) == 0) return false;
                if (!tl.FromSource) return true;
                var owner = (config.Tags ?? new List<TagConfig>()).FirstOrDefault(t => SourceTopLists.IsOn(t) && IsTopList(t.Tag, key));
                return owner != null && owner.Active;
            }
            return false;
        }

        // Every source and top-list key whose home row this user is selected for.
        private static List<string> MemberKeys(PluginConfiguration config, string userKey)
        {
            var keys = new List<string>();
            foreach (var tc in config.Tags ?? new List<TagConfig>())
            {
                if (!tc.EnableHomeSection || !IsOn(tc.HomeSectionUserIds, userKey)) continue;
                keys.Add(SourceTopLists.IsOn(tc) ? TopListKey(tc.Tag) : SourceKey(tc.Name, tc.Tag));
            }
            foreach (var tl in config.TopLists ?? new List<TopListHomeSection>())
                if (!tl.FromSource && IsOn(tl.HomeSectionUserIds, userKey)) keys.Add(TopListKey(tl.TagName));
            return keys.Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        }

        // Puts the user on the lists of a row key (UserLists); remembered when they were not on it.
        private bool AddMember(PluginConfiguration config, ManagedRows managed, string key, string list, string userId, string targetName, string sourceName)
        {
            var lists = UserLists(config, key, list);
            if (lists.Count == 0) return false;
            string userKey = NormId(userId);
            bool wasOn = IsOn(lists[0], userKey);
            bool changed = false;
            foreach (var l in lists)
                if (!IsOn(l, userKey)) { l.Add(userId); changed = true; }
            if (!wasOn)
            {
                var additions = config.HomeSyncAdditions ??= new List<HomeSyncAddition>();
                if (!HasAddition(additions, list, key, userKey))
                    additions.Add(new HomeSyncAddition { List = list, Key = key, UserId = userId });
                _log.Info(D($"  {targetName}: added to {ListLabel(key, list)} (gets that row from {sourceName})"));
                changed = true;
            }
            if (changed)
            {
                _memberOps.Add(new MemberOp { Key = key, List = list, UserId = userId, On = true });
                if (key.StartsWith(TlPrefix, StringComparison.Ordinal)) managed.SetTopListUser(key, userKey, true);
            }
            return changed;
        }

        // Takes the user off the lists of a row key. untrack: the source's / top-list's tracking of
        // the user's row goes too, so the syncs leave the row alone: Copy & Sync removed or replaced
        // it itself, or it stays as a plain copy, as before 4.4.3. Else the full sync removes it.
        private bool RemoveMember(PluginConfiguration config, ManagedRows managed, string key, string list, string userKey, bool untrack)
        {
            bool changed = false;
            foreach (var l in UserLists(config, key, list))
                changed |= l.RemoveAll(u => NormId(u) == userKey) > 0;
            if (changed)
            {
                _memberOps.Add(new MemberOp { Key = key, List = list, UserId = userKey, On = false });
                if (key.StartsWith(TlPrefix, StringComparison.Ordinal)) managed.SetTopListUser(key, userKey, false);
            }
            if (untrack && list == HomeSyncAddition.Home)
            {
                if (key.StartsWith(SrcPrefix, StringComparison.Ordinal))
                {
                    // (A rotating row stays tracked: as a plain copy it would never move on, so the
                    // full sync removes it now that they are off the source.)
                    foreach (var tc in (config.Tags ?? new List<TagConfig>()).Where(t => !RotatingRow.Is(t) && string.Equals(SourceKey(t.Name, t.Tag), key, StringComparison.OrdinalIgnoreCase)))
                        tc.HomeSectionTracked?.RemoveAll(t => NormId(t.UserId) == userKey);
                }
                else if (key.StartsWith(TlPrefix, StringComparison.Ordinal))
                {
                    foreach (var tl in (config.TopLists ?? new List<TopListHomeSection>()).Where(t => IsTopList(t.TagName, key)))
                        tl.HomeSectionTracked?.RemoveAll(t => NormId(t.UserId) == userKey);
                }
            }
            return changed;
        }

        // The user lists a row key's users are on: "src:<group>" — the group's entries (home:
        // HomeSectionUserIds, playlist: PlaylistUserIds of those making playlists); "tl:<tag>" —
        // the top-list, and for a source's own top-list also that source (the list follows it on
        // every settings save). The first list says whether the user was already on it.
        private static List<List<string>> UserLists(PluginConfiguration config, string key, string list)
        {
            var lists = new List<List<string>>();
            if (key.StartsWith(SrcPrefix, StringComparison.Ordinal))
            {
                foreach (var tc in config.Tags ?? new List<TagConfig>())
                {
                    if (!string.Equals(SourceKey(tc.Name, tc.Tag), key, StringComparison.OrdinalIgnoreCase)) continue;
                    if (list == HomeSyncAddition.Home) lists.Add(tc.HomeSectionUserIds ??= new List<string>());
                    else if (list == HomeSyncAddition.Playlist && tc.EnablePlaylist) lists.Add(tc.PlaylistUserIds ??= new List<string>());
                }
            }
            else if (key.StartsWith(TlPrefix, StringComparison.Ordinal) && list == HomeSyncAddition.Home)
            {
                var tl = (config.TopLists ?? new List<TopListHomeSection>()).FirstOrDefault(t => IsTopList(t.TagName, key));
                if (tl != null)
                {
                    if (tl.FromSource)
                    {
                        var owner = (config.Tags ?? new List<TagConfig>()).FirstOrDefault(tc => SourceTopLists.IsOn(tc) && IsTopList(tc.Tag, key));
                        if (owner != null) lists.Add(owner.HomeSectionUserIds ??= new List<string>());
                    }
                    lists.Add(tl.HomeSectionUserIds ??= new List<string>());
                }
            }
            return lists;
        }

        // A row on the user's home screen is the row of this key: as the user's own row, else (a
        // source row copied to a user who is not on that source) as the master's row.
        private static bool IsRow(PluginConfiguration config, ManagedRows managed, ContentSection s, string key, string userKey, string masterKey)
            => string.Equals(managed.RowKey(config, s, userKey), key, StringComparison.OrdinalIgnoreCase)
            || (key.StartsWith(SrcPrefix, StringComparison.Ordinal) && string.Equals(managed.RowKey(config, s, masterKey), key, StringComparison.OrdinalIgnoreCase));

        // A top-list (by its tag) is the list of a "tl:" row key.
        private static bool IsTopList(string? tag, string key) => string.Equals(TopListKey(tag), key, StringComparison.OrdinalIgnoreCase);

        private static bool IsOn(List<string>? users, string userKey) => (users ?? new List<string>()).Any(u => NormId(u) == userKey);

        private static bool HasAddition(List<HomeSyncAddition> additions, string list, string key, string userKey)
            => additions.Any(a => a.List == list && NormId(a.UserId) == userKey && string.Equals(a.Key, key, StringComparison.OrdinalIgnoreCase));

        // Source rows of this user tracked by the row found on their home screen (by its tracked
        // id, else its title), so the full sync updates that row and never adds a second one.
        private bool TrackSourceRows(PluginConfiguration config, ManagedRows managed, string targetIdStr, long targetInternalId, CancellationToken cancellationToken)
        {
            string targetKey = NormId(targetIdStr);
            bool changed = false;
            var seen = new HashSet<TagConfig>();
            foreach (var s in _userManager.GetHomeSections(targetInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
            {
                if (managed.TopListRow(s) != null) continue;
                var tc = managed.SourceRow(config, s, targetKey);
                if (tc == null || !seen.Add(tc)) continue;
                var tracked = (tc.HomeSectionTracked ??= new List<HomeSectionTracking>()).FirstOrDefault(t => NormId(t.UserId) == targetKey);
                if (tracked != null && tracked.SectionId == s.Id) continue;
                if (tracked != null) tracked.SectionId = s.Id;
                else tc.HomeSectionTracked.Add(new HomeSectionTracking { UserId = managed.SourceUserId(tc, targetKey) ?? targetIdStr, SectionId = s.Id });
                changed = true;
            }
            return changed;
        }

        // What Copy & Sync added for users it no longer copies to (taken off the profile, or the
        // profile removed): taken away again. Not for users of a paused profile, nor of one without
        // a source user yet (they keep what they have), nor for source users, nor for users disabled
        // in Emby (left as they are, like the sync does; done once they are enabled again). Their
        // rows stay, as plain copies (as before 4.4.3), except a row of their own playlist: the full
        // sync deletes the playlist and that row with it.
        private void RemoveStaleAdditions(PluginConfiguration config, ManagedRows managed, UserStatus userStatus, HashSet<string> handledTargets, HashSet<string> sourceKeys, SyncTotals totals)
        {
            var additions = config.HomeSyncAdditions ?? new List<HomeSyncAddition>();
            if (additions.Count == 0) return;
            var paused = new HashSet<string>(config.EffectiveHomeSyncProfiles().Where(p => !p.Active || string.IsNullOrWhiteSpace(p.SourceUserId))
                .SelectMany(p => p.TargetUserIds ?? new List<string>()).Select(NormId));
            var stale = additions.Where(a =>
            {
                var u = NormId(a.UserId);
                return !handledTargets.Contains(u) && !paused.Contains(u) && !sourceKeys.Contains(u) && !userStatus.IsDisabled(u);
            }).ToList();
            if (stale.Count == 0) return;
            _log.Blank();
            _log.Info("» No longer copied to");
            var ownPlaylist = new HashSet<string>(stale.Where(a => a.List == HomeSyncAddition.Playlist).Select(a => NormId(a.UserId) + "|" + a.Key), StringComparer.OrdinalIgnoreCase);
            foreach (var a in stale)
            {
                var u = NormId(a.UserId);
                bool keepRow = !ownPlaylist.Contains(u + "|" + a.Key);
                if (a.List != HomeSyncAddition.Row && RemoveMember(config, managed, a.Key, a.List, u, untrack: keepRow))
                    _log.Info(D($"  {UserName(u)}: taken off {ListLabel(a.Key, a.List)} again (Copy & Sync added them){(keepRow && a.List == HomeSyncAddition.Home ? " — their row stays" : "")}"));
                additions.Remove(a);
            }
            totals.ConfigChanged = true;
        }

        // A source renamed on the settings page (its Name or its Tag, not both) gets a new row key:
        // what Copy & Sync added for it and the profiles' ticked rows move to that key, else the
        // old key matches nothing and the users it added stay on the source untracked. A source has
        // no id, so a rename is told by its place: the page saves the sources in their order.
        internal static void KeepKeysOfRenamedSources(PluginConfiguration? old, PluginConfiguration? incoming)
        {
            var moved = RenamedSourceKeys(old, incoming);
            if (moved.Count == 0) return;
            foreach (var a in incoming!.HomeSyncAdditions ?? new List<HomeSyncAddition>())
                if (moved.TryGetValue(a.Key ?? "", out var to)) a.Key = to;
            foreach (var p in incoming.HomeSyncProfiles ?? new List<HomeSyncProfile>())
                if (p.SelectedRows != null)
                    p.SelectedRows = p.SelectedRows.Select(k => moved.TryGetValue(k ?? "", out var to) ? to : k ?? "").ToList();
        }

        // The row keys of sources renamed on the settings page: old key → new key (see above). Also a
        // source's top-list key ("tl:<tag>") when its tag was renamed: Row shuffle follows it too.
        internal static Dictionary<string, string> RenamedSourceKeys(PluginConfiguration? old, PluginConfiguration? incoming, bool withTopLists = false)
        {
            var moved = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            var oldTags = old?.Tags; var newTags = incoming?.Tags;
            if (oldTags == null || newTags == null || oldTags.Count != newTags.Count) return moved;
            var oldKeys = new HashSet<string>(oldTags.Select(t => SourceKey(t.Name, t.Tag)), StringComparer.OrdinalIgnoreCase);
            var newKeys = new HashSet<string>(newTags.Select(t => SourceKey(t.Name, t.Tag)), StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < oldTags.Count; i++)
            {
                var o = oldTags[i]; var n = newTags[i];
                string from = SourceKey(o.Name, o.Tag), to = SourceKey(n.Name, n.Tag);
                if (string.Equals(from, to, StringComparison.OrdinalIgnoreCase) || newKeys.Contains(from) || oldKeys.Contains(to)) continue;
                bool sameName = string.Equals((o.Name ?? "").Trim(), (n.Name ?? "").Trim(), StringComparison.OrdinalIgnoreCase);
                bool sameTag = string.Equals((o.Tag ?? "").Trim(), (n.Tag ?? "").Trim(), StringComparison.OrdinalIgnoreCase);
                if (!(sameName || sameTag) || !string.Equals(o.SourceType, n.SourceType, StringComparison.OrdinalIgnoreCase)) continue;
                moved[from] = to;
                if (withTopLists && !sameTag && SourceTopLists.IsOn(o) && SourceTopLists.IsOn(n))
                    moved[TopListKey(o.Tag)] = TopListKey(n.Tag);
            }
            return moved;
        }

        // Row keys (RowKey): a source's row, a top-list's row, any other row by its SectionKey.
        internal const string SrcPrefix = "src:";
        internal const string TlPrefix = "tl:";
        internal const string RowPrefix = "row:";

        // These keys are saved in the settings XML (SelectedRows, HomeSyncAdditions), so they hold
        // no control characters (GroupIssues.Key's separator would make the whole file unreadable).
        internal static string SourceKey(string? name, string? tag)
            => SrcPrefix + Uri.EscapeDataString((name ?? "").Trim()) + "/" + Uri.EscapeDataString((tag ?? "").Trim());

        internal static string TopListKey(string? tag) => TlPrefix + XmlSafe((tag ?? "").Trim());

        private static string XmlSafe(string s) => new string(s.Where(c => c >= ' ' || c == '\t').ToArray());

        // A row key for the log: "source 'Trending'", "top-list 'Top 10'", "'Latest Movies'".
        private static string RowKeyLabel(string key)
        {
            if (key.StartsWith(SrcPrefix, StringComparison.Ordinal))
            {
                var parts = key.Substring(SrcPrefix.Length).Split('/');
                var name = Uri.UnescapeDataString(parts[0]);
                if (name.Length == 0 && parts.Length > 1) name = Uri.UnescapeDataString(parts[1]);
                return $"source '{name}'";
            }
            if (key.StartsWith(TlPrefix, StringComparison.Ordinal)) return $"top-list '{key.Substring(TlPrefix.Length)}'";
            var k = key.StartsWith(RowPrefix, StringComparison.Ordinal) ? key.Substring(RowPrefix.Length) : key;
            return k.StartsWith("name:", StringComparison.Ordinal) ? $"'{k.Substring(5)}'" : k.StartsWith("type:", StringComparison.Ordinal) ? k.Substring(5).Split('|')[0] + " row" : k;
        }

        private static string ListLabel(string key, string list)
            => list == HomeSyncAddition.Playlist ? "the playlist users of " + RowKeyLabel(key) : RowKeyLabel(key);

        // The rows of a user's home screen as Copy selected offers them (the page's row picker).
        internal static List<HomeSyncRowChoice> RowChoices(PluginConfiguration config, IUserManager userManager, ILibraryManager libraryManager, IJsonSerializer json, string userId)
        {
            var managed = ManagedRows.Build(config, libraryManager, json);
            string userKey = NormId(userId);
            var choices = new List<HomeSyncRowChoice>();
            foreach (var s in userManager.GetHomeSections(userManager.GetInternalId(userId), CancellationToken.None)?.Sections ?? Array.Empty<ContentSection>())
            {
                var key = managed.RowKey(config, s, userKey);
                if (choices.Any(c => c.Key == key)) continue;
                string title = !string.IsNullOrWhiteSpace(s.CustomName) ? s.CustomName : !string.IsNullOrWhiteSpace(s.Name) ? s.Name : "";
                if (string.IsNullOrEmpty(title))
                {
                    // A hidden title (one space) is not shown: say so.
                    title = (!string.IsNullOrEmpty(s.CustomName) ? "(no title) " : "") + (s.SectionType ?? "Row");
                    if (!string.IsNullOrEmpty(s.ParentId) && Guid.TryParse(s.ParentId, out var g) && libraryManager.GetItemById(g) is { } lib)
                        title += " · " + lib.Name;
                }
                choices.Add(new HomeSyncRowChoice
                {
                    Key = key,
                    Title = title,
                    Kind = key.StartsWith(TlPrefix, StringComparison.Ordinal) ? "toplist"
                        : key.StartsWith(SrcPrefix, StringComparison.Ordinal) ? (managed.PlaylistRow(s) != null ? "playlist" : "source") : "emby"
                });
            }
            return choices;
        }

        private void CopyLibraryOrder(string sourceUserId, string sourceName, List<string> targets, UserStatus userStatus)
        {
            _log.Info($"  Library order ({sourceName})");
            try
            {
                var sourceUser = _userManager.GetUserById(sourceUserId);
                if (sourceUser == null) { _log.Warn("Master user could not be loaded — library order not copied"); return; }
                var sourceConf = _userManager.GetUserConfiguration(sourceUser);
                if (sourceConf?.OrderedViews == null || sourceConf.OrderedViews.Length == 0)
                {
                    _log.Skip($"{sourceName} has no custom library order — nothing to copy");
                    return;
                }
                _log.Debug($"  Master order: [{string.Join(", ", sourceConf.OrderedViews)}]");
                foreach (var targetIdStr in targets)
                {
                    if (userStatus.IsDisabled(targetIdStr)) continue;
                    string targetName = UserName(NormId(targetIdStr));
                    try
                    {
                        var targetUser = _userManager.GetUserById(targetIdStr);
                        if (targetUser == null) continue;
                        var targetConf = _userManager.GetUserConfiguration(targetUser);
                        if (targetConf == null) continue;
                        if (_dry) { _log.Ok($"[Dry run] {targetName}: library order would be copied"); continue; }
                        targetConf.OrderedViews = sourceConf.OrderedViews;
                        _userManager.UpdateConfiguration(_userManager.GetInternalId(targetIdStr), targetConf);
                        _log.Ok($"{targetName}: library order copied");
                    }
                    catch (Exception ex)
                    {
                        _log.Warn($"{targetName}: library order could not be copied — {ex.Message}");
                    }
                }
            }
            catch (Exception ex)
            {
                _log.Error($"Library order sync failed: {ex.Message}");
            }
        }

        internal static string NormId(string? id) => (id ?? "").Replace("-", "").Trim().ToLowerInvariant();

        private string UserName(string normId)
            => Guid.TryParse(normId, out var g) ? (_userManager.GetUserById(g)?.Name ?? normId) : normId;

        // Per-user playlist rows HSC manages (e.g. Your Next Watch): one playlist per user from a
        // source. Copy & Sync must never hand one user's playlist row to another user.
        private sealed class ManagedRow
        {
            public string Name = "";
            public TagConfig? Source;
            public Dictionary<string, string> Playlists = new Dictionary<string, string>(); // user -> playlist InternalId
            public string? PlaylistFor(string user) => Playlists.TryGetValue(user, out var p) ? p : null;
        }

        private sealed class ManagedRows
        {
            public readonly Dictionary<string, string> PlaylistOwners = new Dictionary<string, string>(); // playlist InternalId -> user
            private readonly Dictionary<string, ManagedRow> _byPlaylist = new Dictionary<string, ManagedRow>();

            public static ManagedRows Build(PluginConfiguration config, ILibraryManager libraryManager, IJsonSerializer json)
            {
                var m = new ManagedRows { _libraryManager = libraryManager };
                foreach (var tc in config.Tags ?? new List<TagConfig>())
                {
                    if (tc.PlaylistMappings == null || tc.PlaylistMappings.Count == 0) continue;
                    var row = new ManagedRow { Name = !string.IsNullOrWhiteSpace(tc.Name) ? tc.Name : (tc.Tag ?? ""), Source = tc };
                    foreach (var pm in tc.PlaylistMappings)
                    {
                        if (!Guid.TryParse(pm.PlaylistId, out var g)) continue;
                        var pl = ItemLookup.ByGuid(libraryManager, g);
                        if (pl == null || !pl.GetType().Name.Contains("Playlist")) continue;
                        var iid = pl.InternalId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                        row.Playlists[NormId(pm.UserId)] = iid;
                        m.PlaylistOwners[iid] = NormId(pm.UserId);
                        m._byPlaylist[iid] = row;
                    }
                }
                // (A source switched off has no rows: the full sync removes them.)
                foreach (var tc in config.Tags ?? new List<TagConfig>())
                {
                    if (!tc.Active || !SourceTopLists.PlainRow(tc) || (tc.HomeSectionUserIds?.Count ?? 0) == 0) continue;
                    if (RotatingRow.Is(tc)) { m._rotating.Add(tc); continue; }
                    var settings = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                    try
                    {
                        if (!string.IsNullOrEmpty(tc.HomeSectionSettings) && tc.HomeSectionSettings != "{}")
                            settings = json.DeserializeFromString<Dictionary<string, string>>(tc.HomeSectionSettings) ?? settings;
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    HomeScreenCompanionTask.FillDefaultCustomName(settings, tc);
                    m._sources.Add(tc);
                    m._sourceTitles[tc] = settings.TryGetValue("CustomName", out var cn) ? cn : "";
                    // What the row shows, as the full sync builds it: a tag row its tag, a collection
                    // row its collection. Rows of several sources can share a title (e.g. every
                    // user's own "Recommended for you"), so this tells them apart.
                    var sectionType = settings.TryGetValue("SectionType", out var st) && !string.IsNullOrEmpty(st) ? st : HomeScreenCompanionTask.DefaultSectionType(tc);
                    // As the full sync works it out (HomeScreenCompanionTask.SourceRowShows): also a
                    // collection row on a chosen collection. Playlist rows: PlaylistRow.
                    if (sectionType == "items" || sectionType == "boxset")
                    {
                        var shows = HomeScreenCompanionTask.SourceRowShows(libraryManager, sectionType, tc.Tag,
                            tc.EnableCollection ? tc.CollectionName : null, tc.HomeSectionLibraryId, null);
                        if (shows.Count > 0) m._sourceShows[tc] = shows.ToArray();
                    }
                    m._sourceTypes[tc] = sectionType;
                }
                foreach (var tl in config.TopLists ?? new List<TopListHomeSection>())
                {
                    if (string.IsNullOrEmpty(tl.HomeSectionLibraryId) || tl.HomeSectionLibraryId == "auto") continue;
                    m.TopLists.Add(tl);
                    m._topListUsers[tl] = new HashSet<string>((tl.HomeSectionUserIds ?? new List<string>()).Select(NormId));
                    foreach (var id in TopListSyncTask.OwnLibraryIds(tl.HomeSectionLibraryId, libraryManager))
                        m._byTopListLibrary[id] = tl;
                }
                return m;
            }

            // A per-user HSC playlist row: the section shows one of HSC's per-user playlists.
            public ManagedRow? PlaylistRow(ContentSection s)
                => !string.IsNullOrEmpty(s.ParentId) && _byPlaylist.TryGetValue(s.ParentId, out var pr) ? pr : null;

            // Top-list rows (movies and shows): an items row on the list's own library, only for
            // the list's users.
            public readonly List<TopListHomeSection> TopLists = new List<TopListHomeSection>();
            private readonly Dictionary<TopListHomeSection, HashSet<string>> _topListUsers = new Dictionary<TopListHomeSection, HashSet<string>>();
            private readonly Dictionary<string, TopListHomeSection> _byTopListLibrary = new Dictionary<string, TopListHomeSection>(StringComparer.OrdinalIgnoreCase);

            public TopListHomeSection? TopListRow(ContentSection s)
                => string.Equals(s.SectionType, "items", StringComparison.OrdinalIgnoreCase) && !string.IsNullOrEmpty(s.ParentId)
                   && _byTopListLibrary.TryGetValue(s.ParentId.Trim().Replace("-", ""), out var tl) ? tl : null;

            public bool IsTopListUser(TopListHomeSection tl, string user) => _topListUsers[tl].Contains(user);

            // Copy & Sync put the user on (or took them off) the list of this row key.
            public void SetTopListUser(string key, string user, bool on)
            {
                foreach (var tl in TopLists.Where(t => IsTopList(t.TagName, key)))
                {
                    if (on) _topListUsers[tl].Add(user);
                    else _topListUsers[tl].Remove(user);
                }
            }

            // A row's identity across users: a top-list's row "tl:<tag>", a source's row
            // "src:<group>" (its per-user playlist row too), any other row "row:" + its SectionKey
            // (title, else type and library). A source's row is known as such only for its users.
            public string RowKey(PluginConfiguration config, ContentSection s, string user)
            {
                var rotating = RotatingRowOf(s, user);
                if (rotating != null) return SourceKey(rotating.Name, rotating.Tag);
                var tl = TopListRow(s);
                if (tl != null) return TopListKey(tl.TagName);
                var pr = PlaylistRow(s);
                if (pr?.Source != null) return SourceKey(pr.Source.Name, pr.Source.Tag);
                var tc = SourceRow(config, s, user);
                if (tc != null) return SourceKey(tc.Name, tc.Tag);
                return RowPrefix + XmlSafe(HomeScreenCompanionTask.SectionKey(s));
            }

            public bool MasterHasRow(TopListHomeSection tl, ContentSection[] masterSections) => masterSections.Any(s => TopListRow(s) == tl);

            // A source's row (tag / collection / playlist row) of this user, when they are one of the
            // source's users. A row that shows a tag or collection is the row of the source that
            // shows it (by the tracked id when several do), whatever its title. Any other row: by
            // the section id the full sync tracks, else by its title when only one source of the
            // user has it (never a row another source or a top-list owns).
            public TagConfig? SourceRow(PluginConfiguration config, ContentSection s, string user)
            {
                if (string.IsNullOrEmpty(s.Id)) return null;
                var rotating = RotatingRowOf(s, user);
                if (rotating != null) return rotating;
                var users = _sources.Where(tc => SourceUserId(tc, user) != null).ToList();
                bool Tracks(TagConfig tc) => (tc.HomeSectionTracked ?? new List<HomeSectionTracking>()).Any(t => NormId(t.UserId) == user && t.SectionId == s.Id);

                var shows = RowShows(s);
                var byContent = users.Where(tc => _sourceShows.TryGetValue(tc, out var ids) && ids.Any(shows.Contains)
                    && string.Equals(_sourceTypes[tc], s.SectionType, StringComparison.OrdinalIgnoreCase)).ToList();
                if (byContent.Count > 0) return byContent.FirstOrDefault(Tracks) ?? byContent[0];

                // A tag / collection row of a source shows that tag or collection: another row is not its own.
                var rest = users.Where(tc => !_sourceShows.ContainsKey(tc)).ToList();
                var tracked = rest.FirstOrDefault(Tracks);
                if (tracked != null) return tracked;
                // By title only a row that shows nothing that still exists (as the full sync's last step).
                if (_libraryManager != null && !HomeScreenCompanionTask.ShowsOnlyGone(s, _libraryManager)) return null;
                var byTitle = rest.Where(tc => HomeScreenCompanionTask.SameTitle(s.CustomName, _sourceTitles[tc])
                    && !HomeScreenCompanionTask.SectionOwnedElsewhere(config, tc, SourceUserId(tc, user)!, s.Id)).ToList();
                // One source only (a source with several URLs or local sources is several entries
                // with the same title: still one source).
                if (byTitle.Count == 0) return null;
                var group = SourceKey(byTitle[0].Name, byTitle[0].Tag);
                return byTitle.All(tc => string.Equals(SourceKey(tc.Name, tc.Tag), group, StringComparison.OrdinalIgnoreCase)) ? byTitle[0] : null;
            }

            // The rotating source whose row this is: only the row it tracks for this user. Its title
            // and content change with its turn and can be the same as any other row's.
            public TagConfig? RotatingRowOf(ContentSection s, string user)
                => string.IsNullOrEmpty(s.Id) ? null : _rotating.FirstOrDefault(tc =>
                    (tc.HomeSectionTracked ?? new List<HomeSectionTracking>()).Any(t => NormId(t.UserId) == user && t.SectionId == s.Id));

            // The tag ids (Query.TagIds) and the parent (ParentId) a row shows.
            private static HashSet<string> RowShows(ContentSection s) => HomeScreenCompanionTask.RowShows(s);

            // The user's id as the source's home-row users list has it (null: not one of them).
            public string? SourceUserId(TagConfig tc, string user)
                => (tc.HomeSectionUserIds ?? new List<string>()).FirstOrDefault(u => NormId(u) == user);

            public bool MasterHasSourceRow(PluginConfiguration config, TagConfig tc, string master, ContentSection[] masterSections)
                => SourceUserId(tc, master) != null && masterSections.Any(s => TopListRow(s) == null && SourceRow(config, s, master) == tc);

            // A row that may be this source's row: it shows the source's tag / collection, or (for a
            // source whose row shows neither) it has the source's title.
            public bool CouldBeSourceRow(ContentSection s, TagConfig tc)
            {
                if (_sourceShows.TryGetValue(tc, out var ids))
                    return ids.Any(RowShows(s).Contains) && string.Equals(_sourceTypes[tc], s.SectionType, StringComparison.OrdinalIgnoreCase);
                return _sourceTitles.TryGetValue(tc, out var title) && HomeScreenCompanionTask.SameTitle(s.CustomName, title);
            }

            private ILibraryManager? _libraryManager;   // ShowsOnlyGone for the title step in SourceRow
            private readonly List<TagConfig> _rotating = new List<TagConfig>();
            private readonly List<TagConfig> _sources = new List<TagConfig>();
            private readonly Dictionary<TagConfig, string> _sourceTitles = new Dictionary<TagConfig, string>();
            private readonly Dictionary<TagConfig, string[]> _sourceShows = new Dictionary<TagConfig, string[]>();   // see Build
            private readonly Dictionary<TagConfig, string> _sourceTypes = new Dictionary<TagConfig, string>();

            // A new row for a list user without one, as the top-list's own setup makes it.
            public ContentSection NewTopListRow(TopListHomeSection tl, IJsonSerializer json, ILibraryManager libraryManager)
            {
                var settings = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                try
                {
                    if (!string.IsNullOrEmpty(tl.HomeSectionSettings) && tl.HomeSectionSettings != "{}")
                        settings = json.DeserializeFromString<Dictionary<string, string>>(tl.HomeSectionSettings) ?? settings;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                if (!settings.ContainsKey("SectionType")) settings["SectionType"] = "items";
                return HomeScreenCompanionTask.BuildContentSection(json, TopListLibraryVisibility.WithRankedExclusions(settings, tl.HomeSectionLibraryId, libraryManager, json), tl.HomeSectionLibraryId);
            }
        }

        // A row the target keeps through the copy, and put back at its place.
        private sealed class KeptRow
        {
            public int Index;
            public ContentSection Row = new ContentSection();
            public TopListHomeSection? TopList;
            public TagConfig? Source;
            public string PositionKey = "";
        }

        // Row-position memory key of a source's row: the full sync's own (its group).
        private static string SourceRowKey(TagConfig tc) => GroupIssues.Key(tc.Name, tc.Tag);

        // Row-position memory key of a top-list row (kept apart from the tag rows' keys).
        private static string TopListRowKey(TopListHomeSection tl) => TopListSyncTask.RowPositionKey(tl);

        private static ContentSection CopySection(ContentSection source)
        {
            var copy = new ContentSection();
            foreach (var prop in typeof(ContentSection).GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                if (prop.Name == "Id") continue;
                if (prop.CanRead && prop.CanWrite)
                    prop.SetValue(copy, prop.GetValue(source));
            }
            return copy;
        }
    }
}
