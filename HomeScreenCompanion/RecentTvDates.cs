using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using MediaBrowser.Model.Serialization;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The order of a Recently Added TV row (owner 2027-01-02). Emby sorts the row on each title's own
    /// Date added, and an ongoing season or show keeps the date it first came: with new episodes it stood
    /// far back. So while a season or show is in such a row, its Date added is its newest episode's. When
    /// it leaves the row (or the source is switched off, out of schedule or deleted) it gets its own back.
    /// Episodes have the right date already and are never changed.
    ///
    /// recent_tv_dates.txt holds each changed title's own date. It is written before Emby is, so a title's
    /// own date is never lost. A title whose date is no longer the one set here was changed by
    /// someone else: that date is then its own.
    ///
    /// All sources are worked out together, so two of them never pull a title's date back and forth.
    /// Called inside a run (RunGate), after the tags. Dry run: only logged.
    /// </summary>
    internal static class RecentTvDates
    {
        private sealed class Record
        {
            public long Id;
            public string ItemId = "";     // the title's Guid (N): an InternalId alone could be another title in a rebuilt library
            public DateTimeOffset Own;     // the title's own Date added
            public DateTimeOffset Set;     // the one it was given
            public string Name = "";       // for whoever reads the file
        }

        private sealed class Change
        {
            public BaseItem Item = null!;
            public DateTimeOffset To;
            public Record? Record;         // what to remember (null: it has its own date again)
            public bool Back => Record == null;
        }

        private sealed class Plan
        {
            public Dictionary<long, Record> Records = new Dictionary<long, Record>();
            public List<Change> Changes = new List<Change>();
            public List<long> Forget = new List<long>();   // nothing to change in Emby, the record is no longer true
        }

        // ---- The file -------------------------------------------------------------------------

        private const string TimeFormat = "yyyy-MM-ddTHH:mm:ss.fffffffZ";
        private static readonly object Gate = new object();
        private static Dictionary<long, Record>? _records;   // read once; replaced, never changed in place

        private static string FilePath => Path.Combine(Plugin.Instance!.DataFolderPath, "recent_tv_dates.txt");

        // Throws when the file is there but cannot be read: taken as empty, the dates set here would pass for the titles' own.
        private static Dictionary<long, Record> Load()
        {
            lock (Gate)
            {
                if (_records != null) return _records;
                var result = new Dictionary<long, Record>();
                var path = FilePath;
                // Save was stopped between removing the old file and moving the new one in.
                if (!File.Exists(path) && File.Exists(path + ".tmp")) File.Move(path + ".tmp", path);
                try
                {
                    if (File.Exists(path))
                        foreach (var line in File.ReadAllLines(path).Where(l => l.Trim().Length > 0))
                        {
                            var p = line.Split('\t');
                            long id = long.Parse(p[0], CultureInfo.InvariantCulture);
                            result[id] = new Record { Id = id, ItemId = p[1], Own = Time(p[2]), Set = Time(p[3]), Name = p.Length > 4 ? p[4] : "" };
                        }
                }
                catch (Exception ex) { throw new InvalidDataException($"{path} could not be read ({ex.Message})", ex); }
                return _records = result;
            }
        }

        private static DateTimeOffset Time(string s) =>
            DateTimeOffset.ParseExact(s, TimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

        private static void Save(Dictionary<long, Record> records)
        {
            lock (Gate)
            {
                string T(DateTimeOffset d) => d.UtcDateTime.ToString(TimeFormat, CultureInfo.InvariantCulture);
                var path = FilePath;
                if (records.Count == 0) { if (File.Exists(path)) File.Delete(path); }
                else
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                    File.WriteAllLines(path + ".tmp", records.Values.OrderBy(r => r.Id).Select(r => string.Join("\t",
                        r.Id.ToString(CultureInfo.InvariantCulture), r.ItemId, T(r.Own), T(r.Set), r.Name.Replace('\t', ' ').Replace('\r', ' ').Replace('\n', ' '))));
                    if (File.Exists(path)) File.Delete(path);
                    File.Move(path + ".tmp", path);
                }
                _records = records;
            }
        }

        // Emby keeps whole seconds.
        private static bool Same(DateTimeOffset a, DateTimeOffset b) => (a - b).Duration() < TimeSpan.FromSeconds(1.5);

        private static bool Holds(Record r, BaseItem item) => r.ItemId == item.Id.ToString("N") && Same(item.DateCreated, r.Set);

        /// <summary>The title's own Date added, also while it has its newest episode's here: for the Date added rules.</summary>
        internal static DateTimeOffset OwnDate(BaseItem item)
        {
            if (!(item is Series) && !(item is Season)) return item.DateCreated;
            try { return Load().TryGetValue(item.InternalId, out var r) && Holds(r, item) ? r.Own : item.DateCreated; }
            catch (Exception ex) { PluginLog.Swallowed(ex); return item.DateCreated; }
        }

        // ---- The work -------------------------------------------------------------------------

        // The sources whose row is on a home screen now.
        private static List<TagConfig> Sources(PluginConfiguration config, DateTime now) => (config.Tags ?? new List<TagConfig>())
            .Where(t => RecentTv.Is(t) && t.Active && t.EnableHomeSection && !string.IsNullOrWhiteSpace(t.Tag)
                && HomeScreenCompanionTask.IsScheduleActive(t.ActiveIntervals, now)).ToList();

        private static Plan Work(PluginConfiguration config, ILibraryManager lm, IJsonSerializer json, DateTime now)
        {
            var plan = new Plan { Records = Load() };
            var wanted = new Dictionary<long, RecentTv.Entry>();
            foreach (var t in Sources(config, now))
                foreach (var e in RecentTv.Entries(t, lm, json))
                    if (!(e.Item is Episode) && (!wanted.TryGetValue(e.Item.InternalId, out var had) || had.Added < e.Added)) wanted[e.Item.InternalId] = e;

            foreach (var e in wanted.Values)
            {
                plan.Records.TryGetValue(e.Item.InternalId, out var r);
                var own = r != null && Holds(r, e.Item) ? r.Own : e.Item.DateCreated;
                bool isOwn = Same(own, e.Added);
                if (!Same(e.Item.DateCreated, e.Added))
                    plan.Changes.Add(new Change
                    {
                        Item = e.Item, To = isOwn ? own : e.Added,
                        Record = isOwn ? null : new Record { Id = e.Item.InternalId, ItemId = e.Item.Id.ToString("N"), Own = own, Set = e.Added, Name = RecentTv.Label(e.Item) }
                    });
                else if (r != null && isOwn) plan.Forget.Add(r.Id);
            }
            var left = plan.Records.Values.Where(r => !wanted.ContainsKey(r.Id)).ToList();
            // Asked from the database: GetItemById still gives titles of a deleted library, which cannot be saved.
            var items = left.Count == 0 ? new Dictionary<long, BaseItem>()
                : lm.GetItemList(new InternalItemsQuery { ItemIds = left.Select(r => r.Id).ToArray() }).GroupBy(i => i.InternalId).ToDictionary(g => g.Key, g => g.First());
            foreach (var r in left)
            {
                if (items.TryGetValue(r.Id, out var item) && Holds(r, item)) plan.Changes.Add(new Change { Item = item, To = r.Own });
                else plan.Forget.Add(r.Id);   // gone from the library, or changed by someone else
            }
            return plan;
        }

        // Titles Emby would not save last time: tried again by the next run, but no reason to start one every hour.
        private static HashSet<long> _failed = new HashSet<long>();

        /// <summary>A date has to be set or put back.</summary>
        internal static bool Due(PluginConfiguration config, ILibraryManager lm, IJsonSerializer json, DateTime now)
        {
            try { var failed = _failed; return Work(config, lm, json, now).Changes.Any(c => !failed.Contains(c.Item.InternalId)); }
            catch (Exception ex) { PluginLog.Swallowed(ex); return false; }   // the next full sync says so in its log
        }

        /// <summary>Sets and puts back the dates. Returns how many titles were (dry run: would be) changed.</summary>
        internal static int Sync(PluginConfiguration config, ILibraryManager lm, IJsonSerializer json, RunLog log, bool dryRun, CancellationToken cancellationToken)
        {
            Plan plan;
            // A source that could not be read stops all of it: its titles must not get their own dates back for that.
            try { plan = Work(config, lm, json, RunGate.ScheduleNow); }
            catch (Exception ex) { log.Warn($"Recently Added TV: the dates that sort the row were left as they are — {ex.Message}"); return 0; }
            if (plan.Changes.Count == 0 && plan.Forget.Count == 0) return 0;

            foreach (var c in plan.Changes)
                log.Debug($"    Date added {c.Item.DateCreated.LocalDateTime:yyyy-MM-dd HH:mm} → {c.To.LocalDateTime:yyyy-MM-dd HH:mm}{(c.Back ? " (its own)" : "")}: {RecentTv.Label(c.Item)}");
            int set = plan.Changes.Count(c => !c.Back), back = plan.Changes.Count - set;
            if (dryRun)
            {
                if (plan.Changes.Count > 0) log.Info($"    Recently Added TV: would set Date added on {RunLog.Plural(set, "title")} and put back {back}");
                return plan.Changes.Count;
            }

            var records = new Dictionary<long, Record>(plan.Records);
            foreach (var c in plan.Changes) if (c.Record != null) records[c.Item.InternalId] = c.Record;
            try { Save(records); }
            catch (Exception ex) { log.Warn($"Recently Added TV: the titles' own dates could not be saved, so no date was changed — {ex.Message}"); return 0; }

            var failed = new HashSet<long>();
            foreach (var c in plan.Changes)
            {
                var before = c.Item.DateCreated;
                c.Item.DateCreated = c.To;
                try { GentleMode.Timed("date save", () => lm.UpdateItem(c.Item, c.Item.Parent, ItemUpdateType.MetadataEdit, null)); }
                catch (Exception ex)
                {
                    c.Item.DateCreated = before;   // Emby shares the object
                    failed.Add(c.Item.InternalId);
                    log.Warn($"Could not change Date added for '{RecentTv.Label(c.Item)}': {ex.Message}");
                    continue;
                }
                if (c.Back) plan.Forget.Add(c.Item.InternalId);
                GentleMode.Wrote(cancellationToken);
            }

            _failed = failed;
            var left = records.Where(r => !plan.Forget.Contains(r.Key)).ToDictionary(r => r.Key, r => r.Value);
            // Not saved: the records say a date that is no longer there, and are dropped next time.
            if (left.Count != records.Count) try { Save(left); } catch (Exception ex) { PluginLog.Swallowed(ex); }
            if (plan.Changes.Count > 0) log.Info($"    Recently Added TV: Date added set on {RunLog.Plural(set, "title")}, put back on {back}{(failed.Count > 0 ? $" ({failed.Count} failed)" : "")}");
            return plan.Changes.Count - failed.Count;
        }
    }
}
