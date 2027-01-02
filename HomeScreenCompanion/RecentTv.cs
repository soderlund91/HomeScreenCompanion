using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Serialization;
using System;
using System.Collections.Generic;
using System.Linq;

namespace HomeScreenCompanion
{
    /// <summary>
    /// "Recently Added TV" source (owner 2026-12-30): one home row with the latest TV additions the
    /// way Plex shows them. Episodes of a show added within 20 hours of the newest one are one
    /// group: a single episode is shown as the episode, several from one season as the season, and
    /// episodes from several seasons as the show. The 20 hours only group; what is in the row is the
    /// newest TagConfig.Limit entries, however old they are. One entry per show (its latest group),
    /// or with RecentMultiplePerShow also its earlier groups.
    ///
    /// The shows, seasons and episodes picked get the source's tag (its name, the user never sees
    /// it) and the row shows that tag, newest first. Emby sorts the row on each entry's own Date added,
    /// so a season or show in the row has its newest episode's while it is there, and gets its own back
    /// when it leaves (RecentTvDates, owner 2027-01-02). Only the row is made: Normalize switches
    /// everything else off.
    ///
    /// Updated by every full sync, a few minutes after episodes were added and once an hour
    /// (TimedRunsEntryPoint), when something changed.
    /// </summary>
    internal static class RecentTv
    {
        internal const string Type = "RecentTv";
        internal const int DefaultLimit = 30;
        // Shorter than a day (owner 2027-01-02): a daily show's episodes come about 24 hours apart, and with 24 here
        // minutes decided whether the day's episode was shown as the episode or the season.
        private static readonly TimeSpan GroupWindow = TimeSpan.FromHours(20);

        internal static bool Is(TagConfig? t) => string.Equals(t?.SourceType, Type, StringComparison.OrdinalIgnoreCase);

        internal static int Max(TagConfig t) => t.Limit > 0 ? t.Limit : DefaultLimit;

        // ---- The pick -------------------------------------------------------------------------

        internal sealed class Entry
        {
            public BaseItem Item = null!;
            public DateTimeOffset Added;
            public List<Episode> Episodes = new List<Episode>();   // the group behind it, newest first
        }

        /// <summary>The titles of the row, newest first.</summary>
        internal static List<BaseItem> Pick(TagConfig t, ILibraryManager lm, IJsonSerializer json) => Entries(t, lm, json).Select(e => e.Item).ToList();

        /// <summary>
        /// The row's entries, newest first. The newest episodes tell which shows can be in the row; of
        /// those every episode is read, since an episode counts as added when its first file came: a 4K
        /// file added days after the 1080p one is not a new episode (LAN 2026-12-31: the same episode twice
        /// in the row, or the whole season for one new episode). Reads more only while the row is not settled.
        /// </summary>
        internal static List<Entry> Entries(TagConfig t, ILibraryManager lm, IJsonSerializer json)
        {
            int max = Max(t);
            var libraries = TopListLibraries.Except(ExcludedLibraries(t, json), lm);
            // Top-list copies are left out: they are new files, but nothing new in the library.
            bool Counts(Episode e) => e.SeriesId != 0 && e.LocationType == LocationType.FileSystem && TopListCollectionMirror.IsOriginal(e) && libraries.Contains(e);
            var entries = new List<Entry>();
            var done = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            ILookup<string, long>? folders = null;
            // Settled: nothing added at this time or earlier can be in the row any more.
            bool Settled(DateTimeOffset next) => entries.Count >= max && entries[max - 1].Added > next;
            foreach (var count in new[] { 1000, 10000, 0 })
            {
                var query = new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Episode" },
                    Recursive = true,
                    IsVirtualItem = false,
                    OrderBy = new[] { ("DateCreated", SortOrder.Descending) }
                };
                if (count > 0) query.Limit = count;
                var read = lm.GetItemList(query);
                // Newest file first: no entry of a show is newer than that.
                var shows = read.OfType<Episode>().Where(Counts).GroupBy(ShowKey, StringComparer.OrdinalIgnoreCase)
                    .Where(g => !done.Contains(g.Key)).Select(g => (g.Key, Newest: g.Max(e => e.DateCreated), Ids: g.Select(e => e.SeriesId).Distinct().ToList()))
                    .OrderByDescending(g => g.Newest).ToList();
                for (int i = 0; i < shows.Count && !Settled(shows[i].Newest); i += max)
                {
                    var batch = shows.Skip(i).Take(max).ToList();
                    // A show kept in several folders that Emby shows as one has a series per folder.
                    folders ??= lm.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Series" }, Recursive = true })
                        .Where(x => !string.IsNullOrEmpty(x.PresentationUniqueKey)).ToLookup(x => x.PresentationUniqueKey, x => x.InternalId, StringComparer.OrdinalIgnoreCase);
                    var episodes = lm.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Episode" },
                        SeriesIds = batch.SelectMany(g => g.Ids.Concat(folders[g.Key])).Distinct().ToArray(),
                        Recursive = true,
                        IsVirtualItem = false
                    });
                    foreach (var show in episodes.OfType<Episode>().Where(Counts).GroupBy(ShowKey, StringComparer.OrdinalIgnoreCase))
                        if (done.Add(show.Key)) entries.AddRange(EntriesOf(show, t.RecentMultiplePerShow, max, lm));
                    // Added at the same second: as Emby sorts the row (RowSettings).
                    entries = entries.OrderByDescending(e => e.Added).ThenByDescending(e => e.Item.SortName ?? "", StringComparer.OrdinalIgnoreCase).ThenBy(e => e.Item.InternalId).ToList();
                }
                if (count == 0 || read.Length < count || Settled(read[read.Length - 1].DateCreated)) break;
            }
            return entries.Take(max).ToList();
        }

        private static string ShowKey(Episode e) => string.IsNullOrEmpty(e.SeriesPresentationUniqueKey) ? e.SeriesId.ToString() : e.SeriesPresentationUniqueKey;

        // One show's entries, newest first: at most max, more can never be in the row.
        private static List<Entry> EntriesOf(IEnumerable<Episode> episodes, bool multiple, int max, ILibraryManager lm)
        {
            var result = new List<Entry>();
            var list = episodes.GroupBy(EpisodeKey).Select(files => files.OrderBy(e => e.DateCreated).ThenBy(e => e.InternalId).First())
                .OrderByDescending(e => e.DateCreated).ThenBy(e => e.InternalId).ToList();
            var used = new HashSet<long>();
            for (int i = 0; i < list.Count && result.Count < (multiple ? max : 1);)
            {
                var newest = list[i];
                var group = list.Skip(i).TakeWhile(e => newest.DateCreated - e.DateCreated <= GroupWindow).ToList();
                i += group.Count;
                var item = ItemFor(newest, group, lm);
                // The same season or show again, from an earlier day: it can only be in the row once.
                if (item != null && used.Add(item.InternalId)) result.Add(new Entry { Item = item, Added = newest.DateCreated, Episodes = group });
            }
            return result;
        }

        private static BaseItem? ItemFor(Episode newest, List<Episode> group, ILibraryManager lm)
        {
            if (group.Count == 1) return newest;
            if (group.Select(SeasonKey).Distinct().Count() == 1)
            {
                var season = newest.AlbumId != 0 ? lm.GetItemById(newest.AlbumId) as Season : null;
                if (season != null && !season.IsVirtualItem) return season;
            }
            return lm.GetItemById(newest.SeriesId);
        }

        private static string EpisodeKey(Episode e) => e.ParentIndexNumber.HasValue && e.IndexNumber.HasValue
            ? $"{e.ParentIndexNumber}x{e.IndexNumber}" : "id" + e.InternalId;

        private static string SeasonKey(Episode e) => e.ParentIndexNumber.HasValue ? "s" + e.ParentIndexNumber : "id" + e.AlbumId;

        // Libraries left out of the row in Emby's own home screen settings (read back by the page):
        // their episodes would take places in the row and never show.
        private static IEnumerable<string> ExcludedLibraries(TagConfig t, IJsonSerializer json) =>
            (Settings(t, json).TryGetValue("_queryExcludeViewIds", out var ids) ? ids ?? "" : "").Split(',').Select(i => i.Trim()).Where(i => i.Length > 0);

        /// <summary>"1 show, 19 seasons, 10 episodes".</summary>
        internal static string Describe(IEnumerable<BaseItem> items)
        {
            var list = items.ToList();
            var parts = new[] { (list.Count(i => i is Series), "show"), (list.Count(i => i is Season), "season"), (list.Count(i => i is Episode), "episode") }
                .Where(p => p.Item1 > 0).Select(p => RunLog.Plural(p.Item1, p.Item2)).ToList();
            return parts.Count == 0 ? "no episodes found" : string.Join(", ", parts);
        }

        /// <summary>"Show — Season 2" / "Show — S02E05 Title": a season's or an episode's own name says little in a list.</summary>
        internal static string Label(BaseItem item)
        {
            string With(string? show, string rest) => string.IsNullOrWhiteSpace(show) ? rest : show + " — " + rest;
            if (item is Episode e) return With(e.SeriesName, EpisodeLabel(e));
            if (item is Season s) return With(s.SeriesName, s.Name ?? "");
            return item.Name ?? "";
        }

        /// <summary>"S02E05 Title".</summary>
        internal static string EpisodeLabel(Episode e) =>
            (e.ParentIndexNumber.HasValue && e.IndexNumber.HasValue ? $"S{e.ParentIndexNumber:00}E{e.IndexNumber:00} " : "") + e.Name;

        /// <summary>The item whose poster stands for this one: its show's when it has none of its own, as on Emby's cards.</summary>
        internal static BaseItem PosterOf(BaseItem item) =>
            item.HasImage(ImageType.Primary) ? item : (item as Season)?.Series ?? (item as Episode)?.Series ?? item;

        /// <summary>The source's tag is on exactly the picked entries already, and they have the dates that sort the row: an hourly run has nothing to do.</summary>
        internal static bool UpToDate(PluginConfiguration config, TagConfig t, ILibraryManager lm, IJsonSerializer json, DateTime now)
        {
            var tagged = lm.GetItemList(new InternalItemsQuery { Tags = new[] { t.Tag.Trim() }, IncludeItemTypes = new[] { "Series", "Season", "Episode" }, Recursive = true });
            return new HashSet<long>(tagged.Select(i => i.InternalId)).SetEquals(Pick(t, lm, json).Select(i => i.InternalId))
                && !RecentTvDates.Due(config, lm, json, now);
        }

        // ---- The settings ---------------------------------------------------------------------

        private static Dictionary<string, string> Settings(TagConfig t, IJsonSerializer json)
        {
            try { return json.DeserializeFromString<Dictionary<string, string>>(string.IsNullOrWhiteSpace(t.HomeSectionSettings) ? "{}" : t.HomeSectionSettings) ?? new Dictionary<string, string>(); }
            catch (Exception ex) { PluginLog.Swallowed(ex); return new Dictionary<string, string>(); }
        }

        // What the row must be to show the entries, newest first.
        private static readonly Dictionary<string, string> RowSettings = new Dictionary<string, string>
        {
            ["SectionType"] = "items",
            ["ItemTypes"] = "[\"Series\",\"Season\",\"Episode\"]",
            ["SortBy"] = "DateCreated,SortName",
            ["SortOrder"] = "Descending",
            ["_queryIsPlayed"] = ""
        };

        /// <summary>
        /// Settings saved or restored: the source only makes its tag and its row. The page sends the
        /// same values (recentTvFields in configPage.js); this holds for a config written another way.
        /// </summary>
        internal static void Normalize(PluginConfiguration? config, IJsonSerializer? json)
        {
            foreach (var t in (config?.Tags ?? new List<TagConfig>()).Where(Is))
            {
                if (t.Limit <= 0) t.Limit = DefaultLimit;
                t.EnableTag = true;
                t.ExtraTags = new List<string>();
                t.OnlyCollection = t.EnableCollection = t.EnablePlaylist = t.EnableTopList = t.OverrideWhenActive = t.RandomPick = false;
                t.EnableCollectionTag = t.EnablePlaylistTag = false;
                t.TagTargetEpisode = t.TagTargetSeason = t.TagTargetSeries = false;
                t.CollectionTargetEpisode = t.CollectionTargetSeason = t.CollectionTargetSeries = false;
                t.MediaInfoTargetEpisode = t.MediaInfoTargetSeason = t.MediaInfoTargetSeries = t.MediaInfoSeasonMode = false;
                t.MediaInfoTargetType = "";
                t.MediaInfoFilters = new List<MediaInfoFilter>();
                t.MediaInfoConditions = new List<string>();
                t.Blacklist = new List<string>();
                t.PinnedItemIds = new List<string>();
                t.TimedRunHours = 0;
                if (json == null) continue;
                var s = Settings(t, json);
                if (RowSettings.All(kv => (s.TryGetValue(kv.Key, out var v) ? v ?? "" : "") == kv.Value)) continue;
                foreach (var kv in RowSettings) s[kv.Key] = kv.Value;
                t.HomeSectionSettings = json.SerializeToString(s);
            }
        }
    }
}
