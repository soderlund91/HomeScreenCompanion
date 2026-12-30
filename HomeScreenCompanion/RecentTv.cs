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
    /// way Plex shows them. Episodes of a show added within 24 hours of the newest one are one
    /// group: a single episode is shown as the episode, several from one season as the season, and
    /// episodes from several seasons as the show. The 24 hours only group; what is in the row is the
    /// newest TagConfig.Limit entries, however old they are. One entry per show (its latest group),
    /// or with RecentMultiplePerShow also its earlier groups.
    ///
    /// The shows, seasons and episodes picked get the source's tag (its name, the user never sees
    /// it) and the row shows that tag, newest first. Emby sorts the row on each entry's own date
    /// added, so a season that was there already can stand a little lower than its newest episode
    /// would. Only the row is made: Normalize switches everything else off.
    ///
    /// Updated by every full sync, a few minutes after episodes were added and once an hour
    /// (TimedRunsEntryPoint), when something changed.
    /// </summary>
    internal static class RecentTv
    {
        internal const string Type = "RecentTv";
        internal const int DefaultLimit = 30;
        private static readonly TimeSpan GroupWindow = TimeSpan.FromHours(24);

        internal static bool Is(TagConfig? t) => string.Equals(t?.SourceType, Type, StringComparison.OrdinalIgnoreCase);

        internal static int Max(TagConfig t) => t.Limit > 0 ? t.Limit : DefaultLimit;

        // ---- The pick -------------------------------------------------------------------------

        private struct Entry
        {
            public BaseItem Item;
            public DateTimeOffset Added;
        }

        /// <summary>
        /// The row's entries, newest first. Reads the newest episodes and more of them only while the
        /// row cannot be settled yet (top-list copies, which are left out, can be the newest ones).
        /// </summary>
        internal static List<BaseItem> Pick(TagConfig t, ILibraryManager lm, IJsonSerializer json)
        {
            int max = Max(t);
            var libraries = TopListLibraries.Except(ExcludedLibraries(t, json), lm);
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
                bool all = count == 0 || read.Length < count;
                var entries = Entries(read.OfType<Episode>()
                    .Where(e => e.LocationType == LocationType.FileSystem && TopListCollectionMirror.IsOriginal(e) && libraries.Contains(e)), t.RecentMultiplePerShow, lm);
                // Settled: no episode still unread can belong to one of the row's groups.
                if (all || (entries.Count >= max && entries[max - 1].Added - GroupWindow > read[read.Length - 1].DateCreated))
                    return entries.Take(max).Select(e => e.Item).ToList();
            }
            return new List<BaseItem>();
        }

        private static List<Entry> Entries(IEnumerable<Episode> episodes, bool multiple, ILibraryManager lm)
        {
            var result = new List<Entry>();
            // A show kept in several folders or libraries that Emby shows as one is one show here too.
            foreach (var show in episodes.Where(e => e.SeriesId != 0)
                .GroupBy(e => string.IsNullOrEmpty(e.SeriesPresentationUniqueKey) ? e.SeriesId.ToString() : e.SeriesPresentationUniqueKey, StringComparer.OrdinalIgnoreCase))
            {
                var list = show.OrderByDescending(e => e.DateCreated).ToList();
                var used = new HashSet<long>();
                for (int i = 0; i < list.Count;)
                {
                    var newest = list[i];
                    var group = list.Skip(i).TakeWhile(e => newest.DateCreated - e.DateCreated <= GroupWindow).ToList();
                    i += group.Count;
                    var item = ItemFor(newest, group, lm);
                    // The same season or show again, from an earlier day: it can only be in the row once.
                    if (item != null && used.Add(item.InternalId)) result.Add(new Entry { Item = item, Added = newest.DateCreated });
                    if (!multiple && used.Count > 0) break;
                }
            }
            return result.OrderByDescending(e => e.Added).ThenBy(e => e.Item.InternalId).ToList();
        }

        private static BaseItem? ItemFor(Episode newest, List<Episode> group, ILibraryManager lm)
        {
            // Two files of the same episode (1080p and 4K) are one episode.
            if (group.Select(EpisodeKey).Distinct().Count() == 1) return newest;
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
            if (item is Episode e)
                return With(e.SeriesName, (e.ParentIndexNumber.HasValue && e.IndexNumber.HasValue ? $"S{e.ParentIndexNumber:00}E{e.IndexNumber:00} " : "") + e.Name);
            if (item is Season s) return With(s.SeriesName, s.Name ?? "");
            return item.Name ?? "";
        }

        /// <summary>The item whose poster stands for this one: its show's when it has none of its own, as on Emby's cards.</summary>
        internal static BaseItem PosterOf(BaseItem item) =>
            item.HasImage(ImageType.Primary) ? item : (item as Season)?.Series ?? (item as Episode)?.Series ?? item;

        /// <summary>The source's tag is on exactly the picked entries already: an hourly run has nothing to do.</summary>
        internal static bool UpToDate(TagConfig t, ILibraryManager lm, IJsonSerializer json)
        {
            var tagged = lm.GetItemList(new InternalItemsQuery { Tags = new[] { t.Tag.Trim() }, IncludeItemTypes = new[] { "Series", "Season", "Episode" }, Recursive = true });
            return new HashSet<long>(tagged.Select(i => i.InternalId)).SetEquals(Pick(t, lm, json).Select(i => i.InternalId));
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
