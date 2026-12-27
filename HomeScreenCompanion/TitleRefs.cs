using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Model.Entities;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace HomeScreenCompanion
{
    // What a pinned or hand-picked title is, next to its Emby item id (TagConfig.PinnedItemRefs /
    // ManualItemRefs): Emby makes a new item (a new id) when a film's file or folder is replaced,
    // and the title is then found again by these.
    public class TitleRef
    {
        public string Id { get; set; } = "";
        public string Type { get; set; } = "";      // "Movie" or "Series"
        public string Imdb { get; set; } = "";
        public string Tmdb { get; set; } = "";
        public string Tvdb { get; set; } = "";
        public string Name { get; set; } = "";
        public int? Year { get; set; }
    }

    /// <summary>
    /// Pinned titles (PinnedItemIds) and a Manual List (ManualItemIds) store Emby item ids. Each id
    /// has a TitleRef (IMDb / TMDb / TVDb id; never matched by name): an id that is gone, or now is one of
    /// HSC's copies, is looked up by it, always as the original library item. A run puts the new id
    /// in the config (Refresh); a save from the settings page keeps the refs (Carry).
    /// </summary>
    internal static class TitleRefs
    {
        private static ILibraryManager? _libraryManager;
        // Old id → new id of the titles moved this server session: a page that was open before the
        // run still has the old id and saves it.
        private static readonly Dictionary<string, string> _moved = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        internal static void Initialize(ILibraryManager libraryManager) => _libraryManager = libraryManager;

        internal static TitleRef RefFor(BaseItem item) => new TitleRef
        {
            Id = item.InternalId.ToString(),
            Type = item.GetType().Name,
            Imdb = item.GetProviderId("Imdb") ?? "",
            Tmdb = item.GetProviderId("Tmdb") ?? "",
            Tvdb = item.GetProviderId("Tvdb") ?? "",
            Name = item.Name ?? "",
            Year = item.ProductionYear
        };

        internal static BaseItem? ById(string id)
        {
            if (_libraryManager == null || string.IsNullOrWhiteSpace(id)) return null;
            try
            {
                if (long.TryParse(id, out var internalId)) return _libraryManager.GetItemById(internalId);
                if (Guid.TryParse(id, out var guid)) return ItemLookup.ByGuid(_libraryManager, guid);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return null;
        }

        // A movie or show of the library itself: not a top-list or ranked copy, nothing in HSC's data folder.
        internal static bool IsOriginal(BaseItem? item)
        {
            if (item == null || !HomeScreenCompanionTask.IsTaggableTopLevelItem(item) || !TopListCollectionMirror.IsOriginal(item)) return false;
            string? data = null;
            try { data = Plugin.Instance?.DataFolderPath; } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            if (string.IsNullOrEmpty(data) || string.IsNullOrEmpty(item.Path)) return true;
            return !item.Path.StartsWith(data!.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase);
        }

        // The title's item: by its id, else by its ref (from refs, else from the saved config: the
        // page's Preview and Copy send the card without refs). Null when it is in the library under neither.
        // source: the source it is on, so a title in several libraries is taken from its top-list's libraries.
        internal static BaseItem? Resolve(string id, IEnumerable<TitleRef>? refs, TagConfig? source = null)
        {
            var item = ById(id);
            if (IsOriginal(item)) return item;
            var r = refs?.FirstOrDefault(x => x != null && string.Equals(x.Id, id, StringComparison.OrdinalIgnoreCase));
            if (r == null) AllRefs(Plugin.Instance?.Configuration).TryGetValue(id ?? "", out r);
            return r == null ? null : Find(r, PreferredLibraries(source));
        }

        // A hand-picked or pinned title with its other versions (Emby's merged versions,
        // Video.GetAlternateVersionIds), item first: the film is picked, so every version gets the tag,
        // as on an External list (owner 2026-12-17). Only originals of the same type, never HSC's copies
        // (they are linked as versions too). Shows have no versions.
        internal static List<BaseItem> WithVersions(BaseItem item)
        {
            var all = new List<BaseItem> { item };
            var lm = _libraryManager;
            if (lm == null || !(item is MediaBrowser.Controller.Entities.Movies.Movie) || !(item is Video video)) return all;
            try
            {
                foreach (var id in video.GetAlternateVersionIds())
                {
                    if (id == item.InternalId) continue;
                    var other = lm.GetItemById(id);
                    if (other != null && other.GetType() == item.GetType() && IsOriginal(other) && all.All(a => a.InternalId != other.InternalId)) all.Add(other);
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return all;
        }

        // The versions of a hand-picked or pinned film (Picked) → one of them, for this run: a
        // version can have other provider ids than the film, or none, and is still the same title
        // (PopularityCounter.FilmKeys, the playlist's one-copy-per-film). Emptied when a run starts.
        private static readonly System.Collections.Concurrent.ConcurrentDictionary<long, BaseItem> _pickedFilm
            = new System.Collections.Concurrent.ConcurrentDictionary<long, BaseItem>();

        internal static void ForgetPickedVersions() => _pickedFilm.Clear();

        /// <summary>WithVersions for a hand-picked or pinned title: its versions count as that title.</summary>
        internal static List<BaseItem> Picked(BaseItem item)
        {
            var all = WithVersions(item);
            if (all.Count < 2) return all;
            // One film for all its versions, whichever of them was picked: one with an IMDb id, else a
            // TMDb id (so it is the same title as that id on a list), then the lowest id.
            var film = all.OrderBy(v => string.IsNullOrEmpty(v.GetProviderId("Imdb")) ? 1 : 0)
                .ThenBy(v => string.IsNullOrEmpty(v.GetProviderId("Tmdb")) ? 1 : 0)
                .ThenBy(v => v.InternalId).First();
            foreach (var v in all) _pickedFilm[v.InternalId] = film;
            return all;
        }

        /// <summary>The hand-picked or pinned film a version came in with (see Picked); else the item itself.</summary>
        internal static BaseItem FilmOf(BaseItem item) =>
            item != null && _pickedFilm.TryGetValue(item.InternalId, out var film) ? film : item!;

        // The libraries chosen for the source's top-list (TopListLibraryIds, the only library choice a
        // source has); null when it makes no top-list or takes all libraries.
        internal static TopListLibraries? PreferredLibraries(TagConfig? source)
        {
            var lm = _libraryManager;
            if (lm == null || source == null || !SourceTopLists.IsOn(source)) return null;
            if (!(source.TopListLibraryIds ?? new List<string>()).Any(x => !string.IsNullOrWhiteSpace(x))) return null;
            try { var libs = TopListLibraries.For(source.TopListLibraryIds, lm); return libs.Gone ? null : libs; }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return null; }
        }

        // The library's original item for a ref: by IMDb, TMDb or TVDb id (TMDb and TVDb numbers are
        // only unique per type), never by name (owner 2026-11-23). Found in several libraries: one in
        // prefer first (the source's top-list libraries), then the lowest id.
        internal static BaseItem? Find(TitleRef r, TopListLibraries? prefer = null)
        {
            var lm = _libraryManager;
            if (lm == null || r == null) return null;
            var types = string.IsNullOrEmpty(r.Type) ? new[] { "Movie", "Series" } : new[] { r.Type };
            foreach (var (p, v) in new[] { ("Imdb", r.Imdb), ("Tmdb", r.Tmdb), ("Tvdb", r.Tvdb) })
            {
                if (string.IsNullOrWhiteSpace(v)) continue;
                var q = new InternalItemsQuery
                {
                    AnyProviderIdEquals = new List<KeyValuePair<string, string>> { new KeyValuePair<string, string>(p, v) },
                    IncludeItemTypes = types,
                    Recursive = true,
                    IsVirtualItem = false
                };
                try
                {
                    var hit = lm.GetItemList(q).Where(IsOriginal)
                        .OrderBy(i => prefer == null || prefer.Contains(i) ? 0 : 1).ThenBy(i => i.InternalId).FirstOrDefault();
                    if (hit != null) return hit;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return null;
        }

        // Every ref in the config by id (pinned and hand-picked), and the titles moved this session.
        internal static Dictionary<string, TitleRef> AllRefs(PluginConfiguration? config)
        {
            var map = new Dictionary<string, TitleRef>(StringComparer.OrdinalIgnoreCase);
            foreach (var t in config?.Tags ?? new List<TagConfig>())
                foreach (var r in (t?.PinnedItemRefs ?? new List<TitleRef>()).Concat(t?.ManualItemRefs ?? new List<TitleRef>()))
                    if (r != null && !string.IsNullOrEmpty(r.Id) && !map.ContainsKey(r.Id)) map[r.Id] = r;
            lock (_moved)
                foreach (var kv in _moved)
                    if (!map.ContainsKey(kv.Key) && map.TryGetValue(kv.Value, out var now)) map[kv.Key] = now;
            return map;
        }

        // A save (Plugin.UpdateConfiguration): the settings page does not send the refs, so each id
        // gets the one it had, or a new one from the library for a title just picked. An id of a
        // title this session moved becomes the new id.
        internal static void Carry(PluginConfiguration? current, PluginConfiguration? incoming)
        {
            if (incoming?.Tags == null) return;
            var known = AllRefs(current);
            foreach (var t in incoming.Tags)
            {
                if (t == null) continue;
                t.ManualItemIds = CarryList(t.ManualItemIds, t.ManualItemRefs, known, out var manualRefs);
                t.ManualItemRefs = manualRefs;
                t.PinnedItemIds = CarryList(t.PinnedItemIds, t.PinnedItemRefs, known, out var pinnedRefs);
                t.PinnedItemRefs = pinnedRefs;
            }
        }

        private static List<string> CarryList(List<string>? ids, List<TitleRef>? sent, Dictionary<string, TitleRef> known, out List<TitleRef> refs)
        {
            var outIds = new List<string>();
            refs = new List<TitleRef>();
            foreach (var raw in ids ?? new List<string>())
            {
                if (string.IsNullOrWhiteSpace(raw)) continue;
                var id = raw;
                lock (_moved) if (_moved.TryGetValue(id, out var moved) && !IsOriginal(ById(id))) id = moved;
                if (outIds.Contains(id)) continue;
                outIds.Add(id);
                var r = sent?.FirstOrDefault(x => x != null && string.Equals(x.Id, id, StringComparison.OrdinalIgnoreCase));
                if (r == null && known.TryGetValue(id, out var k)) r = k;
                if (r == null) { var item = ById(id); if (IsOriginal(item)) r = RefFor(item!); }
                if (r != null) refs.Add(Copy(r, id));
            }
            return outIds;
        }

        private static TitleRef Copy(TitleRef r, string id) => new TitleRef
        {
            Id = id, Type = r.Type ?? "", Imdb = r.Imdb ?? "", Tmdb = r.Tmdb ?? "", Tvdb = r.Tvdb ?? "", Name = r.Name ?? "", Year = r.Year
        };

        /// <summary>
        /// At the start of a run: every pinned and hand-picked id that is still in the library gets
        /// its ref (configs from before refs), and one that is gone moves to the item its ref finds
        /// (logged once per title). apply false (dry run): only logs what would change. True when
        /// the config was changed.
        /// </summary>
        internal static bool Refresh(IEnumerable<TagConfig>? tags, bool apply, Action<string> info)
        {
            if (_libraryManager == null || tags == null) return false;
            bool changed = false;
            var logged = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var found = new Dictionary<string, BaseItem?>(StringComparer.OrdinalIgnoreCase);
            foreach (var t in tags)
            {
                if (t == null) continue;
                var prefer = PreferredLibraries(t);
                if ((t.ManualItemIds?.Count ?? 0) > 0)
                {
                    var refs = t.ManualItemRefs ?? new List<TitleRef>();
                    if (RefreshList(t.ManualItemIds!, ref refs, "Hand-picked", apply, info, logged, found, t.TopListLibraryIds, prefer)) changed = true;
                    t.ManualItemRefs = refs;
                }
                if ((t.PinnedItemIds?.Count ?? 0) > 0)
                {
                    var refs = t.PinnedItemRefs ?? new List<TitleRef>();
                    if (RefreshList(t.PinnedItemIds!, ref refs, "Pinned", apply, info, logged, found, t.TopListLibraryIds, prefer)) changed = true;
                    t.PinnedItemRefs = refs;
                }
            }
            return changed;
        }

        private static bool RefreshList(List<string> ids, ref List<TitleRef> refs, string what, bool apply, Action<string> info,
            HashSet<string> logged, Dictionary<string, BaseItem?> found, List<string>? libraryIds, TopListLibraries? prefer)
        {
            bool changed = false;
            var newIds = new List<string>();
            var newRefs = new List<TitleRef>();
            foreach (var id in ids)
            {
                if (string.IsNullOrWhiteSpace(id)) { changed = true; continue; }
                var stored = refs.FirstOrDefault(x => x != null && string.Equals(x.Id, id, StringComparison.OrdinalIgnoreCase));
                var item = ById(id);
                if (IsOriginal(item))
                {
                    var now = RefFor(item!);
                    if (stored != null)
                    {
                        // Ids the item lost (a metadata refresh in progress) are kept.
                        if (now.Imdb.Length == 0) now.Imdb = stored.Imdb ?? "";
                        if (now.Tmdb.Length == 0) now.Tmdb = stored.Tmdb ?? "";
                        if (now.Tvdb.Length == 0) now.Tvdb = stored.Tvdb ?? "";
                    }
                    if (!newIds.Contains(id)) { newIds.Add(id); newRefs.Add(now); }
                    if (stored == null || !Same(stored, now)) changed = true;
                    continue;
                }
                BaseItem? hit = null;
                if (stored != null)
                {
                    // Per chosen libraries too: two sources can prefer different ones.
                    var cacheKey = id + "|" + (prefer == null ? "" : string.Join(",", libraryIds ?? new List<string>()));
                    if (!found.TryGetValue(cacheKey, out hit)) found[cacheKey] = hit = Find(stored, prefer);
                }
                if (hit == null)
                {
                    // Not found anywhere: kept, so the settings page lists it as not found.
                    if (!newIds.Contains(id)) { newIds.Add(id); if (stored != null) newRefs.Add(stored); }
                    continue;
                }
                var newId = hit.InternalId.ToString();
                var label = stored!.Name.Length > 0 ? stored.Name : (hit.Name ?? "");
                if (logged.Add(what + "|" + id))
                    info(apply ? $"{what} title '{label}' moved to a new item, updated"
                               : $"{what} title '{label}' moved to a new item, would be updated");
                if (!apply)
                {
                    if (!newIds.Contains(id)) { newIds.Add(id); newRefs.Add(stored); }
                    continue;
                }
                lock (_moved) _moved[id] = newId;
                changed = true;
                if (!newIds.Contains(newId)) { newIds.Add(newId); newRefs.Add(RefFor(hit)); }
            }
            if (refs.Count != newRefs.Count) changed = true;
            if (apply && changed)
            {
                ids.Clear();
                ids.AddRange(newIds);
                refs = newRefs;
            }
            return apply && changed;
        }

        private static bool Same(TitleRef a, TitleRef b) =>
            a.Id == b.Id && a.Type == b.Type && a.Imdb == b.Imdb && a.Tmdb == b.Tmdb && a.Tvdb == b.Tvdb && a.Name == b.Name && a.Year == b.Year;
    }
}
