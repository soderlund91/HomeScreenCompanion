using System;
using System.Collections.Generic;
using System.Linq;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Restore of a backup: the sources and top-lists come back with the backup's record of the home
    /// rows and playlists HSC made (HomeSectionTracked, PlaylistMappings), which is older than what is
    /// there now. Today's record is kept on top of it (owner 2026-12-26): a user picked after the
    /// backup is not picked any more, and the next sync takes their row and playlist away, as when
    /// they are unticked on the page, instead of leaving them behind with nothing tracking them.
    /// A source or list that is only here is RecordDeletedGroups' / QueueVanished's.
    /// </summary>
    internal static class RestoredTracking
    {
        private static bool Same(string? a, string? b) => HomeSectionSyncTask.NormId(a) == HomeSectionSyncTask.NormId(b);

        internal static void Keep(IList<TagConfig> tagsBefore, IList<TopListHomeSection> listsBefore, PluginConfiguration config, Func<string, bool> knownUser)
        {
            foreach (var group in (config.Tags ?? new List<TagConfig>()).GroupBy(HomeScreenCompanionTask.GroupKey, StringComparer.OrdinalIgnoreCase))
            {
                var now = tagsBefore.Where(t => string.Equals(HomeScreenCompanionTask.GroupKey(t), group.Key, StringComparison.OrdinalIgnoreCase)).ToList();
                var tc = group.First();   // the entry of a source the runs keep the record on
                if (now.Count == 0 || now.Contains(tc)) continue;   // only in the backup, or the sources were not restored
                var key = HomeSectionSyncTask.SourceKey(tc.Name, tc.Tag);

                Rows(tc.HomeSectionTracked ??= new List<HomeSectionTracking>(), now.SelectMany(t => t.HomeSectionTracked ?? new List<HomeSectionTracking>()),
                    tc.HomeSectionUserIds, config, key, knownUser);

                var maps = tc.PlaylistMappings ??= new List<PlaylistMapping>();
                foreach (var m in now.SelectMany(t => t.PlaylistMappings ?? new List<PlaylistMapping>())
                    .Where(m => !string.IsNullOrEmpty(m.UserId) && !string.IsNullOrEmpty(m.PlaylistId) && knownUser(m.UserId))
                    .GroupBy(m => HomeSectionSyncTask.NormId(m.UserId)).Select(g => g.First()).ToList())
                {
                    if (LeftToCopyAndSync(config, HomeSyncAddition.Playlist, key, m.UserId, tc.PlaylistUserIds)) continue;
                    maps.RemoveAll(x => Same(x.UserId, m.UserId));
                    maps.Add(new PlaylistMapping { UserId = AsPicked(tc.PlaylistUserIds, m.UserId), PlaylistId = m.PlaylistId, LastSyncedItemIds = (m.LastSyncedItemIds ?? new List<long>()).ToList() });
                }
            }

            foreach (var tl in config.TopLists ?? new List<TopListHomeSection>())
            {
                var now = listsBefore.FirstOrDefault(t => string.Equals((t.TagName ?? "").Trim(), (tl.TagName ?? "").Trim(), StringComparison.OrdinalIgnoreCase)
                    && ShowTopList.IsShows(t) == ShowTopList.IsShows(tl));
                if (now == null || ReferenceEquals(now, tl)) continue;
                Rows(tl.HomeSectionTracked ??= new List<HomeSectionTracking>(), now.HomeSectionTracked ?? new List<HomeSectionTracking>(),
                    tl.HomeSectionUserIds, config, HomeSectionSyncTask.TopListKey(tl.TagName), knownUser);
            }
        }

        // Today's row of a user wins over the backup's: its id is the one on their home screen now.
        private static void Rows(List<HomeSectionTracking> restored, IEnumerable<HomeSectionTracking> now, List<string>? picked,
            PluginConfiguration config, string key, Func<string, bool> knownUser)
        {
            foreach (var r in now.Where(r => !string.IsNullOrEmpty(r.UserId) && !string.IsNullOrEmpty(r.SectionId) && knownUser(r.UserId))
                .GroupBy(r => HomeSectionSyncTask.NormId(r.UserId)).Select(g => g.First()).ToList())
            {
                if (LeftToCopyAndSync(config, HomeSyncAddition.Home, key, r.UserId, picked)) continue;
                restored.RemoveAll(x => Same(x.UserId, r.UserId));
                restored.Add(new HomeSectionTracking { UserId = AsPicked(picked, r.UserId), SectionId = r.SectionId, RowTitle = r.RowTitle, RowShows = r.RowShows });
            }
        }

        // The user's id as the restored user list writes it (the home sections step compares them as they are).
        private static string AsPicked(List<string>? picked, string userId) =>
            (picked ?? new List<string>()).FirstOrDefault(u => Same(u, userId)) ?? userId;

        // Put on the source by Copy & Sync, not by hand, and still copied to by a profile (also a
        // paused one): Copy & Sync puts them on it again by its own record, so no sync takes the row away.
        private static bool LeftToCopyAndSync(PluginConfiguration config, string list, string key, string userId, List<string>? picked) =>
            !(picked ?? new List<string>()).Any(u => Same(u, userId))
            && (config.HomeSyncAdditions ?? new List<HomeSyncAddition>()).Any(a => a.List == list && Same(a.UserId, userId) && string.Equals(a.Key, key, StringComparison.OrdinalIgnoreCase))
            && config.EffectiveHomeSyncProfiles().Any(p => (p.TargetUserIds ?? new List<string>()).Any(u => Same(u, userId)));
    }
}
