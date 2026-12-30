using MediaBrowser.Common.Configuration;
using MediaBrowser.Common.Plugins;
using MediaBrowser.Model.Plugins;
using MediaBrowser.Model.Serialization;
using MediaBrowser.Model.Drawing;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace HomeScreenCompanion
{
    public class Plugin : BasePlugin<PluginConfiguration>, IHasWebPages, IHasThumbImage
    {
        public override string Name => "Home Screen Companion";

        public override Guid Id => new Guid("7c10708f-43e4-4d69-923c-77d01802315b");

        public override string Description => "Auto-tagging, collection management and home screen sync for Emby.";

        public Plugin(IApplicationPaths applicationPaths, IXmlSerializer xmlSerializer)
            : base(applicationPaths, xmlSerializer)
        {
            Instance = this;
            AppPaths = applicationPaths;
            XmlSerializer = xmlSerializer;
        }

        public static Plugin Instance { get; private set; } = null!;
        public static IApplicationPaths AppPaths { get; private set; } = null!;
        public static new IXmlSerializer XmlSerializer { get; private set; } = null!;

        public override void UpdateConfiguration(BasePluginConfiguration configuration)
        {
            RecentTv.Normalize(configuration as PluginConfiguration, SourceTopLists.Json);
            // Sources with Top-List on: their TopLists entries follow the source (first, so the
            // steps below see the lists as saved).
            SourceTopLists.Derive(Configuration, configuration as PluginConfiguration);
            if (configuration is PluginConfiguration saved)
                PluginLog.Write("INF", "Settings", $"Settings saved — {RunLog.Plural(saved.Tags?.Count ?? 0, "source entry", "source entries")}, {RunLog.Plural(saved.TopLists?.Count ?? 0, "top-list")}");
            var wasMirroring = Configuration?.TopListMirrorCollections ?? false;
            var wasDryRun = Configuration?.DryRunMode ?? false;
            HomeScreenCompanionTask.KeepLastRunCounts(Configuration, configuration as PluginConfiguration);
            // A home row switched on (e.g. rows taken over): its Position is in effect, nothing moves.
            RowPlacement.NoteHomeRowsSwitchedOn(Configuration, configuration as PluginConfiguration);
            // A changed row Position: the next run moves the rows already there (see RowPlacement).
            RowPlacement.NoteChanges(Configuration, configuration as PluginConfiguration);
            // Groups deleted on the settings page: their tag and home rows are cleaned up by the next full run.
            HomeScreenCompanionTask.RecordDeletedGroups(Configuration, configuration as PluginConfiguration);
            LegacyForkCleanup.KeepCleanupDone(Configuration, configuration as PluginConfiguration);
            // What Copy & Sync added for its target users is the task's own record (the page never
            // edits it). A copy: a running Copy & Sync keeps working on the old one (see SaveRunChanges).
            if (configuration is PluginConfiguration incoming && Configuration is PluginConfiguration current)
            {
                incoming.HomeSyncAdditions = (current.HomeSyncAdditions ?? new List<HomeSyncAddition>())
                    .Select(a => new HomeSyncAddition { List = a.List, Key = a.Key, UserId = a.UserId, Picked = a.Picked, SectionId = a.SectionId, FromCopyAll = a.FromCopyAll }).ToList();
                HomeSectionSyncTask.KeepKeysOfRenamedSources(current, incoming);
                // Row shuffle: its rows follow renamed sources; a new or changed set starts now.
                RowShuffle.Saved(current, incoming, HomeSectionSyncTask.RenamedSourceKeys(current, incoming, withTopLists: true));
                // A Position that points at a rotating source's row follows when the source is renamed.
                RowPlacement.FollowRenamedSources(incoming, RotatingRow.Renames(current, incoming));
                // The page does not send it: once the tour has been shown it stays shown.
                incoming.WelcomeTourSeen = incoming.WelcomeTourSeen || current.WelcomeTourSeen;
                // Pinned and hand-picked titles keep what they are next to their ids (the page does not send it).
                try { TitleRefs.Carry(current, incoming); } catch (Exception ex) { PluginLog.Swallowed(ex); }
            }
            base.UpdateConfiguration(configuration);
            HomeScreenCompanionTask.RecordImportedCollections(Configuration);
            // Toggling the collection mirror adds (or removes) memberships for all existing copies.
            // So does switching Dry Run Mode off: the mirror only logged what it would do meanwhile.
            if (Configuration!.TopListMirrorCollections != wasMirroring || (wasDryRun && !Configuration.DryRunMode))
                TopListCollectionMirror.QueueFullSync();
            // The Missing tab's kept file follows its settings (turned on, another folder or format).
            if (Configuration.ShowMissingTitles && Configuration.MissingExportToFile)
                MissingTitlesExport.Queue(TimeSpan.FromSeconds(5));
        }

        // Every config save (the settings page and the server's own saves) can change which
        // titles carry a badge on their real poster (during a sync: rebuilt once it has finished).
        public override void SaveConfiguration()
        {
            base.SaveConfiguration();
            HomeScreenCompanionTask.RecordImportedCollections(Configuration);
            RealPosterBadges.ConfigSaved();
        }

        // A save that cannot change any badge: only who is on which source or top-list and where
        // their rows are (Copy & Sync, which saves on most runs since Copy all makes new rows).
        internal void SaveUsersAndRows()
        {
            base.SaveConfiguration();
            HomeScreenCompanionTask.RecordImportedCollections(Configuration);
        }

        // The welcome tour opened by itself: it does not open by itself again. Saved on its own, so
        // the page's unsaved changes and Save's checks are not involved.
        internal void MarkWelcomeTourSeen()
        {
            if (Configuration.WelcomeTourSeen) return;
            Configuration.WelcomeTourSeen = true;
            base.SaveConfiguration();
        }

        public IEnumerable<PluginPageInfo> GetPages()
        {
            var assembly = GetType().Assembly;

            var htmlPath = assembly.GetManifestResourceNames().FirstOrDefault(r => r.EndsWith("configPage.html"));
            var jsPath = assembly.GetManifestResourceNames().FirstOrDefault(r => r.EndsWith("configPage.js"));

            if (htmlPath == null || jsPath == null)
            {
                return new List<PluginPageInfo>();
            }

            return new[]
            {
                new PluginPageInfo
                {
                    Name = "HomeScreenCompanion",
                    EmbeddedResourcePath = htmlPath,

                    EnableInMainMenu = true,
                    DisplayName = "Home Screen Companion",
                    MenuIcon = "home"
                },
                new PluginPageInfo
                {
                    Name = "HomeScreenCompanionJS",
                    EmbeddedResourcePath = jsPath
                }
            };
        }

        public Stream GetThumbImage()
        {
            var type = GetType();
            var thumbPath = type.Assembly.GetManifestResourceNames().FirstOrDefault(r => r.EndsWith("thumb.png"));
            return (thumbPath != null ? type.Assembly.GetManifestResourceStream(thumbPath) : Stream.Null) ?? Stream.Null;
        }

        public ImageFormat ThumbImageFormat => ImageFormat.Png;
    }
}