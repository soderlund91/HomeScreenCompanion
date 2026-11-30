using MediaBrowser.Common.Configuration;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Live TV recording folders, as Emby defines them: the folders set in the "livetv" configuration
    /// (RecordingFolderId / SeriesRecordingFolderId / MovieRecordingFolderId on 4.8+, a library folder
    /// picked in Emby's Live TV settings; RecordingPath / SeriesRecordingPath / MovieRecordingPath on
    /// older servers), plus Emby's default {DataPath}/livetv/recordings. Recordings carry no item-level
    /// marker, so an item is a recording when its path lies under one of these folders. Used by Your
    /// Next Watch when Settings > Features > Hide Live TV recordings is on.
    /// A recording folder can be a whole movie or show library: everything in it then counts (the
    /// setting's warning says so; owner, 2026-11-30). Based on brazerZa's PR #54.
    /// </summary>
    internal sealed class LiveTvRecordings
    {
        private static readonly string[] FolderIdKeys = { "RecordingFolderId", "SeriesRecordingFolderId", "MovieRecordingFolderId" };
        private static readonly string[] PathKeys = { "RecordingPath", "SeriesRecordingPath", "MovieRecordingPath" };

        private static IConfigurationManager? _config;

        internal static void Initialize(IConfigurationManager config) => _config = config;

        public IReadOnlyList<string> Folders { get; }

        private LiveTvRecordings(List<string> folders) { Folders = folders; }

        public static LiveTvRecordings Load(ILibraryManager libraryManager, IApplicationPaths? appPaths, Action<string>? log = null)
        {
            var folders = new List<string>();
            try
            {
                object? options = null;
                try { options = _config?.GetConfiguration("livetv"); }
                catch (Exception ex) { log?.Invoke("Live TV settings could not be read: " + ex.Message); }
                if (options != null)
                {
                    var type = options.GetType();
                    foreach (var key in FolderIdKeys)
                    {
                        var id = type.GetProperty(key)?.GetValue(options) as string;
                        if (string.IsNullOrWhiteSpace(id)) continue;
                        // Emby stores the folder's internal id ("1118119"); a Guid is resolved too.
                        long internalId = long.TryParse(id, out var n) ? n : libraryManager.GetInternalId(id);
                        if (internalId <= 0) continue;
                        var path = libraryManager.GetItemById(internalId)?.Path;
                        if (!string.IsNullOrWhiteSpace(path)) folders.Add(path!);
                        else log?.Invoke($"Live TV {key} {id} is not a folder in the library");
                    }
                    foreach (var key in PathKeys)
                        folders.Add(type.GetProperty(key)?.GetValue(options) as string ?? "");
                }
                if (appPaths != null) folders.Add(Path.Combine(appPaths.DataPath, "livetv", "recordings"));
            }
            catch (Exception ex) { log?.Invoke("Live TV recording folders could not be read: " + ex.Message); }
            return new LiveTvRecordings(folders.Where(f => !string.IsNullOrWhiteSpace(f))
                .Select(f => f.TrimEnd('/', '\\')).Where(f => f.Length > 0)
                .Distinct(StringComparer.OrdinalIgnoreCase).ToList());
        }

        public bool Contains(BaseItem item)
        {
            var path = item.Path;
            if (string.IsNullOrEmpty(path) || Folders.Count == 0) return false;
            foreach (var folder in Folders)
            {
                if (path.Length <= folder.Length || !path.StartsWith(folder, StringComparison.OrdinalIgnoreCase)) continue;
                var sep = path[folder.Length];
                if (sep == '/' || sep == '\\') return true;
            }
            return false;
        }
    }
}
