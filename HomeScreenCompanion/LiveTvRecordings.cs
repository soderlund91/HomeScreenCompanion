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
    /// Live TV recording folders, as Emby itself defines them: the folders set in the "livetv"
    /// configuration (RecordingFolderId / SeriesRecordingFolderId / MovieRecordingFolderId on 4.10,
    /// RecordingPath / SeriesRecordingPath / MovieRecordingPath on older servers), else Emby's
    /// default {DataPath}/livetv/recordings. Recordings carry no item-level marker, so an item is a
    /// recording when its path lies under one of these folders.
    /// </summary>
    internal sealed class LiveTvRecordings
    {
        private static readonly string[] FolderIdKeys = { "RecordingFolderId", "SeriesRecordingFolderId", "MovieRecordingFolderId" };
        private static readonly string[] PathKeys = { "RecordingPath", "SeriesRecordingPath", "MovieRecordingPath" };

        public IReadOnlyList<string> Folders { get; }

        private LiveTvRecordings(List<string> folders) { Folders = folders; }

        public static LiveTvRecordings Load(IConfigurationManager? config, ILibraryManager libraryManager, IApplicationPaths? appPaths, Action<string>? log = null)
        {
            var folders = new List<string>();
            try
            {
                object? options = null;
                try { options = config?.GetConfiguration("livetv"); } catch { }
                if (options != null)
                {
                    var type = options.GetType();
                    foreach (var key in FolderIdKeys)
                    {
                        var id = type.GetProperty(key)?.GetValue(options) as string;
                        if (string.IsNullOrWhiteSpace(id)) continue;
                        var internalId = libraryManager.GetInternalId(id);
                        if (internalId == 0) continue;
                        var path = libraryManager.GetItemById(internalId)?.Path;
                        if (!string.IsNullOrWhiteSpace(path)) folders.Add(path);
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
