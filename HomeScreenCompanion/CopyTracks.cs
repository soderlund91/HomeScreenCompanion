using MediaBrowser.Controller.Entities;
using MediaBrowser.Model.Entities;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;

namespace HomeScreenCompanion
{
    /// <summary>
    /// A title's external subtitles (and audio tracks) on its .strm copy.
    ///
    /// Every time Emby refreshes an item it compares the external tracks saved on it with the files
    /// it finds next to it (FFProbeProvider.HasChanged). A copy used to be saved with the paths in
    /// the original's own folder, which are never next to the copy, so each refresh of the library
    /// "read the copy again": a .strm is not probed then, so its streams and resolution were
    /// emptied, and reading its nfo again emptied its cast. The next sync wrote it all back, and so
    /// on (user logs 2026-12-26: the same 42 of 102 films every time; confirmed on LAN 2026-12-27).
    ///
    /// So the files are put next to the copy, named after it, and the copy is saved with those
    /// paths: a symbolic link, or where links cannot be made (Windows without the right) a copy of
    /// a subtitle file, marked ".hsc" in its name. A track that can be given neither is left out.
    /// Only links and marked files are ever removed: a file someone else put there stays.
    /// </summary>
    internal static class CopyTracks
    {
        private const string Mark = ".hsc";

        // File.CreateSymbolicLink and FileSystemInfo.LinkTarget are newer than netstandard2.0; Emby's runtime has them.
        private static readonly MethodInfo? CreateLink =
            typeof(File).GetMethod("CreateSymbolicLink", new[] { typeof(string), typeof(string) });
        private static readonly PropertyInfo? LinkTarget = typeof(FileSystemInfo).GetProperty("LinkTarget");
        private static readonly MethodInfo CloneMethod =
            typeof(object).GetMethod("MemberwiseClone", BindingFlags.Instance | BindingFlags.NonPublic)!;

        // A sync and the real-time handler can work on the same copy: one file is placed at a time.
        private static readonly object Sync = new object();

        // Links could not be made here: files are copied until Emby restarts.
        private static volatile bool _noLinks = CreateLink == null || LinkTarget == null;

        /// <summary>The original's streams as the copy should have them, with its external files put next to the copy.</summary>
        internal static List<MediaStream> Place(BaseItem copy, BaseItem original, List<MediaStream> streams)
        {
            if (!streams.Any(s => s.IsExternal) || string.IsNullOrEmpty(copy.Path)) return streams;
            var copyBase = Path.Combine(Path.GetDirectoryName(copy.Path) ?? "", Path.GetFileNameWithoutExtension(copy.Path));
            var originalBase = Path.GetFileNameWithoutExtension(original.Path ?? "");
            var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var result = new List<MediaStream>();
            foreach (var stream in streams)
            {
                if (!stream.IsExternal) { result.Add(stream); continue; }
                string? placed = null;
                try
                {
                    if (!string.IsNullOrEmpty(stream.Path) && File.Exists(stream.Path))
                    {
                        // "<film>.en.srt" → ".en.srt"; a file named otherwise (a Subs folder) keeps its whole name.
                        var name = Path.GetFileName(stream.Path);
                        var suffix = originalBase.Length > 0 && name.StartsWith(originalBase + ".", StringComparison.OrdinalIgnoreCase)
                            ? name.Substring(originalBase.Length) : "." + name;
                        var unique = suffix;
                        for (int n = 2; !used.Add(unique); n++) unique = "." + n + suffix;
                        bool subtitle = stream.Type == MediaStreamType.Subtitle;
                        lock (Sync) placed = PlaceFile(stream.Path, copyBase, unique, subtitle);
                        // VobSub: the .sub is read together with the .idx beside it.
                        if (placed != null && subtitle && string.Equals(Path.GetExtension(name), ".sub", StringComparison.OrdinalIgnoreCase))
                        {
                            var idx = Path.ChangeExtension(stream.Path, ".idx");
                            if (File.Exists(idx)) lock (Sync) PlaceFile(idx, copyBase, Path.ChangeExtension(unique, ".idx"), true);
                        }
                    }
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                if (placed == null) continue;
                var mine = (MediaStream)CloneMethod.Invoke(stream, null);
                mine.Path = placed;
                result.Add(mine);
            }
            return result;
        }

        /// <summary>
        /// Adds the tracks the copy has of its own: a file next to it that HSC did not put there, such
        /// as a subtitle downloaded to the copy. Left out, each refresh would read the copy again.
        /// </summary>
        internal static List<MediaStream> AddOwn(BaseItem copy, List<MediaStream> before, List<MediaStream> streams)
        {
            var own = OwnOf(copy, before).OrderBy(s => s.Path, StringComparer.Ordinal).ToList();
            if (own.Count == 0) return streams;
            var result = new List<MediaStream>(streams);
            int index = streams.Count == 0 ? 0 : streams.Max(s => s.Index) + 1;
            foreach (var stream in own)
            {
                var mine = (MediaStream)CloneMethod.Invoke(stream, null);
                mine.Index = index++;
                result.Add(mine);
            }
            return result;
        }

        /// <summary>The copy has a track of its own (see AddOwn).</summary>
        internal static bool HasOwn(BaseItem copy, List<MediaStream> streams) => OwnOf(copy, streams).Any();

        private static IEnumerable<MediaStream> OwnOf(BaseItem copy, List<MediaStream> streams)
        {
            var folder = Path.GetDirectoryName(copy.Path) ?? "";
            return streams.Where(s => s.IsExternal && !string.IsNullOrEmpty(s.Path)
                && string.Equals(Path.GetDirectoryName(s.Path), folder, StringComparison.Ordinal)
                && File.Exists(s.Path) && !IsOurs(s.Path));
        }

        /// <summary>Removes files HSC put next to the copy for tracks it no longer has (before: its streams until now).</summary>
        internal static void DropOld(BaseItem copy, List<MediaStream> before, List<MediaStream> now)
        {
            var folder = Path.GetDirectoryName(copy.Path) ?? "";
            foreach (var path in before.Where(s => s.IsExternal && !string.IsNullOrEmpty(s.Path)).Select(s => s.Path))
            {
                if (now.Any(s => string.Equals(s.Path, path, StringComparison.Ordinal))) continue;
                if (!string.Equals(Path.GetDirectoryName(path), folder, StringComparison.Ordinal) || !IsOurs(path)) continue;
                TryDelete(path);
                if (string.Equals(Path.GetExtension(path), ".sub", StringComparison.OrdinalIgnoreCase))
                {
                    var idx = Path.ChangeExtension(path, ".idx");
                    if (IsOurs(idx)) TryDelete(idx);
                }
            }
        }

        /// <summary>Removes what HSC put in a copy folder for titles that are no longer in it. baseNames: the copies' file names without extension.</summary>
        internal static void RemoveOrphans(string folderPath, IEnumerable<string> baseNames)
        {
            var bases = new HashSet<string>(baseNames, StringComparer.OrdinalIgnoreCase);
            foreach (var f in Directory.GetFiles(folderPath))
            {
                var ext = Path.GetExtension(f).ToLowerInvariant();
                if (ext == ".strm" || ext == ".nfo" || ext == ".jpg") continue;
                if (IsOurs(f) && !BelongsTo(f, bases)) TryDelete(f);
            }
        }

        private static readonly HashSet<string> SubtitleTypes = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
            { ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup", ".smi" };

        /// <summary>A track file HSC put there, or a subtitle downloaded to the copy, for a copy that is still wanted.</summary>
        internal static bool Keep(string file, HashSet<string> baseNames) =>
            (IsOurs(file) || SubtitleTypes.Contains(Path.GetExtension(file))) && BelongsTo(file, baseNames);

        // "<copy>.en.forced.srt" belongs to "<copy>" (names may have dots of their own).
        private static bool BelongsTo(string file, HashSet<string> baseNames)
        {
            var name = Path.GetFileName(file);
            for (int dot = name.LastIndexOf('.'); dot > 0; dot = name.LastIndexOf('.', dot - 1))
                if (baseNames.Contains(name.Substring(0, dot))) return true;
            return false;
        }

        private static bool IsOurs(string file) =>
            Path.GetFileName(file).IndexOf(Mark + ".", StringComparison.OrdinalIgnoreCase) > 0 ? File.Exists(file) : IsLink(file);

        private static bool IsLink(string file)
        {
            try { return (File.GetAttributes(file) & FileAttributes.ReparsePoint) != 0; }
            catch { return false; } // not there
        }

        private static bool Exists(string file)
        {
            try { File.GetAttributes(file); return true; } // a link to a file that is gone counts
            catch { return false; }
        }

        // The path of the track next to the copy; null when it could not be put there.
        private static string? PlaceFile(string source, string copyBase, string suffix, bool mayCopy)
        {
            var link = copyBase + suffix;
            bool isLink = IsLink(link);
            if (isLink && LinkTarget != null && string.Equals(LinkTarget.GetValue(new FileInfo(link)) as string, source, StringComparison.Ordinal))
                return link;
            if (!_noLinks)
            {
                // Someone else's file has the name: ours is marked.
                if (!isLink && Exists(link)) link = copyBase + Mark + suffix;
                if (IsLink(link) && string.Equals(LinkTarget!.GetValue(new FileInfo(link)) as string, source, StringComparison.Ordinal)) return link;
                try
                {
                    if (Exists(link)) File.Delete(link);
                    CreateLink!.Invoke(null, new object[] { link, source });
                    return link;
                }
                catch (Exception ex)
                {
                    _noLinks = true;
                    PluginLog.Swallowed(ex.InnerException ?? ex);
                }
            }
            if (!mayCopy) return null; // an audio track is too large to copy
            var target = copyBase + Mark + suffix;
            var from = new FileInfo(source);
            if (IsLink(target)) File.Delete(target); // never written through to the original
            var to = new FileInfo(target);
            if (to.Exists && to.Length == from.Length && to.LastWriteTimeUtc == from.LastWriteTimeUtc) return target;
            File.Copy(source, target, overwrite: true);
            File.SetLastWriteTimeUtc(target, from.LastWriteTimeUtc);
            return target;
        }

        private static void TryDelete(string file)
        {
            try { File.Delete(file); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }
    }
}
