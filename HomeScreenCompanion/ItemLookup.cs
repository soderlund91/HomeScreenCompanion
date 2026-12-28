using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using System;
using System.Collections.Concurrent;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Looks an item up by its Guid without Emby's slow way. Emby has no index on the Guid, so
    /// GetItemById(Guid) reads through its whole item table each time (LAN 2026-12-27, 588,000 rows:
    /// 20-35 ms a title, 5.6 s for a list of 300 films), while its own number (InternalId) is found
    /// at once. The number of each Guid is remembered until Emby restarts, and only used while that
    /// number still is that item (an item made again has the same Guid and a new number).
    /// Use it wherever saved Guids are looked up one after the other.
    /// </summary>
    internal static class ItemLookup
    {
        private static readonly ConcurrentDictionary<Guid, long> Numbers = new ConcurrentDictionary<Guid, long>();

        /// <summary>Same answer as GetItemById(Guid): null when the item is not in Emby.</summary>
        internal static BaseItem? ByGuid(ILibraryManager libraryManager, Guid id)
        {
            if (Numbers.TryGetValue(id, out var number))
            {
                if (libraryManager.GetItemById(number) is BaseItem known && known.Id == id) return known;
                Numbers.TryRemove(id, out _);
            }
            var item = libraryManager.GetItemById(id);
            if (item != null) Remember(item);
            return item;
        }

        /// <summary>An item at hand whose Guid is saved to be looked up later (TopListMembers).</summary>
        internal static void Remember(BaseItem item)
        {
            if (item.InternalId > 0) Numbers[item.Id] = item.InternalId;
        }
    }
}
