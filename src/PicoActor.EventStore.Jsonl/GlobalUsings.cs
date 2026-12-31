// The store's read path is byte-shaped (little-endian snapshot headers, '\n' framing) and its whole
// state is a bounded table of gates plus counters — BinaryPrimitives and ConcurrentDictionary are
// not in the implicit usings. ExceptionDispatchInfo re-raises a LATCHED failure as the failure it was.
// SafeFileHandle is the snapshot calibration's witness: two POSITIONAL reads that must not disturb (or be
// disturbed by) the seek a verification is in the middle of, which a buffered FileStream would.
// PicoJetson carries the JSON facade, the generator and the generation attribute the store's generation
// point names (PicoJsonSerializable). PicoSerDe.Core is NOT imported: the store never spells one of its
// types, and leaning on it transitively would turn a future PrivateAssets change upstream into a CS0246.
global using System.Buffers;
global using System.Buffers.Binary;
global using System.Collections.Concurrent;
global using System.Collections.Frozen;
// Uri.EscapeDataString / InvariantCulture decimal spelling of the persisted stream header and manifest.
global using System.Globalization;
global using System.Runtime.ExceptionServices;
// CollectionsMarshal.AsSpan is how the line scanner hands back the accumulator it already filled
// WITHOUT the per-line ToArray copy — the view is over the list's own array, not a snapshot of it.
global using System.Runtime.InteropServices;
global using System.Text;
global using Microsoft.Win32.SafeHandles;
global using PicoActor.Abs;
global using PicoJetson;
global using PicoLog.Abs;
global using PicoMediator.Abs;
