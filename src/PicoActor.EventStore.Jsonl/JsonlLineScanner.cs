namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// Pull-based line reader over an open stream: splits on a newline and NOTHING ELSE (a <c>StreamReader</c>
/// would also break on a lone carriage return, which this store's rule does not), and reports the final
/// line as UNTERMINATED so the caller can treat it as the torn tail rather than as an event.
/// <para>
/// The stream is owned by the caller: this type only advances through it.
/// </para>
/// <para>
/// THE READ SIZE IS A PARAMETER, because the two callers ask two different questions. A full pass
/// (<see cref="JsonlEventStore.LoadAsync"/>, a cursor drain) walks every byte of the file, so 64 KiB per
/// read is the right amortisation. A FIRST-LINE peek reads ~40 bytes and then stops — renting 64 KiB for
/// it is what made an IdOnly enumeration of 4 600 streams allocate 313 MB (audit C1/C5). A line that does
/// not fit is not a problem: the scanner spills into its accumulator and keeps reading, so the LINE RULE is
/// identical at every size.
/// </para>
/// </summary>
internal sealed class JsonlLineScanner
{
    /// <summary>
    /// The buffer a full pass reads through — the size that keeps a 100 000-line drain at one syscall per
    /// 64 KiB instead of one per line.
    /// </summary>
    internal const int FullPassBytes = JsonlLines.SegmentBytes;

    /// <summary>
    /// The buffer a first-line peek reads through. A store's first line is an event header plus its
    /// payload (tens to a few hundred bytes), so 512 B answers it in one read in the common case while
    /// staying two orders of magnitude below the full-pass buffer; a longer first line costs one more
    /// read, never a different answer.
    /// </summary>
    internal const int FirstLineBytes = 512;

    private readonly Stream _stream;
    private readonly byte[] _buffer;
    private readonly bool _syncReads;

    /// <summary>
    /// The accumulator for a line that does not fit in one read. NULL until such a line arrives: a peek
    /// whose first line sits in the buffer allocates nothing at all, which is the whole point.
    /// </summary>
    private List<byte>? _line;

    private int _offset;
    private int _count;
    private bool _endOfFile;
    private int _start;
    private int _length;
    private bool _inBuffer;
    private byte[]? _current;

    internal JsonlLineScanner(Stream stream)
        : this(stream, FullPassBytes) { }

    internal JsonlLineScanner(Stream stream, int bufferBytes)
        : this(stream, new byte[bufferBytes]) { }

    /// <summary>
    /// The overload for a caller that ALREADY OWNS the buffer — a pooled one, in practice. The scanner
    /// never returns it: the owner's <c>finally</c> does, which is why this type needs no disposal
    /// lifetime of its own.
    /// <para>
    /// <paramref name="syncReads"/> is for a FIRST-LINE peek, and it is not a micro-optimisation of the
    /// same shape: the peek's stream is opened unbuffered and never uses asynchronous I/O, so
    /// <see cref="Stream.ReadAsync"/> was spending a thread-pool hop — and ~150 B — around a syscall that
    /// blocks that thread either way. Worse, the hop moved the continuation to ANOTHER thread, which
    /// dropped the caller's pooled buffer out of its pool on the way back. Reading synchronously keeps the
    /// peek on one thread and inside one pool slot. The LINE RULE below is shared by both modes — only the
    /// byte source differs — which is the whole reason this is a flag and not a second reader.
    /// </para>
    /// </summary>
    internal JsonlLineScanner(Stream stream, byte[] buffer, bool syncReads = false)
    {
        _stream = stream;
        _buffer = buffer;
        _syncReads = syncReads;
    }

    /// <summary>
    /// The line produced by the last successful <see cref="MoveNextAsync"/>, as a VIEW over the buffer or
    /// over the accumulator — valid until the next <see cref="MoveNextAsync"/> (and, when the buffer was
    /// handed in, until its owner returns it).
    /// <para>
    /// This is the member a first-line peek reads: it is what deletes the per-line <c>ToArray</c> copy
    /// when the line already sits in the buffer.
    /// </para>
    /// </summary>
    internal ReadOnlySpan<byte> CurrentSpan =>
        _inBuffer ? _buffer.AsSpan(_start, _length)
        : _line is null ? default
        : CollectionsMarshal.AsSpan(_line);

    /// <summary>
    /// The line produced by the last successful <see cref="MoveNextAsync"/>, as an ARRAY the caller may
    /// keep across later reads (materialised on first access, so a caller that uses
    /// <see cref="CurrentSpan"/> pays nothing).
    /// </summary>
    internal byte[] Current => _current ??= CurrentSpan.ToArray();

    /// <summary>False only for the final line of a file that does not end in a newline (the torn tail).</summary>
    internal bool CurrentTerminated { get; private set; }

    /// <summary>Advance to the next line; false once the stream is exhausted.</summary>
    internal async ValueTask<bool> MoveNextAsync(CancellationToken ct)
    {
        _line?.Clear();
        _current = null;
        _inBuffer = false;

        while (true)
        {
            if (_offset < _count)
            {
                var newline = Array.IndexOf(_buffer, JsonlLines.NewLine, _offset, _count - _offset);
                if (newline >= 0)
                {
                    if (_line is null || _line.Count == 0)
                    {
                        // The whole line is inside the bytes already read: hand back a VIEW, no copy.
                        _start = _offset;
                        _length = newline - _offset;
                        _inBuffer = true;
                    }
                    else
                    {
                        _line.AddRange(_buffer.AsSpan(_offset, newline - _offset));
                    }

                    _offset = newline + 1;
                    CurrentTerminated = true;
                    return true;
                }

                // No terminator in what is left of this read: the line continues in the next one.
                (_line ??= new List<byte>(256)).AddRange(_buffer.AsSpan(_offset, _count - _offset));
                _offset = _count;
            }

            if (_endOfFile)
            {
                if (_line is null || _line.Count == 0)
                    return false;

                CurrentTerminated = false;
                return true;
            }

            _count = _syncReads
                ? _stream.Read(_buffer)
                : await _stream.ReadAsync(_buffer, ct).ConfigureAwait(false);
            _offset = 0;
            if (_count > 0)
                continue;

            _count = 0;
            _endOfFile = true;
        }
    }
}
