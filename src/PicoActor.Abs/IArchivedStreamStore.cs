namespace PicoActor.Abs;

/// <summary>
/// Outcome of <see cref="IActorSystem.TryArchiveAsync{T}(Guid)"/> /
/// <see cref="IArchivedStreamStore.TryArchiveAsync"/>.
/// </summary>
public enum ArchiveOutcome
{
    /// <summary>The stream was moved out of the hot root into the archive root.</summary>
    Archived,

    /// <summary>The stream is already archived; nothing was moved.</summary>
    AlreadyArchived,

    /// <summary>No stream exists for the id (neither hot nor archived).</summary>
    NotFound,

    /// <summary>
    /// The stream exists and is NOT terminal (its last event does not terminate the actor): the
    /// framework gate refused to move it. Only <see cref="IActorSystem.TryArchiveAsync"/> can answer
    /// this; a direct <see cref="IArchivedStreamStore.TryArchiveAsync"/> call moves without judging.
    /// </summary>
    NotTerminal,
}

/// <summary>
/// Optional capability of an <see cref="IEventStore"/>: move a finished stream to a cold archive root
/// and restore it later. Discovered the same way every optional capability is —
/// <c>store is IArchivedStreamStore</c> — and it does NOT change an existing <see cref="IEventStore"/>
/// member: a store that does not declare it keeps today's behaviour (a stream that is not there reads
/// as absent, and nothing can be archived).
/// <para>
/// THE <see cref="IEventStore"/> CONTRACT IS UNCHANGED. <see cref="IEventStore.LoadAsync"/> does not
/// look in the archive: an archived stream loads as an EMPTY stream (it is not in the hot root), so a
/// caller that must distinguish "absent" from "archived" asks <see cref="IsArchivedAsync"/> first.
/// A store whose stream is archived is the same shape a relocated stream always had; the capability
/// is what lets the framework refuse to resurrect it and what makes the move a supported operation.
/// </para>
/// <para>
/// TERMINALITY IS THE FRAMEWORK'S GATE, NOT THE STORE'S. <see cref="TryArchiveAsync"/> only moves
/// bytes (stream + snapshot sidecar) and is atomic per id (one winner; a concurrent caller answers
/// <see cref="ArchiveOutcome.AlreadyArchived"/>). Applications call
/// <see cref="IActorSystem.TryArchiveAsync{T}(Guid)"/>, which reads the stream's last event through
/// <see cref="IEventLogTailReader"/> and asks the actor's terminal predicate before any move — a
/// non-terminal stream is answered <see cref="ArchiveOutcome.NotTerminal"/> and stays hot.
/// </para>
/// <para>
/// BOTH HALVES ARE NEVER MERGED. When a hot stream AND a cold stream exist for one id (a copied
/// directory, an interrupted move), archive and restore both REFUSE (throw
/// <see cref="InvalidOperationException"/>) and move neither half — the operator reconciles them by
/// hand. Nothing is ever deleted by this capability.
/// </para>
/// <para>
/// After an archive the stream is closed to appends: <see cref="IEventStore.AppendAsync"/> throws
/// <see cref="InvalidOperationException"/> until the stream is restored. A restore brings back the
/// events, the version (event count) and the snapshot sidecar unchanged; appends work again from the
/// restored version.
/// </para>
/// </summary>
public interface IArchivedStreamStore
{
    /// <summary>
    /// Is there a stream for <paramref name="actorId"/> in the archive (cold) root? True when the
    /// cold half exists — it does not judge terminality and does not look at the hot root.
    /// </summary>
    ValueTask<bool> IsArchivedAsync(Guid actorId);

    /// <summary>
    /// Move the hot stream of <paramref name="actorId"/> (and its snapshot sidecar) into the archive
    /// root, atomically per id. Idempotent: an already-cold stream answers
    /// <see cref="ArchiveOutcome.AlreadyArchived"/>; neither half answers
    /// <see cref="ArchiveOutcome.NotFound"/>.
    /// <para>
    /// It ONLY moves — it does NOT judge whether the stream is terminal (that is
    /// <see cref="IActorSystem.TryArchiveAsync{T}(Guid)"/>, which asks the terminal predicate before
    /// calling this member). When a hot and a cold stream BOTH exist for the id it throws
    /// <see cref="InvalidOperationException"/> and moves nothing.
    /// </para>
    /// </summary>
    ValueTask<ArchiveOutcome> TryArchiveAsync(Guid actorId);

    /// <summary>
    /// Move the archived stream of <paramref name="actorId"/> (and its snapshot sidecar) back to the
    /// hot root. Returns <see langword="false"/> when no archived stream exists (nothing to restore);
    /// otherwise returns <see langword="true"/> with the events, version and snapshot intact.
    /// Throws <see cref="InvalidOperationException"/> when a hot stream already exists for the id
    /// (both halves present) — nothing is merged and neither half is lost.
    /// </summary>
    ValueTask<bool> TryRestoreAsync(Guid actorId);

    /// <summary>
    /// Enumerate the ids of archived streams, optionally filtered to one stream kind. A stream kind is
    /// the type name of the stream's FIRST event — the same meaning as
    /// <see cref="IEventStoreEnumerator.ListAggregateIdsAsync"/>(<c>firstEventType</c>);
    /// <paramref name="streamKind"/> null lists every archived id. Ids are returned once even when the
    /// archive root holds the same id under both naming layouts.
    /// </summary>
    ValueTask<IReadOnlyList<Guid>> ListArchivedAsync(string? streamKind = null);
}
