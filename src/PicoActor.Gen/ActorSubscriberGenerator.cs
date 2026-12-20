namespace PicoActor.Gen;

/// <summary>
/// Declare-and-subscribe for PicoActor: scans closed, non-abstract
/// IDomainEventSubscriber&lt;TEvent&gt; implementations and emits a per-assembly
/// configurator (id "pico-actor::&lt;assembly&gt;") into MediatorAutoSubscriptionRegistry.
/// The configurator registers each handler (append semantics — multiple handlers
/// per event type are supported) and one envelope bridge per distinct event type.
/// <para>
/// <b>Generation is capability-driven: nothing is emitted for a capability the assembly does not
/// use.</b> This repository's capability set is ONE item — "domain-event subscription" — and an
/// assembly either uses it or does not:
/// <list type="bullet">
/// <item>no <c>IDomainEventSubscriber&lt;T&gt;</c> implementation anywhere in the compilation ⇒
/// <c>GenerateRegistrations</c> returns before building anything and NO file is added (an
/// empty assembly gets zero generated code, not an empty configurator);</item>
/// <item>at least one ⇒ both halves are emitted, because they are two halves of the same
/// capability and neither works alone: a handler with no <c>Reg&lt;T&gt;</c> line is invisible to
/// <c>TryGetServices</c>, and a <c>Reg&lt;T&gt;</c> line with no <c>case</c> arm is never
/// reached. There is therefore no second capability to switch off, and no capability attribute:
/// a [attribute] pair would have one subclass and one behaviour.</item>
/// </list>
/// </para>
/// <para>
/// The other generator in this repository, <c>PicoActor.EventStore.Gen</c>, emits no code at all
/// (<c>AddSource</c> count 0 — it is a pure <c>DiagnosticAnalyzer</c>), and it ships inside
/// <c>analyzers/dotnet/cs</c> of <c>PicoActor.EventStore.Jsonl</c>, so a project that does not
/// reference the JSONL store never loads it. That is the same rule ("only what the assembly
/// uses") applied to a capability that is an analyzer rather than an emitter.
/// </para>
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class ActorSubscriberGenerator : IIncrementalGenerator
{
    /// <summary>
    /// A subscriber declaration that cannot be constructed (no accessible instance
    /// constructor) must fail loudly at build time — emitting `new T()` for it would
    /// surface as CS0122/CS7036 inside generated code with no hint about the cause.
    /// </summary>
    private static readonly DiagnosticDescriptor UnregistrableSubscriber = new(
        id: "PICA001",
        title: "Domain-event subscriber is not registrable",
        messageFormat: "IDomainEventSubscriber implementation '{0}' has no accessible (public or internal) instance constructor and cannot be registered; declare one or remove the implementation",
        category: "PicoActor.Gen",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true
    );

    /// <summary>
    /// A subscriber shape the generator cannot emit — generic (no closed type to
    /// instantiate) or file-local (unreachable from a generated tree) — used to be dropped
    /// silently, so declare-and-subscribe just never fired. Warning, not Error: the
    /// declaration is legal C# and a manual container.Register(...) makes it work, so
    /// failing the build would break consumers that register by hand.
    /// </summary>
    private static readonly DiagnosticDescriptor UnregisterableSubscriberShape = new(
        id: "PICA002",
        title: "Domain-event subscriber is not auto-registered",
        messageFormat: "IDomainEventSubscriber implementation '{0}' will not be auto-registered ({1}); register it manually in the container",
        category: "PicoActor.Gen",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true
    );

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var subscriberDeclarations = context
            .SyntaxProvider.CreateSyntaxProvider(
                predicate: static (node, _) =>
                    node is TypeDeclarationSyntax t && t.BaseList?.Types.Count > 0,
                transform: static (ctx, ct) => GetSubscriberInfos(ctx, ct)
            )
            .Where(static x => x.Length > 0)
            .SelectMany(static (x, _) => x);

        // Only the assembly name is needed from the compilation: projecting it to a string
        // keeps the output node cacheable. Feeding CompilationProvider straight into
        // RegisterSourceOutput would re-run generation on every edit (a Compilation
        // instance changes on every keystroke).
        var assemblyNameProvider = context.CompilationProvider.Select(
            static (compilation, _) => compilation.AssemblyName ?? "Unknown"
        );

        // The batch node marks itself modified whenever its inputs change (any edit inside
        // any file), even when the collected subscribers are byte-for-byte the same. Compare
        // the collected set structurally so an unrelated edit leaves the source output cached.
        var subscriberSummary = subscriberDeclarations
            .Collect()
            .WithComparer(SubscriberSetComparer.Instance);

        context.RegisterSourceOutput(
            assemblyNameProvider.Combine(subscriberSummary),
            static (spc, pair) => GenerateRegistrations(spc, pair.Left, pair.Right)
        );
    }

    /// <summary>
    /// One registration decision, carried through the incremental pipeline as VALUES only.
    /// It deliberately holds no Roslyn object: a symbol — and a <c>Location</c> just the same
    /// — keeps the Compilation and every SyntaxTree of the project it was read from alive for
    /// as long as a pipeline node caches it, i.e. for the whole session. The identity is
    /// therefore a string, and the diagnostic position is three plain values that are turned
    /// back into a Location only at output time.
    /// <para>
    /// One exception, and only one: normal subscribers keep the pipeline symbol-free, while
    /// the rare diagnosable shape (PICA001/PICA002) retains a source location
    /// (<see cref="DiagnosticLocation"/>) so pragma/editorconfig suppression keeps working.
    /// </para>
    /// </summary>
    private sealed class SubscriberInfo
    {
        private SubscriberInfo(
            string registrationKey,
            string eventTypeFqn,
            ImmutableArray<string> ancestorEventTypes,
            string implementationType,
            ImmutableArray<string> constructorParameterTypes,
            bool hasAccessibleConstructor,
            string? skipReason,
            string? diagnosticFilePath,
            TextSpan diagnosticSpan,
            LinePositionSpan diagnosticLineSpan,
            string? diagnosticMappedFilePath,
            LinePositionSpan diagnosticMappedLineSpan,
            Location? diagnosticLocation
        )
        {
            RegistrationKey = registrationKey;
            EventTypeFqn = eventTypeFqn;
            AncestorEventTypes = ancestorEventTypes;
            ImplementationType = implementationType;
            ConstructorParameterTypes = constructorParameterTypes;
            HasAccessibleConstructor = hasAccessibleConstructor;
            SkipReason = skipReason;
            DiagnosticFilePath = diagnosticFilePath;
            DiagnosticSpan = diagnosticSpan;
            DiagnosticLineSpan = diagnosticLineSpan;
            DiagnosticMappedFilePath = diagnosticMappedFilePath;
            DiagnosticMappedLineSpan = diagnosticMappedLineSpan;
            DiagnosticLocation = diagnosticLocation;
        }

        /// <summary>One registration: <paramref name="implementationType"/> for one event type.</summary>
        public static SubscriberInfo Registration(
            string registrationKey,
            string eventTypeFqn,
            ImmutableArray<string> ancestorEventTypes,
            string implementationType,
            ImmutableArray<string> constructorParameterTypes,
            bool hasAccessibleConstructor,
            string? diagnosticFilePath,
            TextSpan diagnosticSpan,
            LinePositionSpan diagnosticLineSpan,
            string? diagnosticMappedFilePath,
            LinePositionSpan diagnosticMappedLineSpan,
            Location? diagnosticLocation
        ) =>
            new(
                registrationKey,
                eventTypeFqn,
                ancestorEventTypes,
                implementationType,
                constructorParameterTypes,
                hasAccessibleConstructor,
                skipReason: null,
                diagnosticFilePath,
                diagnosticSpan,
                diagnosticLineSpan,
                diagnosticMappedFilePath,
                diagnosticMappedLineSpan,
                // Discussed at the property: only a shape that will actually REPORT retains
                // a source location. Dropping it here — and not merely at the call site —
                // makes "a registrable subscriber can never root a SyntaxTree through the
                // pipeline" a property of the state type itself.
                diagnosticLocation: hasAccessibleConstructor ? null : diagnosticLocation
            );

        /// <summary>A subscriber declaration the generator must skip and report (PICA002).</summary>
        public static SubscriberInfo Skipped(
            string registrationKey,
            string implementationType,
            string reason,
            string? diagnosticFilePath,
            TextSpan diagnosticSpan,
            LinePositionSpan diagnosticLineSpan,
            string? diagnosticMappedFilePath,
            LinePositionSpan diagnosticMappedLineSpan,
            Location? diagnosticLocation
        ) =>
            new(
                registrationKey,
                eventTypeFqn: string.Empty,
                ancestorEventTypes: [],
                implementationType,
                [],
                hasAccessibleConstructor: true,
                skipReason: reason,
                diagnosticFilePath,
                diagnosticSpan,
                diagnosticLineSpan,
                diagnosticMappedFilePath,
                diagnosticMappedLineSpan,
                // Always diagnosable (PICA002), so the source location is always kept.
                diagnosticLocation
            );

        /// <summary>
        /// Stable identity of one registration: assembly + fully-qualified handler +
        /// fully-qualified event type. The scan is syntax-driven, so a type whose base list
        /// is spread over several partial declarations is visited once per declaration while
        /// every visit produces the SAME key — that is what collapses the registration back
        /// to one. And because the key is the fully-qualified name (never a short name), two
        /// handlers from different namespaces stay apart.
        /// </summary>
        public string RegistrationKey { get; }

        public string EventTypeFqn { get; }

        /// <summary>
        /// Fully-qualified names of the event type's base types that are themselves domain
        /// events, NEAREST FIRST. Emitted so the generated <c>switch</c> can order its
        /// <c>case</c> arms most-specific-first: an arm matches with <c>is</c>, so with a base
        /// arm first a derived event would be delivered to the base subscribers and never to its
        /// own. Values only — the symbols are dropped inside
        /// <see cref="AncestorEventTypesOf"/>, like every other field here.
        /// </summary>
        public ImmutableArray<string> AncestorEventTypes { get; }

        public string ImplementationType { get; }
        public ImmutableArray<string> ConstructorParameterTypes { get; }

        /// <summary>Non-null → the shape cannot be emitted at all (PICA002), with the reason.</summary>
        public string? SkipReason { get; }

        /// <summary>False → the declaration cannot be instantiated by generated code (PICA001).</summary>
        public bool HasAccessibleConstructor { get; }

        /// <summary>
        /// Where the declaration was first seen, used ONLY to place diagnostics (PICA001/
        /// PICA002). Null when the symbol had no source position. It is deliberately NOT part
        /// of <see cref="HasSameShapeAs"/> / <see cref="ShapeHashCode"/>: including a
        /// line/column would make every edit above a declaration — a comment, a using, a
        /// blank line — look like a new shape and invalidate the incremental cache for the
        /// whole compilation. The trade-off is that a reported location can be slightly stale
        /// (it points at where the declaration was when the cached shape was produced) until
        /// the next real shape change; a stale line number in a build diagnostic is cheaper
        /// than losing incrementality on every keystroke.
        /// </summary>
        public string? DiagnosticFilePath { get; }

        public TextSpan DiagnosticSpan { get; }
        public LinePositionSpan DiagnosticLineSpan { get; }

        /// <summary>
        /// The MAPPED counterpart of <see cref="DiagnosticFilePath"/>: the file a
        /// <c>#line</c> directive points at (<c>#line 200 "Mapped.cs"</c>), which is what the
        /// compiler prints and what an IDE navigates to. Equal to
        /// <see cref="DiagnosticFilePath"/> when the source has no directives.
        /// </summary>
        public string? DiagnosticMappedFilePath { get; }

        /// <summary>
        /// The MAPPED counterpart of <see cref="DiagnosticLineSpan"/>: same position, but as
        /// the compiler's <c>#line</c> mapping. All three mapped/physical values are plain
        /// values (no Roslyn object carried) and they are excluded from
        /// <see cref="HasSameShapeAs"/> / <see cref="ShapeHashCode"/> for the same reason as
        /// <see cref="DiagnosticLineSpan"/>: a line shift must not invalidate the cached
        /// output.
        /// </summary>
        public LinePositionSpan DiagnosticMappedLineSpan { get; }

        /// <summary>
        /// The declaration's REAL source location, kept ONLY for shapes that report a
        /// diagnostic (PICA001: <see cref="HasAccessibleConstructor"/> is false, PICA002:
        /// <see cref="SkipReason"/> is non-null); null for every healthy subscriber.
        /// <para>
        /// This is a deliberate, bounded exception to the value-only rule above. Roslyn
        /// resolves <c>#pragma warning disable PICA00X</c> and a per-file
        /// <c>.editorconfig</c> severity THROUGH the diagnostic's SyntaxTree: a Location
        /// rebuilt from (path, span, lineSpan) is an ExternalFile location with no tree, so
        /// both silently stop working and a user who knows better cannot silence a false
        /// positive. So the shapes that are about to be reported — rare, and exactly the ones
        /// the user needs silencable — carry the location with them, while the hot path
        /// (every successfully registered subscriber) stays symbol-free.
        /// </para>
        /// <para>
        /// Not part of <see cref="HasSameShapeAs"/> / <see cref="ShapeHashCode"/>: it is
        /// derived from the position values, which are excluded for the same reason.
        /// </para>
        /// </summary>
        public Location? DiagnosticLocation { get; }

        /// <summary>
        /// Structural comparison over the fields that affect generated code — and only those.
        /// The diagnostic position is excluded on purpose (see its remarks), so a pure line
        /// shift reuses the cached output instead of regenerating it.
        /// </summary>
        public bool HasSameShapeAs(SubscriberInfo other) =>
            string.Equals(RegistrationKey, other.RegistrationKey, StringComparison.Ordinal)
            && string.Equals(EventTypeFqn, other.EventTypeFqn, StringComparison.Ordinal)
            && AncestorEventTypes.SequenceEqual(other.AncestorEventTypes, StringComparer.Ordinal)
            && string.Equals(ImplementationType, other.ImplementationType, StringComparison.Ordinal)
            && string.Equals(SkipReason, other.SkipReason, StringComparison.Ordinal)
            && HasAccessibleConstructor == other.HasAccessibleConstructor
            && ConstructorParameterTypes.SequenceEqual(
                other.ConstructorParameterTypes,
                StringComparer.Ordinal
            );

        // netstandard2.0 target: no System.HashCode — combine manually
        public int ShapeHashCode()
        {
            unchecked
            {
                var hash = 17;
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(RegistrationKey);
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(EventTypeFqn);
                hash = (hash * 31) + AncestorEventTypes.Length;
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(ImplementationType);
                hash =
                    (hash * 31)
                    + (SkipReason is null ? 0 : StringComparer.Ordinal.GetHashCode(SkipReason));
                hash = (hash * 31) + ConstructorParameterTypes.Length;
                hash = (hash * 31) + (HasAccessibleConstructor ? 1 : 0);
                return hash;
            }
        }
    }

    /// <summary>
    /// Value comparer for the collected subscriber set: Roslyn compares node outputs with
    /// this to decide whether generation must re-run. Without it a changed array instance
    /// (produced on every edit anywhere in the project) invalidates the output node.
    /// </summary>
    private sealed class SubscriberSetComparer : IEqualityComparer<ImmutableArray<SubscriberInfo>>
    {
        public static readonly SubscriberSetComparer Instance = new();

        public bool Equals(ImmutableArray<SubscriberInfo> x, ImmutableArray<SubscriberInfo> y)
        {
            if (x.Length != y.Length)
                return false;
            for (var i = 0; i < x.Length; i++)
                if (!x[i].HasSameShapeAs(y[i]))
                    return false;
            return true;
        }

        public int GetHashCode(ImmutableArray<SubscriberInfo> obj)
        {
            unchecked
            {
                var hash = obj.Length;
                foreach (var item in obj)
                    hash = (hash * 31) + item.ShapeHashCode();
                return hash;
            }
        }
    }

    private static ImmutableArray<SubscriberInfo> GetSubscriberInfos(
        GeneratorSyntaxContext ctx,
        CancellationToken ct
    )
    {
        if (ctx.Node is not TypeDeclarationSyntax typeDecl)
            return [];

        var typeSymbol = ctx.SemanticModel.GetDeclaredSymbol(typeDecl, ct) as INamedTypeSymbol;
        if (typeSymbol is null || typeSymbol.IsAbstract)
            return [];

        var accessibility = typeSymbol.DeclaredAccessibility;
        if (accessibility != Accessibility.Public && accessibility != Accessibility.Internal)
            return [];

        // Cheap probe first: most declarations in a compilation are not subscribers.
        if (!typeSymbol.AllInterfaces.Any(static i => IsDomainEventSubscriberInterface(i)))
            return [];

        var implementationType = typeSymbol.ToDisplayString(
            SymbolDisplayFormat.FullyQualifiedFormat
        );
        var assemblyName = typeSymbol.ContainingAssembly?.Name ?? string.Empty;
        var location = typeSymbol.Locations.Length > 0 ? typeSymbol.Locations[0] : null;
        var (
            diagnosticFilePath,
            diagnosticSpan,
            diagnosticLineSpan,
            diagnosticMappedFilePath,
            diagnosticMappedLineSpan
        ) = PositionOf(location);

        // The ONE Roslyn object allowed to travel through the pipeline, and only towards a
        // shape that reports a diagnostic (see SubscriberInfo.DiagnosticLocation): Roslyn
        // resolves `#pragma warning disable PICA00X` and per-file .editorconfig severities
        // through the diagnostic's SyntaxTree, so those shapes must keep a source-bound
        // location. Healthy subscribers get null and stay symbol-free.
        var diagnosticLocation = location is { IsInSource: true } ? location : null;

        // Shapes whose registration cannot be emitted. Returning [] silently — the previous
        // behavior — made declare-and-subscribe a no-op with nothing in the build log.
        var skipReason = SkipReasonFor(typeSymbol);
        if (skipReason is not null)
            return
            [
                SubscriberInfo.Skipped(
                    RegistrationKeyFor(
                        assemblyName,
                        implementationType,
                        eventTypeFqn: string.Empty
                    ),
                    implementationType,
                    skipReason,
                    diagnosticFilePath,
                    diagnosticSpan,
                    diagnosticLineSpan,
                    diagnosticMappedFilePath,
                    diagnosticMappedLineSpan,
                    diagnosticLocation
                ),
            ];

        var results = ImmutableArray.CreateBuilder<SubscriberInfo>();
        foreach (var iface in typeSymbol.AllInterfaces)
        {
            if (!IsDomainEventSubscriberInterface(iface))
                continue;

            var ctor = typeSymbol
                .InstanceConstructors.Where(c =>
                    !c.IsStatic
                    && c.DeclaredAccessibility is Accessibility.Public or Accessibility.Internal
                )
                // Greediest constructor (DI convention, mirrors PicoDI): a parameterless
                // ctor declared first must not win over the injectable one.
                .OrderByDescending(static c => c.Parameters.Length)
                .FirstOrDefault();
            var ctorParams = ctor is null
                ? []
                : ctor
                    .Parameters.Select(p =>
                        p.Type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat)
                    )
                    .ToImmutableArray();

            // A subscriber over an open type parameter cannot be registered (nothing to close
            // the bridge over) and cannot appear in a switch arm; the scan only ever sees
            // INamedTypeSymbol in practice, so this is a guard, not a filter.
            if (iface.TypeArguments[0] is not INamedTypeSymbol eventTypeSymbol)
                continue;
            var eventTypeFqn = eventTypeSymbol.ToDisplayString(
                SymbolDisplayFormat.FullyQualifiedFormat
            );
            results.Add(
                SubscriberInfo.Registration(
                    RegistrationKeyFor(assemblyName, implementationType, eventTypeFqn),
                    eventTypeFqn,
                    AncestorEventTypesOf(eventTypeSymbol),
                    implementationType,
                    ctorParams,
                    hasAccessibleConstructor: ctor is not null,
                    diagnosticFilePath,
                    diagnosticSpan,
                    diagnosticLineSpan,
                    diagnosticMappedFilePath,
                    diagnosticMappedLineSpan,
                    diagnosticLocation
                )
            );
        }

        return results.ToImmutable();
    }

    /// <summary>
    /// Identity of one registration as a plain string: assembly, fully-qualified handler and
    /// fully-qualified event type. Being strings, two visits of the same partial declaration
    /// agree, while two types that merely share a short name never do.
    /// </summary>
    private static string RegistrationKeyFor(
        string assemblyName,
        string implementationType,
        string eventTypeFqn
    ) => $"{assemblyName}::{implementationType}::{eventTypeFqn}";

    /// <summary>
    /// A declaration position reduced to plain values. The Location object is dropped on
    /// purpose: it keeps its SyntaxTree — and through it the whole Compilation — alive for as
    /// long as the pipeline caches the value.
    /// </summary>
    private static (
        string? FilePath,
        TextSpan Span,
        LinePositionSpan LineSpan,
        string? MappedFilePath,
        LinePositionSpan MappedLineSpan
    ) PositionOf(Location? location)
    {
        if (location is null || location.Kind == LocationKind.None)
            return (null, default, default, null, default);

        // Two spans, on purpose. GetLineSpan() is the physical position; GetMappedLineSpan()
        // is what the compiler prints and what an IDE navigates to, and the two differ
        // exactly when the source carries `#line` directives (`#line 200 "Mapped.cs"`) —
        // which is the normal case for a consumer that generates code ahead of this
        // generator. Rebuilding with the physical span alone would report
        // Subscriber.cs(7,19) where the compiler reports Mapped.cs(200,19).
        var lineSpan = location.GetLineSpan();
        var mappedLineSpan = location.GetMappedLineSpan();
        return (
            lineSpan.Path,
            location.SourceSpan,
            lineSpan.Span,
            mappedLineSpan.Path,
            mappedLineSpan.Span
        );
    }

    /// <summary>
    /// The event type's base types that are THEMSELVES domain events, nearest first, as
    /// fully-qualified strings.
    /// <para>
    /// Purely a value computation: the symbols are walked here and only their display strings
    /// travel on, exactly like every other field of <see cref="SubscriberInfo"/>. A symbol
    /// cached in the pipeline would root the whole Compilation for the session.
    /// </para>
    /// <para>
    /// The list exists for ORDERING, not for registration: the emitted <c>switch</c> matches
    /// with <c>is</c>, so if a base type's arm came first, a derived event would be delivered to
    /// the base type's subscribers and never to its own. Longest chain first puts the most
    /// specific subscribed type in front.
    /// </para>
    /// </summary>
    private static ImmutableArray<string> AncestorEventTypesOf(INamedTypeSymbol eventType)
    {
        var ancestors = ImmutableArray.CreateBuilder<string>(0);
        for (var baseType = eventType.BaseType; baseType is not null; baseType = baseType.BaseType)
        {
            if (!ImplementsDomainEvent(baseType))
                continue;

            ancestors.Add(baseType.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat));
        }

        return ancestors.ToImmutable();
    }

    /// <summary>
    /// Whether <paramref name="type"/> implements PicoMediator.Abs.IEvent — a subscriber can
    /// only be declared for such a type, so nothing else can appear in a switch arm.
    /// </summary>
    private static bool ImplementsDomainEvent(INamedTypeSymbol type) =>
        type.AllInterfaces.Any(static i => IsDomainEventInterface(i));

    /// <summary>
    /// Whether <paramref name="type"/> IS PicoMediator.Abs.IEvent (the marker interface
    /// itself, not an implementation of it).
    /// </summary>
    private static bool IsDomainEventInterface(INamedTypeSymbol type) =>
        !type.IsGenericType
        && type.ContainingNamespace.ToDisplayString() == "PicoMediator.Abs"
        && type.MetadataName == "IEvent";

    /// <summary>
    /// Namespace-locked scan: only PicoActor.Abs.IDomainEventSubscriber&lt;TEvent&gt; counts —
    /// a PicoMediator ISubscriber&lt;TEvent&gt; is somebody else's registration.
    /// </summary>
    private static bool IsDomainEventSubscriberInterface(INamedTypeSymbol iface) =>
        iface.IsGenericType
        && iface.ConstructedFrom.ContainingNamespace.ToDisplayString() == "PicoActor.Abs"
        && iface.ConstructedFrom.MetadataName == "IDomainEventSubscriber`1";

    /// <summary>
    /// Why this declaration cannot be turned into generated registration code, or null.
    /// Both reasons are legal C# the generator simply cannot reference from another tree.
    /// </summary>
    private static string? SkipReasonFor(INamedTypeSymbol typeSymbol)
    {
        if (typeSymbol.IsFileLocal)
            return "file-local types cannot be referenced from generated code";

        // Nested inside a generic type counts too: the generated new X(...) could only name
        // an open type, so the registration would not compile.
        for (var current = typeSymbol; current is not null; current = current.ContainingType)
        {
            if (current.IsGenericType)
                return "generic subscriber types cannot be instantiated by the generated factory";
        }

        return null;
    }

    private static void GenerateRegistrations(
        SourceProductionContext context,
        string assemblyName,
        ImmutableArray<SubscriberInfo> subscribers
    )
    {
        if (subscribers.IsDefaultOrEmpty)
            return;

        // The scan is syntax-driven: a partial type with a base list in more than one
        // declaration is visited once per declaration, and each visit produces the same
        // registration key. Without this, one handler would be registered twice for the same
        // event type. Dedupe on that VALUE key, never on a Roslyn symbol: a symbol kept in
        // the pipeline roots the Compilation it came from.
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var distinct = ImmutableArray.CreateBuilder<SubscriberInfo>(subscribers.Length);
        foreach (var s in subscribers)
        {
            if (seen.Add(s.RegistrationKey))
                distinct.Add(s);
        }

        // Unregistrable shapes (no accessible instance constructor) get a loud build-time
        // diagnostic instead of an uncompilable `new T()` factory in consumer builds.
        var registrable = ImmutableArray.CreateBuilder<SubscriberInfo>(subscribers.Length);
        foreach (var s in distinct)
        {
            if (s.SkipReason is { } reason)
            {
                context.ReportDiagnostic(
                    Diagnostic.Create(
                        UnregisterableSubscriberShape,
                        DiagnosticLocation(s),
                        s.ImplementationType,
                        reason
                    )
                );
                continue;
            }

            if (s.HasAccessibleConstructor)
            {
                registrable.Add(s);
                continue;
            }

            context.ReportDiagnostic(
                Diagnostic.Create(
                    UnregistrableSubscriber,
                    DiagnosticLocation(s),
                    s.ImplementationType
                )
            );
        }

        if (registrable.Count == 0)
            return;

        var usable = registrable.ToImmutable();

        var safeAssemblyName = SanitizeIdentifier(assemblyName);
        var className = $"PicoActorSubscriberRegistrations_{safeAssemblyName}";
        var configuratorId = $"pico-actor::{assemblyName}";

        // MOST SPECIFIC FIRST, then by name so the emitted file is stable across builds. The
        // generated switch matches with `is`, which is what keeps a derived event reaching a
        // subscriber declared for its base type — but only if the derived arm comes first. With
        // the base arm first the derived event would be swallowed by it and its own subscribers
        // would never see it. See docs/perf/dispatch-o1.md section 5 for the one case this
        // ordering deliberately narrows.
        var distinctEventTypes = usable
            .GroupBy(static s => s.EventTypeFqn, StringComparer.Ordinal)
            .Select(static g => (Fqn: g.Key, Depth: g.First().AncestorEventTypes.Length))
            .OrderByDescending(static x => x.Depth)
            .ThenBy(static x => x.Fqn, StringComparer.Ordinal)
            .ToArray();

        var sb = new StringBuilder(8192);
        sb.AppendLine("// <auto-generated/>");
        sb.AppendLine("#nullable enable");
        sb.AppendLine("using System.Runtime.CompilerServices;");
        sb.AppendLine();
        sb.AppendLine("namespace PicoActor.Generated;");
        sb.AppendLine();

        // internal, not public: [ModuleInitializer] must be reachable from the module that
        // hosts it, nothing else — no reason to widen the consumer's public surface.
        sb.AppendLine($"internal static class {className}");
        sb.AppendLine("{");
        sb.AppendLine("    [ModuleInitializer]");
        sb.AppendLine("    internal static void AutoRegister()");
        sb.AppendLine("    {");
        sb.AppendLine("        global::PicoMediator.MediatorAutoSubscriptionRegistry.Register(");
        sb.AppendLine(
            $"            \"{EscapeStringLiteral(configuratorId)}\", static container => ConfigureGeneratedHandlers(container));"
        );
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine(
            "    internal static void ConfigureGeneratedHandlers(global::PicoDI.Abs.ISvcContainer container)"
        );
        sb.AppendLine("    {");
        // One line per handler. The five-line `container.Register(SvcDescriptor.Create(
        // typeof(...), factory, lifetime))` block is spelled out ONCE, in Reg<T> below — the
        // emitted call site names the service type as its generic argument instead, which is
        // the same typeof(T) once the helper is instantiated. Nothing about the registration
        // changes: same key, same factory, same lifetime, still compile-time types only (no
        // reflection, no MakeGenericType).
        foreach (var s in usable)
        {
            sb.AppendLine(
                $"        Reg<global::PicoActor.Abs.IDomainEventSubscriber<{s.EventTypeFqn}>>(container, {EmitFactory(s)});"
            );
        }
        sb.AppendLine();
        // ONE transport subscriber per ASSEMBLY, not one per event type. That is the whole
        // change: with a subscription per event type every publish called all N of them and N-1
        // returned immediately (measured at N=32: 1.598 us of a 2.640 us publish, 60 %).
        // The dispatcher below switches on the runtime event type in generated code instead, so
        // the scan costs one `switch` rather than N interface dispatches.
        // Scoped, not Transient: the dispatcher's only state is the scope it was resolved
        // from (one readonly field, no IDisposable, no per-publish state), so one instance per
        // scope is enough and every publish through that scope REUSES it. Transient allocated a
        // fresh dispatcher per publish for no benefit. Measured on this repo's Perf.N32 harness:
        // 192 B/publish -> see docs/perf/dispatcher-scoped.md.
        sb.AppendLine(
            $"        RegScoped<global::PicoMediator.Abs.ISubscriber<global::PicoActor.Abs.DomainEventEnvelope>>(container, static scope => new global::PicoActor.Generated.EnvelopeDispatcher_{safeAssemblyName}(scope));"
        );
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine(HelperSource);
        sb.AppendLine("}");
        AppendDispatcher(sb, safeAssemblyName, distinctEventTypes, configuratorId);
        context.AddSource(
            $"PicoActorSubscriberRegistrations.{safeAssemblyName}.g.cs",
            sb.ToString()
        );
    }

    /// <summary>
    /// The Location a diagnostic is reported at. A diagnosable shape kept its real source
    /// location, which is what makes `#pragma warning disable` and a per-file .editorconfig
    /// severity apply. Nothing else is materialized into pipeline state: the fallback rebuilds
    /// an ExternalFile location from the stored values at OUTPUT time only.
    /// </summary>
    private static Location DiagnosticLocation(SubscriberInfo subscriber)
    {
        if (subscriber.DiagnosticLocation is { } sourceLocation)
            return sourceLocation;

        return subscriber.DiagnosticFilePath is null
            ? Location.None
            : Location.Create(
                subscriber.DiagnosticFilePath,
                subscriber.DiagnosticSpan,
                subscriber.DiagnosticLineSpan,
                // Four-argument overload: without the mapped file path/span the rebuilt
                // location loses `#line` mapping and reports the physical file and line.
                subscriber.DiagnosticMappedFilePath
                    ?? subscriber.DiagnosticFilePath,
                subscriber.DiagnosticMappedLineSpan
            );
    }

    /// <summary>
    /// The one place the descriptor shape is spelled out, emitted INTO the generated class so
    /// the per-handler call site is a single line. It is a private local helper: no public API
    /// is created, nothing moves into PicoActor.Abs, and it has no name to collide with a
    /// consumer's type (it lives inside <c>PicoActorSubscriberRegistrations_&lt;asm&gt;</c>).
    /// <para>
    /// <c>where T : class</c> is not decoration: <c>SvcDescriptor.Create&lt;T&gt;</c> requires
    /// it, and the factory delegate is <c>Func&lt;ISvcScope, T&gt;</c> so that a call site can
    /// pass a <c>static _ =&gt; new Handler()</c> lambda (natural type
    /// <c>Func&lt;ISvcScope, Handler&gt;</c>) without an explicit cast. The emitted service
    /// type is the container's KEY (<c>typeof(T)</c>, the closed interface), so the descriptor
    /// is registered exactly as before.
    /// </para>
    /// <para>
    /// C# 11 floor, like all generated code: no collection expressions, no <c>??=</c>.
    /// </para>
    /// </summary>
    private const string HelperSource =
        @"    private static void Reg<T>(global::PicoDI.Abs.ISvcContainer container, global::System.Func<global::PicoDI.Abs.ISvcScope, T> factory)
        where T : class
        => container.Register(global::PicoDI.Abs.SvcDescriptor.Create(typeof(T), factory, global::PicoDI.Abs.SvcLifetime.Transient));

    // The same descriptor with a Scoped lifetime, for the ONE registration whose state is just
    // the scope (see the dispatcher call site). Handlers keep Reg<T>: their lifetime is the
    // consumer's contract, not ours to change.
    private static void RegScoped<T>(global::PicoDI.Abs.ISvcContainer container, global::System.Func<global::PicoDI.Abs.ISvcScope, T> factory)
        where T : class
        => container.Register(global::PicoDI.Abs.SvcDescriptor.Create(typeof(T), factory, global::PicoDI.Abs.SvcLifetime.Scoped));";

    private static string EmitFactory(SubscriberInfo s)
    {
        if (s.ConstructorParameterTypes.IsEmpty)
            return $"static _ => new {s.ImplementationType}()";

        var args = string.Join(
            ", ",
            s.ConstructorParameterTypes.Select(p => $"({p})scope.GetService(typeof({p}))")
        );
        return $"static scope => new {s.ImplementationType}({args})";
    }

    /// <summary>
    /// The ONE dispatcher this assembly registers, emitted after the configurator class.
    /// <list type="bullet">
    /// <item><c>Handle</c> is NOT async and returns the delivery's <c>ValueTask</c> directly:
    /// an extra state machine would be an extra object on the exact path this exists to make
    /// cheap;</item>
    /// <item>one <c>case</c> per DISTINCT event type, one line each, most specific first, so the
    /// marginal cost of the file stays 1 line per event type;</item>
    /// <item>the private <c>Deliver</c> helper is spelled ONCE, so an arm is one line even with
    /// a fully-qualified event type in it;</item>
    /// <item>no case matched =&gt; <c>return default</c>: the silent no-op the per-type bridges
    /// gave for an event type this assembly declares no subscriber for. Every assembly's
    /// dispatcher sees every publish, so this is the normal miss path.</item>
    /// </list>
    /// C# 11 floor, like all generated code: no primary constructors, no collection expressions,
    /// no <c>??=</c>.
    /// </summary>
    private static void AppendDispatcher(
        StringBuilder sb,
        string safeAssemblyName,
        (string Fqn, int Depth)[] eventTypes,
        string configuratorId
    )
    {
        var className = $"EnvelopeDispatcher_{safeAssemblyName}";
        sb.AppendLine();
        sb.AppendLine("/// <summary>");
        sb.AppendLine(
            "/// ONE transport subscriber for the whole assembly: it switches on the runtime event"
        );
        sb.AppendLine(
            "/// type and delivers to that type's subscribers, so a publish no longer calls one"
        );
        sb.AppendLine("/// subscriber per event type and lets N-1 of them return immediately.");
        sb.AppendLine($"/// Emitted by PicoActor.Gen for the configurator \"{configuratorId}\".");
        sb.AppendLine("/// </summary>");
        sb.AppendLine($"internal sealed class {className}");
        sb.AppendLine(
            "    : global::PicoMediator.Abs.ISubscriber<global::PicoActor.Abs.DomainEventEnvelope>"
        );
        sb.AppendLine("{");
        sb.AppendLine("    private readonly global::PicoDI.Abs.ISvcScope _scope;");
        sb.AppendLine();
        sb.AppendLine(
            $"    public {className}(global::PicoDI.Abs.ISvcScope scope) => _scope = scope;"
        );
        sb.AppendLine();
        sb.AppendLine("    public global::System.Threading.Tasks.ValueTask Handle(");
        sb.AppendLine("        global::PicoActor.Abs.DomainEventEnvelope envelope,");
        sb.AppendLine("        global::System.Threading.CancellationToken ct)");
        sb.AppendLine("    {");
        sb.AppendLine("        switch (envelope.Event)");
        sb.AppendLine("        {");
        foreach (var eventType in eventTypes)
            sb.AppendLine(
                $"            case {eventType.Fqn} e: return Deliver(_scope, envelope, e, ct);"
            );
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        return default;");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine(
            "    private static global::System.Threading.Tasks.ValueTask Deliver<TEvent>("
        );
        sb.AppendLine("        global::PicoDI.Abs.ISvcScope scope,");
        sb.AppendLine("        global::PicoActor.Abs.DomainEventEnvelope envelope,");
        sb.AppendLine("        TEvent e,");
        sb.AppendLine("        global::System.Threading.CancellationToken ct)");
        sb.AppendLine("        where TEvent : global::PicoMediator.Abs.IEvent");
        sb.AppendLine(
            "        => global::PicoActor.Abs.EnvelopeSubscriberBridges.Deliver(scope, envelope, e, ct);"
        );
        sb.AppendLine("}");
    }

    /// <summary>
    /// An identifier usable in the generated class/file name (the assembly name, where dots
    /// and dashes are legal). Only the ASSEMBLY name goes through this now: bridge classes are
    /// no longer named after event types, so the old sanitize-then-disambiguate dance (and the
    /// FNV suffix that repaired its collisions) went with them.
    /// </summary>
    private static string SanitizeIdentifier(string value) =>
        new(
            value
                .Select(c => c == '.' ? '_' : c)
                .Where(static c => char.IsLetterOrDigit(c) || c == '_')
                .ToArray()
        );

    private static string EscapeStringLiteral(string value) =>
        value.Replace("\\", "\\\\").Replace("\"", "\\\"");
}
