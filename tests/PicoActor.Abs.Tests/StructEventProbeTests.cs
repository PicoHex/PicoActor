using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace PicoActor.Abs.Tests;

// A struct domain event is legal IDomainEvent (nothing constrains it to reference types), so a
// consumer may declare one and subscribe to it. The generic bridge must accept it exactly as
// the old per-type bridge did — otherwise the refactor narrows a public capability silently.
public sealed class StructEventProbeTests
{
    private const string StructEventSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System;
        using System.Threading;
        using System.Threading.Tasks;

        public readonly record struct StockAdjusted(int Delta) : IDomainEvent;

        public sealed class StockAdjustedHandler : IDomainEventSubscriber<StockAdjusted>
        {
            public ValueTask Handle(DomainEventEnvelope<StockAdjusted> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task StructEventSubscriber_GeneratesCompilableRegistrations()
    {
        // The generator's output is compiled into a compilation that references the REAL
        // PicoActor.Abs, so `EnvelopeSubscriberBridge<StockAdjusted>` is bound for real.
        var errors = FixCGeneratorHarness.CompileWithGenerator(
            "App",
            StructEventSource,
            LanguageVersion.Preview
        );

        await Assert
            .That(string.Join(Environment.NewLine, errors.Select(static e => e.ToString())))
            .IsEmpty();
    }
}
