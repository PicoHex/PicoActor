<p align="center"><img src="assets/picohex.svg" alt="PicoHex" width="120"></p>

# PicoActor

Framework de Actores en memoria compatible con AOT y Event Sourcing para .NET.
Ligero, sin reflexión, diseñado para sistemas de IA agente y orquestación
de flujos de trabajo. Funciona bajo NativeAOT y trimming.

[![CI](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml/badge.svg)](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml)
[![NuGet](https://img.shields.io/nuget/v/PicoActor)](https://www.nuget.org/packages/PicoActor)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh.md) | [日本語](README.ja.md) | [Español](README.es.md) | [Português](README.pt.md) | [繁體中文](README.zh-tw.md) | [한국어](README.ko.md) | [Français](README.fr.md) | [Deutsch](README.de.md) | [Русский](README.ru.md)

---

## Modelo Computacional

```
┌─────────────────────────────────────────────────┐
│                  ActorSystem                     │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐         │
│  │ Counter │  │  Agent  │  │ Session │  ...     │
│  │ (Actor) │  │ (Actor) │  │ (Actor) │         │
│  └────┬────┘  └────┬────┘  └────┬────┘         │
│       │            │            │               │
│       ▼            ▼            ▼               │
│  ┌─────────────────────────────────────────┐    │
│  │            IEventStore                   │    │
│  │   AppendAsync / LoadAsync               │    │
│  └─────────────────────────────────────────┘    │
└─────────────────────────────────────────────────┘
```

Cada Actor posee un **buzón** (`Channel<Envelope>` en memoria), una identidad
**UUID v7** y un bucle de consumo monohilo. Los comandos se entregan mediante
`Send` (dispara-y-olvida) o `AskAsync` (solicitud-respuesta).

PicoActor es **orientado a mensajes**: cada interacción es un mensaje. Los comandos (`ICommand`) son mensajes dirigidos entregados a través del buzón (1:1, respuesta opcional); los eventos de dominio (`IEvent`) son mensajes de difusión publicados a través de PicoMediator (1:N, sin respuesta). Los eventos también son mensajes — el patrón de colaboración entre agregados es un único bucle: evento → suscriptor → comando traducido → buzón. No existe otra forma de interactuar con un actor.

Los Actores con Event Sourcing siguen **Persistir-luego-Mutar**:
`OnMessageAsync → RaiseEvent → Persistir en IEventStore → Mutar estado`.
El estado solo cambia tras una persistencia exitosa — el estado en memoria
siempre es consistente con el flujo de eventos.

---

## ¿Por qué PicoActor?

| Preocupación | Opciones existentes | PicoActor |
|---------|:----------------:|:--------------:|
| AOT / Trimming | ❌ Akka.NET, Proto.Actor, Orleans requieren reflexión | ✅ Soporte completo NativeAOT |
| Event Sourcing | ❌ Proto.Actor, Orleans sin ES integrado | ✅ Persistir-luego-Mutar, rollback automático |
| Dependencias | ❌ Akka.NET (8+ paquetes), Orleans (10+ paquetes) | ✅ 1 paquete — PicoActor (incluye PicoActor.Abs y las abstracciones PicoDI/PicoLog/PicoMediator); añada PicoMediator para suscriptores y PicoDI para el contenedor |
| Integración DI | ❌ Acoplado a Microsoft.Extensions.DI | ✅ PicoDI nativo, resolución sin reflexión |
| netstandard2.0 | ⚠️ Soporte parcial en Akka.NET / Proto.Actor | ❌ Solo net11.0 (el runtime de PicoMediator requiere net11.0+) |
| Curva de aprendizaje | ❌ Pronunciada — árboles de supervisión, clustering, remoting | ✅ Mínima — Actor + Event + Mailbox |

---

## Inicio Rápido

```bash
dotnet add package PicoActor
dotnet add package PicoActor.EventStore.InMemory   # el almacén es un paquete aparte (v2026.9)
```

```csharp
using PicoActor;
using PicoActor.Abs;
using PicoActor.EventStore.InMemory;

// 1. Configuración
var store = new InMemoryEventStore();
var system = new ActorSystem(new ActorSystemOptions { EventStore = store });

// 2. Registrar fábricas de Actores
system.Register<Counter>(
    createFactory: cmd => cmd switch
    {
        CreateCounter c => new Counter(c),
        _ => throw new InvalidOperationException()
    },
    rebuildFactory: () => new Counter()
);

// 3. Crear, enviar mensajes, detener, reconstruir
var counter = await system.CreateAsync<Counter>(new CreateCounter(42));
system.Send(counter.Id, new Increment(5));
var value = await system.AskAsync<int>(counter.Id, new GetValue());
await system.StopAsync(counter.Id);
var rebuilt = await system.GetAsync<Counter>(counter.Id);
```

---

## Detalles del Módulo

### PicoActor.Abs — Abstracciones Centrales

Target `net11.0` (el runtime de PicoMediator y el código bridge generado requieren net11.0+).

| Tipo | Rol |
|------|------|
| `IActor` | Interfaz base — proporciona `Id` (UUID v7) |
| `IActorSystem` | Contrato de runtime — Register, CreateAsync, FindAggregateIds, GetAsync, Send, AskAsync, StopAsync, RequestStop, StopAllAsync, ExecuteSaga, ResumeInterruptedSagasAsync |
| `ICommand` | Interfaz marcadora para comandos |
| `IEvent` | Interfaz marcadora para un **hecho ocurrido** — el único tipo que acepta un flujo de eventos (`IEvent : INotification`) |
| `INotification` | Todo lo difundible que **no** está prometido como un hecho — progreso, diagnóstico, el envelope de transporte |
| `IMessage` | Marcador raíz de PicoMediator: `ICommand` e `INotification` derivan ambos de él |
| `IEventSourcedActor` | Interfaz opcional — Version, ReplayEvents, CommitEvents |
| `IEventStore` | Contrato de persistencia — AppendAsync (concurrencia optimista), LoadAsync, PeekFirstAsync |
| `Actor` | Clase base abstracta — buzón, bucle de consumo, SignalReady, StopAsync |
| `EventSourcedActor` | Base ES — RaiseEvent, Mutate, pipeline Persistir-luego-Mutar |
| `SagaActor` | Coordinador ES de vida finita — eventos terminales del framework (SagaCompleted/SagaFailed), auto-stop, recuperación por lotes explícita vía ResumeInterruptedSagasAsync |
| `IDomainEventSubscriber<TEvent>` | Contrato de suscriptor — envelope tipado + `ICommandSender`; auto-registrado por PicoActor.Gen (declare-and-subscribe) |
| `DomainEventEnvelope` / `DomainEventEnvelope<TEvent>` | Envelope de contexto — `ActorId`, `Version`, `Event` (transporte / entrega tipada) |
| `ICommandSender` | Puerto estrecho para handlers — Send, AskAsync, ExecuteSaga |
| `Envelope` | Interno — envuelve ICommand con TaskCompletionSource opcional |
| `ActorOutputEvent` | Notificación saliente — Type, Data, TurnId opcionales |
| `ConcurrencyException` | Lanzada por IEventStore en desajuste de versión |

### PicoActor — Runtime

Target `net11.0`, compatible con AOT.

| Tipo | Rol |
|------|------|
| `ActorSystem` | `IActorSystem` por defecto — registro ConcurrentDictionary, fábricas, enrutamiento |
| `InMemoryEventStore` | Movido a **`PicoActor.EventStore.InMemory`** (v2026.9) — almacén en memoria: bloqueo por flujo, concurrencia optimista (basado en ConcurrentDictionary); regístrelo con `AddPicoActorInMemoryStore()` |
| `ActorConfig` | POCO de configuración — vinculable desde PicoCfg |
| `ActorSystemOptions` | Opciones — EventStore obligatorio, Logger opcional, DomainEventPublisher opcional; consumido por el constructor de `ActorSystem` |
| `MediatorDomainEventPublisher` | `IDomainEventPublisher` predeterminado — publica `DomainEventEnvelope` por evento con aislamiento por evento |
| `PicoActorDiExtensions` | Método de extensión `AddPicoActor()` para PicoDI |

### Actor (No-ES)

Hereda de `Actor` para actores operacionales puramente en memoria.

```csharp
public sealed class EchoActor : Actor
{
    protected override ValueTask<object?> OnMessageAsync(ICommand command)
        => new ValueTask<object?>(command);
}
```

### Actor con Event Sourcing

Hereda de `EventSourcedActor`. Sobrescribe `OnMessageAsync` para llamar a
`RaiseEvent`, y `Mutate` para aplicar cambios de estado.

```csharp
public sealed class Counter : EventSourcedActor
{
    private int _value;

    public Counter(CreateCounter cmd) : base(cmd) { }
    public Counter() { }

    protected override ValueTask<object?> OnMessageAsync(ICommand command)
    {
        switch (command)
        {
            case Increment i:
                RaiseEvent(new CounterIncremented(i.Delta));
                break;
            case GetValue:
                return new ValueTask<object?>(_value);
        }
        return default;
    }

    protected override void Mutate(IEvent @event)
    {
        switch (@event)
        {
            case CounterIncremented e: _value += e.Delta; break;
        }
    }
}
```

### Pipeline Persistir-luego-Mutar

```
OnMessageAsync → RaiseEvent (solo registro, sin cambio de estado)
              → AppendAsync (persistir en IEventStore)
              → Mutate (aplicar eventos al estado en memoria)
              → Responder al llamante (solo tras éxito)
```

Si `AppendAsync` falla, los eventos no confirmados se descartan y `Version`
se revierte. El Actor **no se envenena** — el siguiente mensaje se procesa
correctamente.
`Mutate` debe ser una función pura que nunca lance; si lo hace, el lote ya es duradero y el actor se **detiene** (se elimina del registro) en lugar de continuar con estado no confiable.

### Snapshot Acceleration (opt-in) (Aceleración por instantáneas, opcional)

En flujos largos, reproducir todos los eventos en cada reconstrucción es el costo de recuperación.
Una instantánea (snapshot) es una carga opaca que el actor guarda cada N eventos persistidos, de modo que
una reconstrucción la restaura y solo reproduce la cola. Una instantánea por sí misma no trunca nada:
se conserva como máximo una instantánea por agregado, y una instantánea ausente, corrupta o fuera de rango
recurre a una reproducción completa. Solo en un almacén que declara la capacidad opcional
`ICompactedEventStore` la aplicación puede llamar a `TryCompactAsync` para archivar el prefijo
cubierto por la instantánea en segmentos inmutables (ver «Compactación de streams» abajo);
sin esa capacidad el flujo de eventos nunca se trunca.

```csharp
public sealed class Counter : EventSourcedActor
{
    private int _value;

    // Payload = the state this actor needs to restore (encoding is your choice:
    // PicoActor has no serializer dependency). Return null to opt out.
    protected override byte[]? TakeSnapshot() => BitConverter.GetBytes(_value);

    // MUST be overridden whenever TakeSnapshot is: the framework restores the
    // payload and then replays only the events after `version`.
    protected override void RestoreSnapshot(ulong version, ReadOnlySpan<byte> payload) =>
        _value = BitConverter.ToInt32(payload);
}

var system = new ActorSystem(new ActorSystemOptions
{
    EventStore = store,               // must implement IEventStoreSnapshot
    SnapshotEveryNEvents = 1_000,     // default null = disabled
});
```

- Disparador: cada N eventos **persistidos** (contados por evento, no por flush).
- Formato de cable: `IEventStoreSnapshot.SaveSnapshotAsync(id, new ActorSnapshot(version, payload))`;
  `version` es igual al número de eventos que cubre la carga (`version == event count`).
- Los fallos nunca afectan a un comando: un `TakeSnapshot` que lanza, un store que falla, o
  un `RestoreSnapshot` que lanza se reportan mediante `OnSnapshotFailed` /
  un log de advertencia, y la recuperación recurre a reproducir el flujo completo.
- `IsReplaying` es `protected`: sobrescribe la publicación del read model guiada por `Mutate`
  con `if (IsReplaying) return;` para evitar trabajo O(n) por evento reproducido
  (de lo contrario una reconstrucción es O(n²)).
- Etiqueta de esquema: sobrescribe `SnapshotSchema` (por defecto `null`) con una cadena de
  versión como `"CounterState/v1"` e **incrémentala siempre que cambie la disposición de la
  carga o su significado**. Cambiarla invalida una vez todas las instantáneas guardadas —una
  reproducción completa— y la velocidad normal vuelve cuando el agregado persiste otros
  `SnapshotEveryNEvents` eventos. Mantenla como constante de tipo: un valor por instancia que
  difiera entre el actor que escribe y el que reconstruye degrada en silencio cada
  recuperación a una reproducción completa.
- Con una etiqueta no nula el framework envuelve la carga en un sobre y compara las etiquetas
  al restaurar; una discrepancia (o una carga sin sobre cuando el actor declara etiqueta)
  descarta la instantánea y reproduce el flujo completo. Solo `null` desactiva la protección —
  `""` es una etiqueta real. Una etiqueta de más de 255 bytes UTF-8 no escribe ninguna
  instantánea (se reporta mediante `OnSnapshotFailed`).
  El store debe seguir tratando la carga como **bytes opacos**: no la analice ni asuma que es
  exactamente la salida de `TakeSnapshot()`.

```
[PAS1][1-byte UTF-8 schema length][UTF-8 schema][your payload]
```

### Event Log Reader (IEventLogReader) (Lector del registro de eventos)

El código de negocio se escribe contra `IActorSystem` y recibe actores; ningún miembro de la
superficie de negocio devuelve una colección de eventos. `IEventStore` es la SPI de persistencia
del **autor del store**: persistir los eventos anexados y devolverlos, con `LoadAsync` conservado
como lectura de reserva del runtime. Las herramientas y proyecciones leen mediante
`IEventLogReader` — `GetVersionAsync`, `OpenAsync`, `PeekFirstAsync` — y `OpenAsync` devuelve un
cursor solo hacia adelante:

```csharp
await using var cursor = await reader.OpenAsync(id, fromVersion);  // 1-based, inclusive
ulong end = cursor.End;                    // stream length observed by this open
while (await cursor.MoveNextAsync())
{
    var version = cursor.CurrentVersion;   // strictly ascending
    var @event = cursor.Current;
}
```

- Una sola observación: `End` es la longitud del flujo tomada en `OpenAsync` y no cambia durante
  la vida del cursor, así que la guarda de rollback y la longitud de la cola provienen de una
  única apertura, y el cursor nunca entrega más de `End`.
- La detección de capacidad es una sola regla — `eventStore is IEventLogReader`. Un store que
  implementa el lector permite que una reconstrucción acelerada por instantánea lea solo la cola
  posterior a la instantánea (un store de ficheros puede clasificar la cabeza y deserializar solo
  la cola); un store que no lo implementa sigue funcionando mediante `LoadAsync`, que lee y
  deserializa el flujo completo.
- `InMemoryEventStore` implementa `IEventLogReader`; para cualquier otro store es opcional y
  puramente aditivo.

### JSONL Event Store (opt-in) (Almacén de eventos JSONL, opcional)

`PicoActor` ejecuta actores; no incluye ningún almacén. Dos paquetes lo aportan:
`PicoActor.EventStore.InMemory` (el valor por defecto en memoria, registrado con
`AddPicoActorInMemoryStore()`) y `PicoActor.EventStore.Jsonl` (duradero, el que describe esta
sección).

`PicoActor.EventStore.Jsonl` mantiene un archivo JSONL de solo agregación por agregado
(`<root>/<aggregateId>.jsonl`, un objeto JSON por línea), con las instantáneas como sidecars
atómicos en el directorio hermano `<root>-snapshots`. Implementa `IEventStore`,
`IEventLogReader`, `IEventStoreSnapshot`, `IEventStoreEnumerator`, `IArchivedStreamStore` y `ICompactedEventStore`, es seguro para AOT
(generación de código fuente de PicoJetson) y es de **un solo proceso**: dos instancias del
almacén sobre un mismo directorio no comparten puertas, así que los escritores concurrentes
fallan de forma explícita en lugar de romper un flujo.

```bash
dotnet add package PicoActor.EventStore.Jsonl
```

```csharp
using PicoActor.EventStore.Jsonl;

// Registration lives on the event BASE, in YOUR assembly: one [PicoDerivedType] per concrete
// event. [PicoSerializable] on the derived type is NOT enough — the generator ignores type
// parameters, so a bare derived type leaves TEventBase without a serializer and the FIRST
// append throws.
[PicoDerivedType(typeof(CounterCreated), "counter-created")]
[PicoDerivedType(typeof(CounterIncremented), "counter-incremented")]
public abstract record CounterEvent : IEvent;

public sealed record CounterCreated(int Initial) : CounterEvent;

public sealed record CounterIncremented(int Delta) : CounterEvent;

var store = new JsonlEventStore<CounterEvent>(
    "/var/lib/myapp/streams",
    new JsonlEventStoreOptions { FlushToDisk = true }
);
var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
```

- **Un registro olvidado se descubre en la compilación, no en el primer append**: el paquete
  incluye el analizador `PICOSTORE001`, que señala todo evento de dominio que ningún
  `[PicoDerivedType]` enumera (un proyecto que solo usa el almacén en memoria no paga por él).
- **Cola rota frente a corrupción.** La última línea sin terminar — la única forma que deja un
  fallo del proceso — se ignora, nunca se cuenta y nunca lanza; el siguiente append la trunca.
  Una línea **terminada** que no se puede deserializar es corrupción y lanza (la última incluida),
  y el almacén no la repara, porque reparar es adivinar. Ese es el coste documentado de dejar
  `FlushToDisk` en su valor por defecto `false`: los bytes llegan al sistema operativo (otro
  lector ve el evento de inmediato) pero no al disco, así que un corte de corriente puede dejar
  una línea basura terminada. Ponga `FlushToDisk = true` para hacer fsync en cada append.
- **Cursor y reconstrucción solo de la cola.** `GetVersionAsync`, el `End` del cursor y su
  posicionamiento en bytes salen de un único recorrido barato (líneas completas, no vacías y
  terminadas — sin validar JSON, sin deserializador), así que una reconstrucción acelerada por
  instantánea abre en `snapshot.Version + 1` y deserializa solo la cola (`N − v` eventos). El
  ahorro es de deserialización y asignación, no de E/S de disco: la cabeza se sigue leyendo una vez
  como bytes. No hace falta ninguna sonda de "salto" del serializador — un flujo genérico solo
  contiene eventos, así que una línea ilegible es corrupción, no un registro ajeno.
- `MaxAggregateLocks` (por defecto `1024`) acota la tabla de puertas por agregado; una entrada
  desalojada solo cuesta un recorrido extra en el siguiente append de ese agregado, nunca
  corrección. `Logger` es independiente del `ILoggerFactory` de DI: pase el mismo logger de forma
  explícita para ver los avisos del almacén en su log.
- Fuera de esta versión: escritores multiproceso (archivar y compactar son capacidades opcionales; retención/borrado es política de la aplicación — ver «Streams archivados» y «Compactación de streams»), líneas ajenas
  (no eventos), cifrado/compresión. Los eventos del framework **no necesitan un segundo códec**: las
  ataduras los enrutan a serializadores generados en el paquete del store (ver «Framework events (event
  type bindings)» más abajo).

- **La compactación de streams es opcional (`ICompactedEventStore`).** `JsonlEventStore` también
  implementa esa capacidad: el prefijo cubierto por una instantánea se corta en segmentos inmutables
  `<root>-segments/<actorId>/seg-00000001.jsonl` listados por el JSON atómico
  `<root>-segments/<actorId>/manifest.json`, mientras el stream caliente comienza con
  `#!PASTREAM/1 base=<n> kind=<kind>` y sigue numerando ABSOLUTO. Los segmentos nunca se reescriben;
  la retención (`TryDeleteSegmentAsync`) solo borra el segmento completo más antiguo. Las versiones
  anteriores a 2026.19.0 no pueden leer un stream compactado (falla ruidosa). Ver «Compactación de streams».
#### Stream naming (`FileNameFormat`)

`JsonlEventStoreOptions.FileNameFormat` elige cómo se **nombra el archivo** de un stream; el formato
de línea es idéntico en ambos modos, así que solo cambian los nombres y un directorio existente sigue
siendo legible.

| Valor | Archivo del stream | Qué aporta |
|---|---|---|
| `IdOnly` (predeterminado) | `<id:D>.jsonl` | el diseño histórico, reproducido byte a byte — sin migración y sin cambios para un directorio existente |
| `TypePrefix` | `<type>-<id:D>.jsonl` | el tipo viaja en el nombre, así que `ListAggregateIdsAsync` resuelve los id solo con los nombres de archivo: **cero aperturas de archivo** por enumeración |

`{type}` es `events[0].GetType().Name` — el tipo concreto del **primer evento persistido** del stream
(un tipo genérico conserva su aridad con acento grave) — y queda **fijado al crear el stream**: un
lote posterior cuyo primer evento sea de otro tipo sigue añadiendo al nombre con el que nació.

- **Migrar a `TypePrefix`.** PicoAgent ya nombra sus streams `{type}-{id}.jsonl`, así que apuntar este
  store a ese directorio con `FileNameFormat = TypePrefix` **no necesita ningún renombrado**: el
  directorio se lee tal cual y los snapshots se conservan igual (están indexados por el id del
  agregado, `<id:D>.snap`, nunca por el nombre del stream). La dirección inversa no se ofrece: el
  prefijo forma parte del nombre, un store `IdOnly` no puede deducirlo y tendría que renombrar cada
  archivo.
- **Un directorio mixto se diagnostica, nunca se fusiona.** Las entradas válidas solo bajo el *otro*
  diseño se cuentan (`ForeignFormatFiles`, por **nombre** y de forma monótona: es la puerta de la guarda
  de duplicados de `IdOnly`) y se reportan como **un** Warning por escaneo (la detección es simétrica:
  `<id>.jsonl` bajo `TypePrefix` y `<type>-<id>.jsonl` bajo `IdOnly` cuentan ambos como «otro formato»).
  El diagnóstico de directorio completo cuenta **historias**, no nombres: un directorio con **cero**
  historias del formato configurado y **algunas** no vacías del otro lanza `InvalidOperationException`
  nombrando ambos recuentos, ambos formatos y las salidas — desde la enumeración, la construcción y el
  lazy pass por igual — en lugar de reportar un sistema vacío; en cambio, un directorio de restos de
  longitud cero (un append fallido deja uno) es un almacén **vacío** y permanece en silencio. Un stream
  de *otro tipo de evento* no es una mezcla: es el caso normal y no cuesta ni contador ni línea de log.
  Un append para un id que ya tiene un stream no vacío en el otro diseño — o dos prefijos distintos — se
  rechaza antes de escribir un solo byte.
- **Coste.** `TypePrefix` paga un recorrido de nombres de archivo al construir (para aprender el mapa
  id → tipo), uno por cada fallo de resolución, y un `stat` por append para la guarda de duplicados.
  `IdOnly` no paga **nada** al construir ni al añadir a un stream que ya tiene; su único recorrido de
  directorio es perezoso, en la primera observación de un stream que no tiene, y nunca más. Un lote vacío
  no escribe ni crea nada en ningún modo, pero resuelve su ruta **igual que un append que escribe** y sí
  valida `expectedVersion`.
- **La caché de fallos solo sirve a la RUTA DE LECTURA.** Un fallo de `TypePrefix` se recuerda — un
  conjunto acotado de 4.096 id, vaciado en vez de ampliado al superarlo — y se comparte en
  **single-flight**: una ráfaga de **sondeos concurrentes de UN mismo id** ausente comparte un solo
  recorrido, y las **repeticiones de ese id** son gratis; un id ausente **distinto** paga un recorrido
  propio. Un **append nunca confía en esa memoria**: resolver ahí «ningún stream» crearía un segundo
  nombre junto a un stream que un escritor externo creó después de construir el mapa, así que un append
  **reescanea** cuando falla y, si tiene éxito, descarta solo **su propia** entrada — nunca en bloque, y
  sin tomar la puerta del escaneo. El precio se declara: una *lectura* puede responder «vacío» para un
  stream que apareció al lado hasta el siguiente recorrido — y un host que nunca vuelve a recorrer ve la
  respuesta obsoleta hasta que una **nueva instancia** relee el directorio.
  `NegativeCacheInvalidations` cuenta las entradas que un append invalidó de verdad (idénticamente `0`
  bajo `IdOnly`, que nunca recuerda un fallo).
- **Un mapa obsoleto lo corrige el SIGUIENTE escaneo.** Un prefijo rival que llega después de construir
  el mapa no lo encuentra una lectura (un acierto del mapa no paga recorrido) ni tampoco un append: la
  tienda no añade un recorrido de directorio a la ruta de append para cerrar esa ventana, porque
  devolvería exactamente lo que aporta el mapa, en la única ruta que paga en cada append. El siguiente
  recorrido de clasificación — una enumeración, o el fallo de un id desconocido — registra el conflicto y,
  desde entonces, todo append para ese id se rechaza y nombra ambos archivos.
- **Una raíz rota o un nombre ocupado se nombran, no se absorben.** Una raíz que existe como **archivo**
  lanza `IOException` (allí no se puede enumerar, abrir ni crear nada); un NOMBRE de stream ocupado por un
  **directorio** lanza `InvalidOperationException` nombrando el obstáculo — en la ruta de lectura y en la
  de append, en ambos formatos — en lugar de «agregado vacío» o una violación de compartición desnuda. Un
  lazy pass fallido (mala configuración, raíz ilegible, raíz que es un archivo) queda **latcheado**: la
  misma excepción se relanza en cada observación posterior y el directorio no se reescanea nunca, así que
  la única recuperación es una **instancia nueva** una vez arreglado el directorio.

#### Framework events (event type bindings) (eventos del framework: enlaces de tipo)

`SagaCompleted`/`SagaFailed` son `sealed`, derivan de `IEvent` y no de tu `TEventBase`, así que un
stream de saga contiene un tipo que tu serializador nunca vio. `JsonlEventStoreOptions.EventTypeBindings`
enruta los eventos del framework al mismo store: el framework pre-registra
`SagaCompleted → PicoActorSagaCompleted` y `SagaFailed → PicoActorSagaFailed` (`TryAdd`, por lo que tu propio
`Add<T>(tag)` gana; `FrameworkDefaultCount` es cuántos valores por defecto se aplicaron de verdad, `0…2`, y
`RegisteredCount` es el total).

- **`Add<T>(tag)` solo enruta, no genera nada.** El tag es el `$type` de la línea y lo que el lado de lectura
  olfatea (primer miembro, sin distinguir mayúsculas, con vuelta incondicional a `TEventBase`), pero el tipo
  sigue necesitando un serializador generado. `[GenerateSerializer(typeof(T))]` sobre un **positional record**
  no funciona (la tubería de atributos de PicoSerDe no ve un constructor primario: `CS7036`/`CS8852`); la
  forma que sí funciona es un **punto de llamada cerrado**: las llamadas literales de
  `FrameworkEventSerializers.Generate()`. Un tipo enlazado sin punto de generación se rechaza en el **primer
  append** (`InvalidOperationException`, con el remedio en el mensaje).
- **Los lotes mixtos son una sola escritura:** `TEventBase` y los eventos enlazados comparten lote — un
  búfer, una escritura, un flush.
- **Nombres.** Los dos tags del framework son los que los corpus de producción ya llevan, y son formato de
  cable permanente (sin alias). Un stream se nombra, como siempre, con el nombre corto CLR de su primer
  evento; con `TypePrefix`, un nombre fuera de todo prefijo de **tipo** registrado
  (`unknown-<id>.jsonl`, categorización propia de un host) es **alcanzable por id**, invisible a la enumeración por tipo, nunca cuenta en `ForeignFormatFiles` y nunca
  dispara el throw de todo el directorio. Un prefijo no contiene `-`; nombres cortos iguales comparten
  prefijo.
- **`SagaCompleted.Result` es `object?` — y se persiste.** El writer generado reparte según el tipo
  **en ejecución**: lo que un store persistente conserva es lo que el valor era. `null` se convierte en
  `{"Result":null}` y se relee como `null`; una `string` o un `bool` hace ida y vuelta tal cual; un
  **entero se relee como `long`** (escribe `7`, relee `7L` — un solo tipo de número JSON, 64 bits, así que
  todas las clases de entero se encuentran ahí; ese ensanchamiento es comportamiento documentado, no un
  fallo). Un tipo en ejecución para el que la cadena any-value **no tiene forma JSON** — un simple
  `new object()`, por ejemplo — se rechaza **antes de que se escriba un byte**: el lote terminal lanza
  `FormatException` («has no JSON form in the any-value chain; write it with a concrete member type or a
  custom converter») y no deja ni archivo ni versión. `MarkComplete(result)` con un resultado `null`,
  `string`, `bool` o entero, por tanto, se persiste y se reproduce; para algo más rico, pon la estructura
  en un evento de negocio de tu propia base y mantén `Result` en esas formas.
- **Reglas de registro.** Las ataduras viven en la instancia de opciones —
  `options.EventTypeBindings.Add<T>(tag)` **antes** de construir el store: el constructor **congela y copia**
  la tabla, así que un `Add` posterior lanza en vez de ignorarse en silencio. Un tipo tiene exactamente un tag
  y un tag nombra exactamente un tipo (la misma pareja otra vez es un no-op **antes de la congelación**; un
  tag no está vacío y no lleva comilla, barra invertida ni carácter de control). Una base que ya cubre los
  eventos del framework (`IEvent` mismo) se rechaza al construir — serían a la vez eventos ordinarios y
  vinculados — y también un tipo vinculado asignable a `TEventBase`. `with` copia la **referencia**: el clon y
  el original comparten una sola tabla, incluido el estado de congelación, así que un `Add` sobre el clon lanza
  y nombra el *otro* store — construye `new JsonlEventStoreOptions()` para una tabla independiente.
- **El tag de un vínculo debe diferir de todo discriminador `[PicoDerivedType]` de `TEventBase`.** Un tag
  tiene un solo dueño, y la ruta de lectura pregunta **primero a los vínculos**: una colisión leería las
  líneas que la propia base escribió como el tipo vinculado, perdiendo ese tipo de evento y sus miembros.
  Por eso el constructor ya lanza `InvalidOperationException` (el mensaje nombra el tag) y rechaza antes de
  congelar — no hay sustitución silenciosa posible. (El único agujero restante: un evento derivado cuyo
  reader *reconoce* el tag y luego lanza — su propia validación, no una entrada que falte —, que la sonda
  del constructor no puede distinguir de un tag desconocido.)

### Idle Passivation (opt-in) (Pasivación por inactividad, opcional)

Los actores permanecen en memoria hasta que se detienen. Para cargas de trabajo con muchos
agregados de larga vida, un presupuesto de inactividad reclama el estado materializado
de los actores que se pueden reconstruir:

```csharp
var system = new ActorSystem(new ActorSystemOptions
{
    EventStore = store,
    IdleTimeout = TimeSpan.FromMinutes(5),        // default null = disabled
    IdleSweepInterval = TimeSpan.FromSeconds(30), // default: half the budget, min 1s
});
```

- Los candidatos son **solo actores con event sourcing reconstruibles**: un
  `EventSourcedActor` cuyo tipo concreto se registró **con una fábrica de
  reconstrucción**. Los actores no-ES nunca se tocan (su estado no se puede reconstruir).
- Un candidato debe estar inicializado, no estar procesando un comando, tener el buzón vacío
  y haber estado inactivo durante todo el presupuesto. La parada viaja por el
  buzón como un centinela del framework, así que aterriza en un límite de mensaje; la solicitud
  de parada se verifica por propiedad, de modo que una solicitud obsoleta no puede eliminar una instancia
  más nueva del mismo id.
- `SagaActor` está exento (`CanBePassivated => false`): esperar una respuesta
  externa parece inactividad, y reclamarlo perdería esa respuesta.
- La reactivación es explícita: `GetAsync<T>(id)` reproduce el flujo (o restaura
  la instantánea y reproduce la cola). Hasta entonces `Send`/`AskAsync` se comportan
  exactamente como con cualquier id no registrado (`KeyNotFoundException`): `AskAsync` no tiene
  parámetro de tipo, así que no puede elegir una fábrica de reconstrucción.
- Observabilidad: `SweepIdleActorsAsync()`, `PassivatedCount`, `ReactivatedCount`,
  y una línea de log por reconstrucción con el número de eventos reproducidos.

### Eventos terminales (EventSourcedActor)

El estado terminal de `SagaActor` viene de eventos del framework; un
`EventSourcedActor` normal puede declarar el suyo: implementar `ITerminalEvent` en
el tipo de evento que termina el stream, o sobrescribir `IsTerminalEvent(IEvent)`
para una regla condicional (p. ej. solo un resultado *final* termina la sesión). No
declarar nada deja el actor exactamente como antes.

```csharp
public sealed record ChatTurnEnded(string Reason) : IEvent, ITerminalEvent;

// o condicional:
protected override bool IsTerminalEvent(IEvent e) => e is SessionOutcome o && o.IsFinal;
```

Una vez aplicado el evento terminal (en vivo o en el replay):

- **el evento terminal es el ÚLTIMO evento de su stream** — `RaiseEvent` después
  (incluso en el mismo lote) lanza; los comandos que llegan después se rechazan
  (`AskAsync` falla con `InvalidOperationException("Actor {id} already terminated.")`,
  un `Send` se descarta);
- el actor **se detiene solo** y sale del registro;
- **`GetAsync` nunca lo resucita** — un rebuild de un stream terminal responde
  `null` (decide el último evento, incluso si un snapshot restauró más allá de él);
- un flush terminal no escribe snapshot;
- `IsTerminal` de la instancia es true (restaurado por el replay — el stream es el hecho).

Como decide el último evento, un sweep puede leer "el último evento es terminal" como
"este stream es terminal" — sin tabla por tipo ni índice: enumerar ids
(`IEventStoreEnumerator`) + leer el último evento (`IEventLogTailReader.ReadTailAsync(id, 1)`).

Para juzgar ese último evento, pregunta al predicado del framework — la misma regla que
usa el rebuild, sin materializar el actor ni hacer E/S del stream:

```csharp
var tail = await tailReader.ReadTailAsync(streamId, 1);
var terminal = system.IsTerminalEvent<SessionActor>(tail!.Events[^1]);
// o: system.IsTerminalEvent(typeof(SessionActor), lastEvent)
```

Cubre tanto el marcador estático (`ITerminalEvent`) como un override condicional del
actor. El tipo de actor debe estar registrado con una fábrica de reconstrucción (la
misma que usa `GetAsync`); el predicado es puro, así que la respuesta es igual en vivo
y en replay.

### Streams archivados (IArchivedStreamStore)

Un almacén **puede** declarar la capacidad opcional de archivado — se descubre como cualquier
otro puerto opcional (`store is IArchivedStreamStore`); `IEventStore` no cambia y
`InMemoryEventStore` no la declara. Archivar mueve un stream terminado (y su instantánea
auxiliar) a una raíz fría; no es retención ni borrado — la compactación es la capacidad separada `ICompactedEventStore`.

```csharp
// la puerta del framework: solo un stream TERMINAL puede archivarse
var outcome = await system.TryArchiveAsync<SessionActor>(id);
// ArchiveOutcome: Archived | AlreadyArchived | NotFound | NotTerminal
// o: system.TryArchiveAsync(typeof(SessionActor), id)

await archivedStore.IsArchivedAsync(id);      // true si está en la raíz fría
await archivedStore.TryRestoreAsync(id);      // frío -> caliente, false si no existe
await archivedStore.ListArchivedAsync();      // todos los id archivados
await archivedStore.ListArchivedAsync(nameof(SessionStarted)); // filtrar por tipo del primer evento
```

- **Solo se mueven streams terminales.** `IActorSystem.TryArchiveAsync<T>` lee el último evento
  (`IEventLogTailReader`) y pregunta a `IsTerminalEvent` (la misma regla que el rebuild: marcador
  estático `ITerminalEvent` u override condicional) — un stream no terminal responde `NotTerminal`
  y se queda caliente. Un almacén sin la capacidad o sin el lector de cola lanza
  `InvalidOperationException`.
- **El contrato de `IEventStore` no cambia.** Un stream archivado no tiene archivo caliente, así que
  `LoadAsync` responde vacío — pregunte primero `IsArchivedAsync` para distinguir «archivado» de
  «ausente». `AppendAsync` sobre un stream archivado lanza `InvalidOperationException` hasta
  restaurarlo.
- **`GetAsync` nunca resucita un stream archivado** — responde `null`, el mismo rechazo que recibe
  un stream ya terminal.
- **Restore no pierde nada:** `TryRestoreAsync` devuelve eventos, versión e instantánea a la raíz
  caliente. Las mitades caliente y fría de un id nunca se fusionan: tanto archivar como restaurar
  rechazan con `InvalidOperationException` y no mueven ninguna.
- **La raíz fría por defecto del almacén JSONL es `<root>-archive`** (instantáneas en
  `<root>-archive-snapshots`; se sobrescribe con `JsonlEventStoreOptions.ArchiveRoot`). Ese es el
  diseño que el sidecar de PicoAgent ya usa (`data/event-store-archive`), así que una raíz fría
  existente se toma tal cual: no se reescribe ningún archivo, se conserva el nombre del stream
  (y el diseño de `FileNameFormat`), y restore lo devuelve igual.


### Compactación de streams (ICompactedEventStore)

Un almacén **puede** declarar la capacidad opcional de compactación — se descubre como cualquier
otro puerto opcional (`store is ICompactedEventStore`); `IEventStore` y `IActorSystem` no cambian y
`InMemoryEventStore` no la declara. Un almacén que la declara también debe implementar
`IEventStoreSnapshot`: una instantánea durable en `atVersion` es la precondición del corte, y el corte
nunca reescribe ni borra la instantánea. La compactación es **solo un mecanismo**: cuándo cortar,
qué streams pueden compactarse (típicamente streams tipo índice sin consumidores de proyección aguas
abajo) y la política de retención son política de la aplicación.

```csharp
var store = new JsonlEventStore<CounterEvent>(root);   // implements ICompactedEventStore + IEventStoreSnapshot
if (store is ICompactedEventStore compacted)
{
    var snapshot = await store.LoadSnapshotAsync(id);   // the version to cut AT
    if (snapshot is not null)
    {
        var outcome = await compacted.TryCompactAsync(id, snapshot.Version);
        // CompactOutcome: Compacted | AlreadyCompacted | NotFound | NoSnapshot |
        //                 SnapshotMismatch | VersionOutOfRange
    }

    var slice = await compacted.LoadSliceAsync(id);          // (BaseVersion, hot events, EndVersion)
    var full = await compacted.LoadFullHistoryAsync(id);     // versions 1..End across segments + hot slice
    var segments = await compacted.ListSegmentsAsync(id);    // retained StreamSegment list
    var archived = await compacted.ReadSegmentAsync(id, 1);  // one immutable segment's events
    await compacted.TryDeleteSegmentAsync(id, 1);            // retention: oldest segment only
}
```

| miembro | qué hace |
|---|---|
| `GetBaseVersionAsync(id)` | `BaseVersion` del stream caliente (0 = nunca compactado / legado / ausente) |
| `LoadSliceAsync(id)` | una observación consistente `(BaseVersion, EndVersion, Events)` del corte caliente |
| `LoadFullHistoryAsync(id)` | puerta de escape: versiones 1..End fusionadas de segmentos retenidos + corte caliente; un hueco de retención lanza `InvalidOperationException` |
| `TryCompactAsync(id, atVersion)` | corta `(BaseVersion, atVersion]` en un segmento inmutable nuevo y avanza la base |
| `ListSegmentsAsync(id)` / `ReadSegmentAsync(id, ordinal)` | lista de `StreamSegment` retenidos / eventos verificados de un segmento |
| `TryDeleteSegmentAsync(id, ordinal)` | retención: borrar UN segmento completo, solo el más antiguo |

- **Versiones absolutas + BaseVersion.** Tras un corte el stream caliente tiene versiones
  `BaseVersion+1..End`. `GetVersionAsync`, `IEventCursor.End`/`CurrentVersion`,
  `EventLogTail.End`/`EventLogRange.End` y `AppendAsync` hablan en versiones ABSOLUTAS. `LoadAsync`,
  `IEventLogReader`, `IEventLogTailReader` y el lector de offsets sirven SOLO el corte caliente:
  un `fromVersion` en/por debajo de la base salta el prefijo archivado, y una petición de
  tail/rango dentro del archivo responde vacía (nunca un error). La lectura entre segmentos va por
  `LoadFullHistoryAsync` o `ReadSegmentAsync`.
- **Los segmentos son inmutables y contiguos.** Un corte = un segmento que cubre
  `(FromVersion, ToVersion]` (inferior excluido, superior incluido); segmentos retenidos consecutivos
  cumplen `S[n].ToVersion == S[n+1].FromVersion`, y un segmento contiene exactamente
  `ToVersion - FromVersion` eventos como bytes crudos del stream caliente (nunca recodificados).
  La retención solo borra el segmento completo MÁS ANTIGUO; el manifiesto se actualiza atómicamente
  ANTES de borrar el archivo.
- **Orden seguro ante caídas.** instantánea durable → segmento temp+fsync+rename → manifiesto
  temp+fsync+rename → stream caliente temp+fsync+rename. Una caída deja un segmento huérfano invisible
  (adoptado por el siguiente corte de la misma versión si su cabecera coincide) o un manifiesto que va
  por delante de la cabecera caliente (las lecturas confían en la cabecera; el siguiente corte
  autorrepara el stream caliente). Nada se pierde ni se renumera.
- **La instantánea es parte de la verdad; la puerta de escape nunca es silenciosa.** La instantánea
  sigue siendo legible y un corte nunca la toca. Una instantánea ausente, rechazada o anterior a la
  base recurre a `LoadFullHistoryAsync` (segmentos retenidos + corte caliente); si la retención borró
  el prefijo necesario para llegar a la versión 1, `GetAsync` lanza `InvalidOperationException` —
  nunca `null` ni un estado parcial. Conserva una instantánea que cubra cualquier prefijo que borres.
- **Diseño JSONL y compatibilidad.** `JsonlEventStore` implementa `ICompactedEventStore`; su raíz de
  segmentos es por defecto `<root>-segments` (se sobrescribe con
  `JsonlEventStoreOptions.SegmentRoot`; nunca dentro de `ArchiveRoot`), con
  `<actorId>/manifest.json` y `<actorId>/seg-00000001.jsonl`. El primer corte añade la cabecera
  `#!PASTREAM/1 base=<n> kind=<kind>` al principio del stream caliente (escrita atómicamente con el
  truncado), así los streams viejos quedan idénticos byte a byte con base 0. **Las versiones anteriores
  a 2026.19.0 no pueden leer un stream compactado** (falla ruidosa); actualiza antes de compactar, o
  degrada solo tras restaurar una copia sin compactar. Archivar un stream compactado mueve solo el
  stream caliente y su instantánea; el directorio de segmentos permanece en su sitio.
### SagaActor (Coordinador de vida finita)

`SagaActor extends EventSourcedActor`: para operaciones entre agregados con un ciclo de vida finito. A diferencia de un EventSourcedActor normal cuyo buzón funciona para siempre, un SagaActor **se detiene automáticamente** después de que el framework persista su evento terminal.

El estado terminal lo **genera el framework**: `MarkComplete(result)` añade un evento `SagaCompleted(result)` al mismo lote que tus eventos de negocio (append atómico: la finalización y la persistencia no pueden divergir); una excepción de negocio no capturada añade `SagaFailed(reason)` (`"ExceptionType: message"`, truncado a 512 caracteres) y propaga `SagaExecutionException(Id, Reason)` al llamador. Las subclases nunca lanzan ni manejan estos eventos: `Mutate` solo ve eventos de negocio.

```csharp
public sealed class OrderSaga : SagaActor
{
    private int _step;
    private Guid _orderId;

    public OrderSaga() { }  // Parameterless — commands via mailbox

    protected override async ValueTask<object?> OnMessageAsync(ICommand command)
    {
        if (command is PlaceOrder cmd)
        {
            var orderId = cmd.OrderId;   // local — state changes only via Mutate
            if (_step < 1) RaiseEvent(new OrderPlaced(orderId));
            if (_step < 2) RaiseEvent(new PaymentReserved(orderId));
            MarkComplete(orderId);  // framework appends SagaCompleted(orderId) atomically
            return orderId;
        }
        return null;
    }

    protected override void Mutate(IEvent @event)
    {
        switch (@event)
        {
            case OrderPlaced e: _step = 1; _orderId = e.OrderId; break;
            case PaymentReserved: _step = 2; break;
            // SagaCompleted/SagaFailed are filtered by the framework — never here
        }
    }

    protected override async ValueTask ResumeAsync()
    {
        // Re-evaluate after crash recovery. Idempotent — _step guards skip
        // completed steps; may AskAsync external aggregates or no-op to wait.
        await OnMessageAsync(new PlaceOrder(_orderId));
    }
}
```

**Ciclo de vida:**

```
CreateAsync(cmd) → mailbox processes cmd → MarkComplete(result)
→ framework appends SagaCompleted(result) in the same flush batch (atomic)
→ ProcessAsync returns → auto-stop (fire-and-forget) → removed from registry
```

Fallo de negocio: si `OnMessageAsync`/`ResumeAsync` lanza una excepción, el framework descarta los eventos de negocio no confirmados, añade `SagaFailed(reason)`, se detiene automáticamente y devuelve el fallo `SagaExecutionException(Id, Reason)` al llamador de Ask. Los fallos de infraestructura (almacén caído) **no** son terminales: los eventos se revierten y la saga permanece en Running.
Si el propio `SagaFailed` no se puede persistir (almacén aún caído), no se produce estado terminal y la excepción **original** se propaga al llamador.

**Recuperación tras fallo:** `GetAsync` repite los eventos → el framework restaura `Completed`/`Failed` desde `SagaCompleted`/`SagaFailed` (las sagas terminales permanecen muertas: `GetAsync` devuelve null). A las sagas sin evento terminal se les llama `ResumeAsync()` y, si eso alcanza el estado terminal, el framework persiste `SagaCompleted` en el mismo lote. La recuperación es una extracción explícita, no magia en segundo plano.

**Recuperación explícita por lotes:**

```csharp
var results = await system.ResumeInterruptedSagasAsync<OrderSaga>(
    nameof(OrderPlaced));

foreach (var r in results)   // SagaResumeResult(Id, Status, Reason?)
{
    // SagaResumeStatus.Completed | Failed (Reason) | Running
}
```

`ResumeInterruptedSagasAsync<TSaga>(firstEventType, match?)` enumera las sagas por nombre del tipo del primer evento, restaura cada una mediante `GetAsync` con single-flight y devuelve la clasificación posterior: `Completed` / `Failed` (con la razón recuperada por el framework) / `Running` (aún esperando entrada externa). Las sagas ya terminales nunca resucitan; las vivas se clasifican in situ. Es idempotente y seguro de reintentar (single-flight por id); un fallo del almacén falla rápido para que el llamador reintente todo el lote.

**Patrón process manager:**

la misma clase base cubre los process managers: los eventos externos se traducen a comandos mediante un manejador de eventos a nivel de aplicación (por ejemplo, un suscriptor de PicoMediator), que los envía al buzón de la saga. Los eventos nunca entran directamente en los actores; la saga solo ve comandos.

**API de conveniencia:**

```csharp
var execution = await system.ExecuteSaga<OrderSaga, Guid>(new PlaceOrder(orderId));
// SagaExecution<Guid>(Id, Result) — saga auto-stops, no StopAsync needed
```

`ExecuteSaga<TSaga, TResult>(command)` hace `CreateAsync` + `AskAsync` en una sola llamada. Devuelve `SagaExecution<TResult>(Id, Result)`; ante fallo de negocio lanza `SagaExecutionException(SagaId, Reason)`, así el llamador siempre obtiene el id de la saga.

### Mensajería: Ask vs Send

| Patrón | Método | Semántica |
|---------|--------|-----------|
| Solicitud-Respuesta | `AskAsync<TResult>(id, command)` | Retorna resultado tras procesar el mensaje |
| Dispara-y-Olvida | `Send(id, command)` | Sin respuesta; los fallos se enrutan a UnhandledErrorHandler (stderr sin logger); lanza si el actor no existe o la mailbox está cerrada (carrera de parada) |

### OutputChannel

Los Actores transmiten mensajes `ActorOutputEvent` a suscriptores externos:

```csharp
counter.OutputWriter = channel.Writer;
// Dentro de OnMessageAsync:
WriteOutput("Incremented", data: "Delta=5");
```

### Spawn

Los Actores crean Actores hijos mediante la referencia `System`:

```csharp
protected override async ValueTask<object?> OnMessageAsync(ICommand command)
{
    if (command is SpawnChild s)
    {
        var child = await System!.CreateAsync<Worker>(s.Cmd);
        return child.Id;
    }
    return default;
}
```

---

## Integración de Módulos

### PicoDI

```csharp
var container = new SvcContainer();
container.AddPicoActor();               // Registra IActorSystem — ningún almacén
container.AddPicoActorInMemoryStore();  // PicoActor.EventStore.InMemory: el valor por defecto en memoria

// Almacén de eventos personalizado
var store = new InMemoryEventStore();
container.AddPicoActor(store);

// Desde PicoCfg
var cfg = CfgBind.Bind<ActorConfig>(configuration, "Actor");
container.AddPicoActor(cfg);
```

`IActorSystem` se registra como **Singleton**. Si `ILoggerFactory` está
registrado, se inyecta automáticamente un logger.

`AddPicoActor()` ya no registra ningún almacén, y no falla al registrarse: la **resolución** de
`IActorSystem` lanza `InvalidOperationException` nombrando `AddPicoActorInMemoryStore()` (así el
orden de registro sigue siendo libre y un `AddPicoActor(store)` explícito sigue ganando).

### IEventStore Personalizado

```csharp
public sealed class PostgresEventStore : IEventStore
{
    public ValueTask<ulong> AppendAsync(Guid actorId, ulong expectedVersion,
        IReadOnlyList<IEvent> events) { /* INSERT con control de concurrencia */ }

    public ValueTask<IReadOnlyList<IEvent>> LoadAsync(Guid actorId)
    { /* SELECT ordenado por versión */ }

    public ValueTask<IEvent?> PeekFirstAsync(Guid actorId)
    { /* SELECT del primer evento (enumeración de recuperación) */ }
}
```

### Salida de eventos (PicoMediator)

`IEvent : INotification` — los eventos de dominio son notificaciones de primera clase para PicoMediator. Después de persist+mutate, el framework los publica como **envelopes de contexto** mediante el hook `IDomainEventPublisher`; el replay (recuperación) no vuelve a publicar.

**Taxonomía de mensajes (de PicoMediator):** todo mensaje deriva de `IMessage`. `ICommand` es una intención y puede responder; `INotification` es una difusión que **no** está prometida como un hecho; `IEvent` es una notificación que **sí** es un hecho, y por tanto el único tipo que `IEventStore` acepta. El envelope de transporte (`DomainEventEnvelope`) es deliberadamente una `INotification` y nunca un `IEvent` — se puede difundir, pero nunca añadir al log. Decide en ese orden: responde algo → `ICommand`; un hecho que puedes almacenar o reproducir → `IEvent`; si no, difunde → `INotification`.

`MediatorDomainEventPublisher` es el adaptador listo para usar: envuelve cada evento en un `DomainEventEnvelope(actorId, version, event)` y lo publica mediante `Publish<DomainEventEnvelope>` (genérico en tiempo de compilación, seguro para AOT) con aislamiento por evento — un suscriptor que falla no bloquea los eventos posteriores.

### Suscripción a eventos de dominio (declare-and-subscribe)

Los handlers de eventos son clases simples que implementan `IDomainEventSubscriber<TEvent>` — PicoActor.Gen (integrado en PicoActor.Abs) los escanea y auto-registra; cero cableado manual. El handler recibe un envelope tipado con el contexto del agregado fuente (`ActorId`, `Version`) más un puerto estrecho `ICommandSender`:

Los handlers pueden declararse como class o record. Una implementación sin constructor de instancia accesible (public/internal) falla en la compilación con **PICA001** en lugar de generar código de registro roto.

```csharp
public sealed class OrderPaidHandler : IDomainEventSubscriber<OrderPaid>
{
    public ValueTask Handle(DomainEventEnvelope<OrderPaid> envelope, ICommandSender sender, CancellationToken ct)
    {
        sender.Send(envelope.Event.OrderId, new ShipOrder(envelope.Event.OrderId));
        return default;
    }
}
```

// Cableado: AddPicoMediator registra IMediator; AddPicoActor() lo detecta en la
// fábrica de ActorSystem y cablea la salida de eventos (perezoso — compatible con Scoped).
var container = new SvcContainer();
container.AddPicoMediator();  // declare-and-subscribe: suscriptores registrados automáticamente
container.AddPicoActor();     // cablea automáticamente MediatorDomainEventPublisher
container.Build();
await using var scope = container.CreateScope();
var system = (IActorSystem)scope.GetService(typeof(IActorSystem));

// Cableado explícito para publishers personalizados: AddPicoActor(IPublisher)
// (la instancia debe estar disponible antes de Build()).
```

> **Paquetes requeridos:** además de `PicoActor` (incluye `PicoActor.Abs` y las abstracciones `PicoDI.Abs`/`PicoLog.Abs`/`PicoMediator.Abs`/`PicoMediator`) hace falta un paquete de almacén: `PicoActor.EventStore.InMemory` en memoria (registrado con `AddPicoActorInMemoryStore()`) o `PicoActor.EventStore.Jsonl` para persistencia (incluye PicoJetson). Para declarar manejadores `IDomainEventSubscriber<TEvent>` no hace falta ningún paquete extra: `PicoMediator` ya es una dependencia de `PicoActor` (el configurador generado se registra en `MediatorAutoSubscriptionRegistry` desde un `[ModuleInitializer]`, y registra cada manejador con `Reg<T>`). Añada `PicoDI` + `PicoMediator.DI` solo cuando use el contenedor (`SvcContainer`, `AddPicoMediator`).

**El mínimo de framework de destino es `net11.0`, y lo imponen las dependencias, no nosotros.** `PicoMediator.Abs`, `PicoDI` y `PicoLog.Abs` solo publican `net11.0` desde **`2026.11.3`**, y `PicoJetson` desde **`2026.18.0`**. Un proyecto que siga apuntando a `net10.0` falla en `restore` con **`NU1202`** — los paquetes no tienen ningún asset para esa plataforma, así que esto no es algo que un `<NoWarn>` pueda tapar.

**Si ve `CS0436` mencionando `EventDispatcher_*`:** eso es `PicoMediator.Gen` emitiendo un dispatcher por ensamblado; una biblioteca que declara `InternalsVisibleTo` sobre su proyecto de pruebas y comparte un tipo de evento entre ambos provoca una colisión de nombres. Está corregido en **`PicoMediator 2026.11.5`** (el nombre del tipo ahora lleva el sufijo del ensamblado), así que actualice y luego **elimine la supresión** — un `NoWarn` que se mantenga después del arreglo oculta la señal de que el generador está desactualizado. Juzgue la pertenencia por el **prefijo del nombre de tipo** en la advertencia, no por el código de advertencia: solo `EventDispatcher_*` pertenece a ese generador.

> **Desarrollo local (ProjectReference):** los analyzers no se propagan a través de cadenas `ProjectReference` — los consumidores por proyecto deben añadir una referencia directa a `PicoActor.Gen` (`<ProjectReference Include="..\src\PicoActor.Gen\PicoActor.Gen.csproj" OutputItemType="Analyzer" />`, espejo de `tests/PicoActor.Tests`). Los consumidores NuGet reciben el generador automáticamente vía los props `buildTransitive` de `PicoActor.Abs` — sin referencia adicional.

Los eventos fluyen como envelopes a través de PicoMediator después de persist+mutate; el replay nunca publica. Los fallos de handler nunca afectan al actor (aislamiento por handler). Los bucles de traducción (evento → comando → evento) son intencionales; mantén los handlers idempotentes y acotados.

> **Cablear a mano un bridge de suscriptores significa llamar al punto de entrada del paquete.** El
> bridge de envelope que restringe `DomainEventEnvelope` a `IDomainEventSubscriber<TEvent>` es
> **internal** para `PicoActor.Abs`: deliberadamente no forma parte de la superficie pública, porque
> una sola implementación genérica sirve a todos los tipos de evento. Por eso, el código que registra
> los suscriptores por su cuenta en lugar de apoyarse en los registros generados debe llamar a
> `EnvelopeSubscriberBridges.RegisterSubscriberBridge<TEvent>(container)`, y no a
> `new EnvelopeSubscriberBridge<TEvent>(...)` (que no compila fuera del paquete).
> **El código generado no llama a esto.** Registra un dispatcher de transporte por ensamblado (`EnvelopeDispatcher_<asm>`), que hace switch sobre el tipo de evento y llama a `EnvelopeSubscriberBridges.Deliver`. `RegisterSubscriberBridge<TEvent>` es la vía manual: te da un bridge por **tipo de evento distinto** (no por handler — un tipo con cinco handlers sigue teniendo un único bridge) y es public solo para que un registro escrito a mano tenga una vía de entrada soportada.

> **Solo se genera lo que el ensamblado usa.** Un ensamblado sin ninguna implementación de `IDomainEventSubscriber<T>` **no recibe ningún archivo generado en absoluto** — no un configurador vacío. El conjunto de capacidades aquí es de un solo elemento (suscripción a eventos de dominio), y sus dos mitades — la línea `Reg<T>` por manejador y la rama `switch` del despacho — se emiten juntas o no se emite ninguna, porque ninguna funciona sola: un manejador sin `Reg<T>` es invisible para `TryGetServices`, y un `Reg<T>` sin rama nunca se alcanza. Por la misma razón no hay selector de capacidades basado en atributos (tendría una sola subclase). `PicoActor.EventStore.Gen` es la otra mitad de la regla: no emite código (analyzer puro) y se distribuye dentro de `PicoActor.EventStore.Jsonl`, por lo que un proyecto que no referencia ese almacén JSONL nunca lo carga.

> **Cambio incompatible:** los suscriptores directos `ISubscriber<TEvent>` (PicoMediator) ya no reciben eventos de dominio de PicoActor. Migra a `IDomainEventSubscriber<TEvent>`; el `ActorId`/`Version` del envelope sustituye a cualquier id de agregado incrustado manualmente. Los publishers personalizados (`AddPicoActor(IPublisher)`) ahora reciben instancias de `DomainEventEnvelope` en lugar de eventos crudos — adapta las implementaciones de `Publish<TEvent>` en consecuencia (solo cambió la forma del payload observado; la pipeline del actor no se ve afectada). `IEventStoreEnumerator.ListAggregateIds(string)` pasó a `ListAggregateIdsAsync(string)` (asíncrono) — los enumeradores personalizados deben actualizar la firma.

Notas:
- `Register<T>` debe llamarse una sola vez por tipo de actor: una segunda llamada lanza una excepción en lugar de reemplazar silenciosamente la primera fábrica.
- `Register<T>` rechaza los tipos que el runtime no puede servir: implementaciones que no derivan de `Actor`, e implementaciones de `IEventSourcedActor` que no derivan de `EventSourcedActor` (la persistencia solo se cablea para las bases concretas).
- `StopAsync`/`RequestStop` eliminan primero el actor del registro y luego drenan los mensajes ya presentes en su mailbox (parada ordenada); los mensajes enviados después fallan con `KeyNotFoundException` (o `InvalidOperationException` si la mailbox ya estaba cerrada — ventana de carrera de parada).
- **La traducción evento→comando es responsabilidad del suscriptor (capa de negocio)** — PicoActor solo publica; los comandos entran a los actores exclusivamente vía mailbox.
- La publicación ocurre **después de persist+mutate** — un fallo de publicación no corrompe el estado del actor (los eventos ya son duraderos).
- La recuperación es silenciosa: el replay no vuelve a publicar.
- Los eventos del framework (`SagaCompleted`/`SagaFailed`) se pueden suscribir tipadamente como cualquier otro evento (Abs apunta a net11.0).
- **Cableado automático seguro desde cualquier scope**: desde PicoDI 2026.8.1 (E1), las fábricas de singletons usan el scope raíz interno del contenedor — el IMediator auto-cableado vive hasta la liberación del contenedor.
- **Nunca uses `AskAsync` sobre el agregado que publica desde su propia ruta de publicación** — el buzón fuente está ocupado haciendo flush del evento, la petición se auto-bloquearía. Consulta proyecciones de lectura (actores separados); `Send` al agregado fuente es seguro (dispara-y-olvida).

---

## Filosofía de Diseño (克制 / 专注 / 优雅 / 高效)

| Principio | En la práctica |
|-----------|------------|
| **克制 (Restraint / Moderación)** | Sin consenso distribuido, sin árboles de supervisión — solo Actores y Eventos. |
| **专注 (Focus / Enfoque)** | Monohilo por Actor. Un mensaje a la vez. |
| **优雅 (Elegance / Elegancia)** | Persistir-luego-Mutar: el estado cambia solo tras la persistencia. Rollback automático. |
| **高效 (Efficiency / Eficiencia)** | Compatible con AOT, cero reflexión, abstracciones `net11.0`. |

---

## Casos de Uso

- **Sistemas de IA agente** — cada agente IA es un Actor con estado de conversación
- **Orquestación de flujos de trabajo** — Actores modelan procesos de negocio de larga duración
- **Estado de servidor de juegos** — Actores con Event Sourcing para estado de jugador/juego
- **Estado de dispositivos IoT** — Actores en memoria con snapshotting periódico

---

## Paquetes

| Paquete | Target | Descripción |
|---------|--------|-------------|
| [PicoActor.Abs](https://www.nuget.org/packages/PicoActor.Abs) | `net11.0` | Abstracciones centrales: `IActor`, `IActorSystem`, `ICommand`, `IEvent`, `IEventStore`, `Actor`, `EventSourcedActor`, `SagaActor` — más tipos de suscripción (`IDomainEventSubscriber<TEvent>`, `DomainEventEnvelope`, `ICommandSender`) y el analizador integrado `PicoActor.Gen` (declare-and-subscribe) |
| [PicoActor](https://www.nuget.org/packages/PicoActor) | `net11.0` | Runtime: `ActorSystem`, `MediatorDomainEventPublisher` (flujo de salida de eventos por envelope), integración PicoDI (`AddPicoActor` cablea automáticamente IMediator + ICommandSender) |
| [PicoActor.EventStore.InMemory](https://www.nuget.org/packages/PicoActor.EventStore.InMemory) | `net11.0` | El almacén en memoria (`InMemoryEventStore`, separado de `PicoActor` en v2026.9) + `AddPicoActorInMemoryStore()` |
| [PicoActor.EventStore.Jsonl](https://www.nuget.org/packages/PicoActor.EventStore.Jsonl) | `net11.0` | Almacén de eventos JSONL duradero: solo agregación, concurrencia optimista, reconstrucción solo de la cola vía `IEventLogReader`, sidecars de instantánea atómicos, seguro para AOT (PicoJetson) — más el analizador `PICOSTORE001` de registro |

---

## Comparación

| Funcionalidad | PicoActor | Akka.NET | Proto.Actor | Orleans |
|---------|:---:|:--:|:--:|:--:|
| Solo en memoria | ✅ | ✅ | ✅ | ❌ |
| AOT / Trimming | ✅ | ❌ | ❌ | ❌ |
| Event Sourcing | ✅ | ✅ | ❌ | ❌ |
| Abstracciones netstandard2.0 | ❌ | ✅ | ✅ | ❌ |
| Integración PicoDI | ✅ | ❌ | ❌ | ❌ |
| Persistir-luego-Mutar | ✅ | ❌ | ❌ | ❌ |
| Distribuido / Clustering | ❌ | ✅ | ✅ | ✅ |
| Monohilo por Actor | ✅ | ✅ | ✅ | ❌ |
| Paquetes | 1 (+2 optional) | 8+ | 3+ | 10+ |

---

## Licencia

MIT — ver [LICENSE](LICENSE).
