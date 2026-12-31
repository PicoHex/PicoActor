<p align="center"><img src="assets/picohex.svg" alt="PicoHex" width="120"></p>

# PicoActor

Framework Actor en mémoire compatible AOT avec Event Sourcing pour .NET.
Léger, zéro réflexion, conçu pour les systèmes d'IA agent et l'orchestration
de workflows. Fonctionne sous NativeAOT et trimming.

[![CI](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml/badge.svg)](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml)
[![NuGet](https://img.shields.io/nuget/v/PicoActor)](https://www.nuget.org/packages/PicoActor)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh.md) | [日本語](README.ja.md) | [Español](README.es.md) | [Português](README.pt.md) | [繁體中文](README.zh-tw.md) | [한국어](README.ko.md) | [Français](README.fr.md) | [Deutsch](README.de.md) | [Русский](README.ru.md)

---

## Modèle Computationnel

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

Chaque Acteur possède une **boîte aux lettres** (`Channel<Envelope>` en mémoire),
une identité **UUID v7** et une boucle de consommation mono-thread. Les commandes
sont délivrées via `Send` (fire-and-forget) ou `AskAsync` (requête-réponse).

PicoActor est **piloté par les messages** : chaque interaction est un message. Les commandes (`ICommand`) sont des messages ciblés délivrés via la boîte aux lettres (1:1, réponse optionnelle) ; les événements de domaine (`IEvent`) sont des messages diffusés publiés via PicoMediator (1:N, sans réponse). Les événements sont aussi des messages — le schéma de collaboration entre agrégats est une boucle unique : événement → abonné → commande traduite → boîte aux lettres. Il n'existe aucun autre moyen d'interagir avec un acteur.

Les Acteurs Event Sourcing suivent **Persist-then-Mutate** (Persister-puis-Muter) :
`OnMessageAsync → RaiseEvent → Persister dans IEventStore → Mutate état`.
L'état n'est modifié qu'après une persistance réussie — l'état en mémoire est
toujours cohérent avec le flux d'événements.

---

## Pourquoi PicoActor

| Préoccupation | Options existantes | PicoActor |
|---------|:----------------:|:--------------:|
| AOT / Trimming | ❌ Akka.NET, Proto.Actor, Orleans nécessitent la réflexion | ✅ Support complet NativeAOT |
| Event Sourcing | ❌ Proto.Actor, Orleans sans ES intégré | ✅ Persist-then-Mutate, rollback automatique |
| Taille des dépendances | ❌ Akka.NET (8+ packages), Orleans (10+ packages) | ✅ 1 package — PicoActor (embarque PicoActor.Abs et les abstractions PicoDI/PicoLog/PicoMediator) ; ajoutez PicoMediator pour les abonnés et PicoDI pour le conteneur |
| Intégration DI | ❌ Couplé à Microsoft.Extensions.DI | ✅ PicoDI natif, résolution sans réflexion |
| netstandard2.0 | ⚠️ Support partiel dans Akka.NET / Proto.Actor | ❌ net11.0 uniquement (le runtime PicoMediator exige net11.0+) |
| Courbe d'apprentissage | ❌ Raide — arbres de supervision, clustering, remoting | ✅ Minimale — Actor + Event + Mailbox |

---

## Démarrage Rapide

```bash
dotnet add package PicoActor
dotnet add package PicoActor.EventStore.InMemory   # le stockage est un package à part (v2026.9)
```

```csharp
using PicoActor;
using PicoActor.Abs;
using PicoActor.EventStore.InMemory;

// 1. Configuration
var store = new InMemoryEventStore();
var system = new ActorSystem(new ActorSystemOptions { EventStore = store });

// 2. Enregistrer les fabriques d'Acteurs
system.Register<Counter>(
    createFactory: cmd => cmd switch
    {
        CreateCounter c => new Counter(c),
        _ => throw new InvalidOperationException()
    },
    rebuildFactory: () => new Counter()
);

// 3. Créer, envoyer des messages, arrêter, reconstruire
var counter = await system.CreateAsync<Counter>(new CreateCounter(42));
system.Send(counter.Id, new Increment(5));
var value = await system.AskAsync<int>(counter.Id, new GetValue());
await system.StopAsync(counter.Id);
var rebuilt = await system.GetAsync<Counter>(counter.Id);
```

---

## Détails du Module

### PicoActor.Abs — Abstractions Fondamentales

Cible `net11.0` (le runtime PicoMediator et le code bridge généré exigent net11.0+).

| Type | Rôle |
|------|------|
| `IActor` | Interface de base — fournit `Id` (UUID v7) |
| `IActorSystem` | Contrat d'exécution — Register, CreateAsync, FindAggregateIds, GetAsync, Send, AskAsync, StopAsync, RequestStop, StopAllAsync, ExecuteSaga, ResumeInterruptedSagasAsync |
| `ICommand` | Interface marqueur pour les commandes |
| `IEvent` | Interface marqueur pour un **fait survenu** — le seul type qu'accepte un flux d'événements (`IEvent : INotification`) |
| `INotification` | Tout ce qui est diffusable sans être promis comme un fait — progression, diagnostic, l'enveloppe de transport |
| `IMessage` | Marqueur racine de PicoMediator : `ICommand` et `INotification` en dérivent tous deux |
| `IEventSourcedActor` | Interface optionnelle — Version, ReplayEvents, CommitEvents |
| `IEventStore` | Contrat de persistance — AppendAsync (concurrence optimiste), LoadAsync, PeekFirstAsync |
| `Actor` | Classe de base abstraite — boîte aux lettres, boucle de consommation, SignalReady, StopAsync |
| `EventSourcedActor` | Base ES — RaiseEvent, Mutate, pipeline Persist-then-Mutate |
| `SagaActor` | Coordinateur ES à durée de vie finie — événements terminaux du framework (SagaCompleted/SagaFailed), arrêt automatique, récupération par lots explicite via ResumeInterruptedSagasAsync |
| `IDomainEventSubscriber<TEvent>` | Contrat d'abonné — enveloppe typée + `ICommandSender` ; auto-enregistré par PicoActor.Gen (declare-and-subscribe) |
| `DomainEventEnvelope` / `DomainEventEnvelope<TEvent>` | Enveloppe de contexte — `ActorId`, `Version`, `Event` (transport / remise typée) |
| `ICommandSender` | Port étroit pour les handlers — Send, AskAsync, ExecuteSaga |
| `Envelope` | Interne — enveloppe ICommand avec TaskCompletionSource optionnel |
| `ActorOutputEvent` | Notification sortante — Type, Data, TurnId optionnels |
| `ConcurrencyException` | Levée par IEventStore en cas de divergence de version |

### PicoActor — Exécution

Cible `net11.0`, compatible AOT.

| Type | Rôle |
|------|------|
| `ActorSystem` | `IActorSystem` par défaut — registre ConcurrentDictionary, fabriques, routage |
| `InMemoryEventStore` | Déplacé vers **`PicoActor.EventStore.InMemory`** (v2026.9) — stockage en mémoire : verrouillage par flux, concurrence optimiste (basé sur ConcurrentDictionary) ; enregistrez-le avec `AddPicoActorInMemoryStore()` |
| `ActorConfig` | POCO de configuration — liable depuis PicoCfg |
| `ActorSystemOptions` | Options — EventStore requis, Logger facultatif, DomainEventPublisher facultatif; consommé par le constructeur `ActorSystem` |
| `MediatorDomainEventPublisher` | `IDomainEventPublisher` par défaut — publie `DomainEventEnvelope` par événement avec isolation par événement |
| `PicoActorDiExtensions` | Méthode d'extension `AddPicoActor()` pour PicoDI |

### Acteur (Non-ES)

Héritez d'`Actor` pour des acteurs opérationnels purement en mémoire.

```csharp
public sealed class EchoActor : Actor
{
    protected override ValueTask<object?> OnMessageAsync(ICommand command)
        => new ValueTask<object?>(command);
}
```

### Acteur Event Sourcing

Héritez d'`EventSourcedActor`. Surchargez `OnMessageAsync` pour appeler
`RaiseEvent`, et `Mutate` pour appliquer les changements d'état.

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

### Pipeline Persist-then-Mutate

```
OnMessageAsync → RaiseEvent (enregistrement seul, sans changement d'état)
              → AppendAsync (persister dans IEventStore)
              → Mutate (appliquer les événements à l'état en mémoire)
              → Répondre à l'appelant (seulement après succès)
```

Si `AppendAsync` échoue, les événements non validés sont rejetés et `Version`
est restaurée. L'Acteur n'est **pas empoisonné** — le message suivant est
traité normalement.
`Mutate` doit être une fonction pure qui ne lève jamais d'exception ; sinon, le lot est déjà durable et l'acteur est **arrêté** (retiré du registre) au lieu de continuer avec un état non fiable.

### Snapshot Acceleration (opt-in) (Accélération par instantanés, optionnel)

Pour les flux longs, rejouer chaque événement à chaque reconstruction constitue le coût de récupération.
Un instantané (snapshot) est une charge opaque que l'acteur enregistre tous les N événements persistés, de sorte qu'une
reconstruction le restaure et ne rejoue que la queue. Un instantané ne tronque rien en lui-même :
au plus un instantané par agrégat est conservé, et un instantané manquant, corrompu ou hors limites
retombe sur un rejeu complet. Ce n'est que sur un stockage déclarant la capacité optionnelle
`ICompactedEventStore` que l'application peut appeler `TryCompactAsync` pour archiver le préfixe
couvert par l'instantané dans des segments immuables (voir « Compactage de flux » ci-dessous) ;
sans cette capacité le flux d'événements n'est jamais tronqué.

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

- Déclencheur : tous les N événements **persistés** (comptés par événement, pas par flush).
- Format de transmission : `IEventStoreSnapshot.SaveSnapshotAsync(id, new ActorSnapshot(version, payload))` ;
  `version` est égal au nombre d'événements couverts par la charge (`version == event count`).
- Les échecs n'affectent jamais une commande : un `TakeSnapshot` qui lève, un store défaillant, ou
  un `RestoreSnapshot` qui lève est signalé via `OnSnapshotFailed` /
  un log d'avertissement, et la récupération retombe sur le rejeu du flux entier.
- `IsReplaying` est `protected` : surchargez la publication du read model pilotée par `Mutate`
  avec `if (IsReplaying) return;` pour éviter un travail O(n) par événement rejoué
  (sinon une reconstruction est O(n²)).
- Étiquette de schéma : surchargez `SnapshotSchema` (par défaut `null`) avec une chaîne de
  version comme `"CounterState/v1"` et **incrémentez-la dès que la disposition de la charge ou
  sa signification change**. La modifier invalide une fois tous les instantanés enregistrés —
  un rejeu complet — et la vitesse normale revient quand l'agrégat persiste à nouveau
  `SnapshotEveryNEvents` événements. Gardez-la constante au niveau du type : une valeur par
  instance qui diffère entre l'acteur qui écrit et celui qui reconstruit dégrade silencieusement
  chaque récupération en rejeu complet.
- Avec une étiquette non nulle, le framework enveloppe la charge dans une enveloppe et compare
  les étiquettes à la restauration ; une divergence (ou une charge sans enveloppe alors que
  l'acteur déclare une étiquette) écarte l'instantané et rejoue le flux entier. Seul `null`
  désactive la protection — `""` est une vraie étiquette. Une étiquette de plus de 255 octets
  UTF-8 n'écrit aucun instantané (signalé via `OnSnapshotFailed`).
  Le store doit continuer à traiter la charge comme des **octets opaques** : ne l'analysez pas
  et ne supposez pas qu'elle est exactement la sortie de `TakeSnapshot()`.

```
[PAS1][1-byte UTF-8 schema length][UTF-8 schema][your payload]
```

### Event Log Reader (IEventLogReader) (Surface de lecture du journal d'événements)

Le code métier s'écrit contre `IActorSystem` et reçoit des acteurs ; aucun membre de la surface
métier ne renvoie une collection d'événements. `IEventStore` est la SPI de persistance de
l'**auteur du store** : persister les événements ajoutés et les restituer, `LoadAsync` restant la
lecture de repli du runtime. Les outils et projections lisent via `IEventLogReader` —
`GetVersionAsync`, `OpenAsync`, `PeekFirstAsync` — et `OpenAsync` renvoie un curseur uniquement
vers l'avant :

```csharp
await using var cursor = await reader.OpenAsync(id, fromVersion);  // 1-based, inclusive
ulong end = cursor.End;                    // stream length observed by this open
while (await cursor.MoveNextAsync())
{
    var version = cursor.CurrentVersion;   // strictly ascending
    var @event = cursor.Current;
}
```

- Une seule observation : `End` est la longueur du flux relevée à `OpenAsync` et ne change pas
  pendant la vie du curseur ; la garde de rollback et la longueur de queue proviennent donc d'une
  seule ouverture, et le curseur ne délivre jamais plus de `End`.
- La détection de capacité tient en une règle — `eventStore is IEventLogReader`. Un store qui
  implémente le lecteur permet à une reconstruction accélérée par instantané de ne lire que la
  queue après l'instantané (un store de fichiers peut classifier la tête et ne désérialiser que
  la queue) ; un store qui ne l'implémente pas continue de fonctionner via `LoadAsync`, qui lit
  et désérialise le flux entier.
- `InMemoryEventStore` implémente `IEventLogReader` ; pour tout autre store c'est optionnel et
  purement additif.

### JSONL Event Store (opt-in) (Stockage d'événements JSONL, optionnel)

`PicoActor` exécute des acteurs ; il n'embarque aucun stockage. Deux packages en fournissent un :
`PicoActor.EventStore.InMemory` (le stockage en mémoire par défaut, enregistré avec
`AddPicoActorInMemoryStore()`) et `PicoActor.EventStore.Jsonl` (durable, décrit dans cette
section).

`PicoActor.EventStore.Jsonl` conserve un fichier JSONL en ajout seul par agrégat
(`<root>/<aggregateId>.jsonl`, un objet JSON par ligne), les snapshots étant des sidecars
atomiques dans le répertoire frère `<root>-snapshots`. Il implémente `IEventStore`,
`IEventLogReader`, `IEventStoreSnapshot`, `IEventStoreEnumerator`, `IArchivedStreamStore` et `ICompactedEventStore`, est compatible AOT
(génération de source PicoJetson) et fonctionne en **mono-processus** : deux instances du stockage
sur un même répertoire ne partagent pas les verrous, donc les écritures concurrentes échouent
franchement au lieu de déchirer un flux.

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

- **Un enregistrement oublié se voit à la compilation, pas au premier append** : le package
  embarque l'analyseur `PICOSTORE001`, qui signale tout événement de domaine qu'aucun
  `[PicoDerivedType]` n'énumère (un projet qui n'utilise que le stockage en mémoire ne le paie
  pas).
- **Queue déchirée ou corruption — deux choses distinctes.** La dernière ligne non terminée —
  la seule forme que laisse un crash de processus — est ignorée, jamais comptée et ne lève rien ;
  l'append suivant la tronque. Une ligne **terminée** qui ne se désérialise pas est une corruption
  et lève (la dernière comprise), et le stockage ne la répare pas, parce que réparer c'est deviner.
  C'est le coût documenté de laisser `FlushToDisk` à sa valeur par défaut `false` : les octets
  atteignent l'OS (un autre lecteur voit l'événement immédiatement) mais pas le disque, donc une
  coupure de courant peut laisser une ligne parasite terminée. Mettez `FlushToDisk = true` pour
  faire un fsync à chaque append.
- **Curseur et reconstruction de la queue seule.** `GetVersionAsync`, le `End` du curseur et son
  positionnement en octets proviennent d'un seul parcours bon marché (lignes complètes, non vides
  et terminées — sans validation JSON, sans désérialiseur) : une reconstruction accélérée par
  snapshot ouvre donc à `snapshot.Version + 1` et ne désérialise que la queue (`N − v` événements).
  L'économie porte sur la désérialisation et l'allocation, pas sur l'I/O disque : la tête est
  toujours lue une fois, en octets. Aucune sonde de « saut » du sérialiseur n'est nécessaire — un
  flux générique ne contient que des événements, donc une ligne illisible est une corruption, pas
  un enregistrement étranger.
- `MaxAggregateLocks` (par défaut `1024`) borne la table de verrous par agrégat ; une entrée
  évincée coûte un nouveau parcours au prochain append de cet agrégat, jamais la correction.
  `Logger` est indépendant de l'`ILoggerFactory` de la DI : passez explicitement le même logger
  pour voir les avertissements du stockage dans votre log.
- Hors de cette version : écritures multi-processus (archivage et compactage sont des capacités optionnelles ; rétention/suppression relève de la politique de l'application — voir « Flux archivés » / « Compactage de flux »), lignes
  étrangères (non-événements), chiffrement/compression. Les événements du framework **ne demandent pas de
  second codec** : les liaisons les acheminent vers des sérialiseurs générés dans le package du store
  (voir « Framework events (event type bindings) » ci-dessous).

- **Le compactage de flux est optionnel (`ICompactedEventStore`).** `JsonlEventStore` implémente aussi
  cette capacité : un préfixe couvert par un instantané est découpé en segments immuables
  `<root>-segments/<actorId>/seg-00000001.jsonl` listés par le JSON atomique
  `<root>-segments/<actorId>/manifest.json`, tandis que le flux chaud commence par
  `#!PASTREAM/1 base=<n> kind=<kind>` et continue la numérotation ABSOLUE. Les segments ne sont jamais
  réécrits ; la rétention (`TryDeleteSegmentAsync`) ne supprime que le plus ancien segment entier. Les
  versions antérieures à 2026.19.0 ne peuvent pas lire un flux compacté (échec bruyant). Voir « Compactage de flux ».
#### Stream naming (`FileNameFormat`)

`JsonlEventStoreOptions.FileNameFormat` décide **comment le fichier** d'un flux est nommé ; le format
de ligne est identique dans les deux modes, seuls les noms changent — un répertoire existant reste
donc lisible.

| Valeur | Fichier du flux | Ce que cela apporte |
|---|---|---|
| `IdOnly` (par défaut) | `<id:D>.jsonl` | la disposition historique, reproduite octet pour octet — aucune migration, aucun changement pour un répertoire existant |
| `TypePrefix` | `<type>-<id:D>.jsonl` | le type voyage dans le nom : `ListAggregateIdsAsync` résout les id à partir des seuls noms de fichiers — **zéro ouverture de fichier** par énumération |

`{type}` est `events[0].GetType().Name` — le type concret du **premier événement persisté** du flux
(un type générique conserve son arité avec accent grave) — et il est **figé à la création** : un lot
ultérieur dont le premier événement est d'un autre type écrit toujours dans le nom avec lequel le flux
est né.

- **Migrer vers `TypePrefix`.** PicoAgent nomme déjà ses flux `{type}-{id}.jsonl` : pointer ce store
  sur un tel répertoire avec `FileNameFormat = TypePrefix` ne demande **aucun renommage** — le
  répertoire se lit tel quel, et les snapshots suivent inchangés (ils sont indexés par l'id de
  l'agrégat, `<id:D>.snap`, jamais par le nom du flux). Le sens inverse n'est pas proposé : le préfixe
  fait partie du nom, un store `IdOnly` ne peut pas le déduire et devrait renommer chaque fichier.
- **Un répertoire mixte est diagnostiqué, jamais fusionné.** Les entrées valides uniquement sous
  l'*autre* disposition sont comptées (`ForeignFormatFiles`, par **nom** et de façon monotone : c'est la
  porte de la garde anti-doublon d'`IdOnly`) et signalées par **un** Warning par scan (la détection est
  symétrique : `<id>.jsonl` sous `TypePrefix` et `<type>-<id>.jsonl` sous `IdOnly` relèvent tous deux de
  « l'autre format »). Le diagnostic de répertoire entier compte des **historiques**, pas des noms : un
  répertoire avec **zéro** historique au format configuré et **quelques** historiques non vides dans
  l'autre lève `InvalidOperationException` en nommant les deux comptes, les deux formats et les issues —
  depuis l'énumération, la construction et le lazy pass de la même façon — au lieu de signaler un
  système vide ; en revanche un répertoire fait de résidus de longueur nulle (un append en échec en
  laisse un) est un magasin **vide** et reste silencieux. Un flux d'*un autre type d'événement* n'est
  pas un mélange : c'est le cas normal, sans compteur ni ligne de log. Un append pour un id qui a déjà un
  flux non vide dans l'autre disposition — ou deux préfixes différents — est refusé avant qu'un seul
  octet ne soit écrit.
- **Coût.** `TypePrefix` paie un parcours des noms de fichiers à la construction (pour apprendre la
  table id → type), un par résolution manquée, et un `stat` par append pour la garde anti-doublon.
  `IdOnly` ne paie **rien** à la construction ni pour un append vers un flux qu'il possède déjà ; son
  unique parcours de répertoire est paresseux, à la première observation d'un flux absent, et jamais
  ensuite. Un lot vide n'écrit rien et ne crée rien dans les deux modes, mais il résout son chemin
  **exactement comme un append qui écrit** et valide toujours `expectedVersion`.
- **Le cache des échecs ne sert qu'au CHEMIN DE LECTURE.** Un échec de `TypePrefix` est mémorisé — un
  ensemble borné de 4 096 id, vidé plutôt qu'agrandi au-delà — et partagé en **single-flight** : une
  rafale de **sondages concurrents d'UN MÊME id** absent partage un seul parcours, et les
  **répétitions de cet id** sont gratuites ; un id absent **différent** paie son propre parcours. Un
  **append ne fait jamais confiance à cette mémoire** : y résoudre « aucun flux » créerait un second nom
  à côté d'un flux qu'un écrivain externe a créé après la construction de la table, donc un append
  **re-scanne** en cas d'échec puis, en cas de succès, ne supprime que **sa propre** entrée — jamais en
  bloc, et sans prendre la porte du scan. Le prix est énoncé : une *lecture* peut répondre « vide » pour
  un flux apparu à côté jusqu'au parcours suivant — et un hôte qui ne refait jamais de parcours voit la
  réponse périmée jusqu'à ce qu'une **nouvelle instance** relise le répertoire.
  `NegativeCacheInvalidations` compte les entrées qu'un append a réellement invalidées (identiquement
  `0` sous `IdOnly`, qui ne mémorise jamais un échec).
- **Une table périmée est corrigée par le SCAN suivant.** Un préfixe rival qui arrive après la
  construction de la table n'est pas trouvé par une lecture (un hit de table ne paie aucun parcours), ni
  par un append : le magasin n'ajoute pas de parcours de répertoire au chemin d'append pour fermer cette
  fenêtre, car il rendrait exactement ce que la table rapporte, sur le seul chemin qui paie à chaque
  append. Le parcours de classification suivant — une énumération, ou l'échec d'un id inconnu — enregistre
  le conflit, et dès lors tout append pour cet id est refusé et nomme les deux fichiers.
- **Une racine cassée ou un nom occupé est nommé, jamais absorbé.** Une racine qui existe en tant que
  **fichier** lève `IOException` (rien ne peut y être énuméré, ouvert ni créé) ; un NOM de flux occupé
  par un **répertoire** lève `InvalidOperationException` en nommant l'obstacle — sur le chemin de
  lecture comme sur celui d'append, dans les deux formats — au lieu d'« agrégat vide » ou d'une simple
  violation de partage. Un lazy pass en échec (mauvaise configuration, racine illisible, racine qui est
  un fichier) est **latché** : la même exception est levée à chaque observation ultérieure et le
  répertoire n'est plus jamais re-scanné, donc la seule reprise est une **nouvelle instance** une fois le
  répertoire réparé.

#### Framework events (event type bindings) (événements du framework : liaisons de type)

`SagaCompleted`/`SagaFailed` sont `sealed`, dérivent de `IEvent` et non de votre `TEventBase` : un flux
de saga contient donc un type que votre sérialiseur n'a jamais vu.
`JsonlEventStoreOptions.EventTypeBindings` achemine les événements du framework vers le même store — le
framework pré-enregistre `SagaCompleted → PicoActorSagaCompleted` et
`SagaFailed → PicoActorSagaFailed` (`TryAdd`, donc votre propre `Add<T>(tag)` l'emporte ;
`FrameworkDefaultCount` indique combien de défauts ont réellement été appliqués, `0…2`, et `RegisteredCount`
le total).

- **`Add<T>(tag)` ne fait qu'acheminer, il ne génère rien.** Le tag est le `$type` de la ligne et ce que le
  côté lecture flaire (premier membre, insensible à la casse, repli inconditionnel sur `TEventBase`), mais le
  type a toujours besoin d'un sérialiseur généré. `[GenerateSerializer(typeof(T))]` sur un **positional
  record** ne fonctionne pas (le pipeline d'attributs de PicoSerDe ne voit pas de constructeur primaire :
  `CS7036`/`CS8852`) ; la forme qui marche est un **point d'appel fermé** — les appels littéraux dans
  `FrameworkEventSerializers.Generate()`. Un type lié sans point de génération est refusé au **premier
  append** (`InvalidOperationException`, avec le remède dans le message).
- **Les lots mixtes font une seule écriture :** `TEventBase` et les événements liés partagent un lot — un
  tampon, une écriture, un flush.
- **Nommage.** Les deux tags du framework sont ceux que les corpus de production portent déjà, et un format
  filaire permanent (sans alias). Un flux est nommé, comme toujours, d'après le nom court CLR de son premier
  événement ; sous `TypePrefix`, un nom hors de tout préfixe de **type** enregistré
  (`unknown-<id>.jsonl`, catégorisation propre à un hôte) est **joignable par id**, invisible pour l'énumération par type, jamais compté dans `ForeignFormatFiles` et
  ne déclenche jamais le throw sur tout le répertoire. Un préfixe ne contient pas de `-` ; des noms courts
  identiques partagent un préfixe.
- **`SagaCompleted.Result` est `object?` — et il est persisté.** Le writer généré répartit sur le type
  **d'exécution** : ce qu'un store persistant conserve est ce que la valeur était. `null` devient
  `{"Result":null}` et se relit `null` ; une `string` ou un `bool` fait l'aller-retour tel quel ; un
  **entier se relit en `long`** (écrivez `7`, relisez `7L` — un seul type de nombre JSON, 64 bits, donc
  toutes les sortes d'entiers s'y rejoignent ; cet élargissement est un comportement documenté, pas un
  défaut). Un type d'exécution pour lequel la chaîne any-value n'a **aucune forme JSON** — un simple
  `new object()`, par exemple — est refusé **avant qu'un octet ne soit écrit** : le lot terminal lève
  `FormatException` (« has no JSON form in the any-value chain; write it with a concrete member type or a
  custom converter ») et ne laisse ni fichier ni version. `MarkComplete(result)` avec un résultat `null`,
  `string`, `bool` ou entier est donc persisté et rejoué ; pour plus riche, mettez la structure dans un
  événement métier de votre propre base et gardez `Result` dans ces formes.
- **Règles d'enregistrement.** Les liaisons vivent sur l'instance d'options —
  `options.EventTypeBindings.Add<T>(tag)` **avant** de construire le store : le constructeur **gèle et copie**
  la table, donc un `Add` ultérieur lève au lieu d'être ignoré en silence. Un type a exactement un tag et un
  tag nomme exactement un type (la même paire à nouveau est un no-op **avant le gel** ; un tag n'est pas vide
  et ne contient ni guillemet, ni barre oblique inverse, ni caractère de contrôle). Une base qui couvre déjà
  les événements du framework (`IEvent` lui-même) est refusée à la construction — ils seraient à la fois
  ordinaires et liés — et de même pour un type lié assignable à `TEventBase`. `with` copie la **référence** :
  un clone et son original partagent une seule table, état de gel compris, donc un `Add` sur le clone lève et
  nomme l'*autre* store — pour une table indépendante, construisez `new JsonlEventStoreOptions()`.
- **Le tag d'une liaison doit différer de tout discriminant `[PicoDerivedType]` de `TEventBase`.** Un tag
  n'a qu'un propriétaire, et le chemin de lecture interroge **d'abord les liaisons** : une collision lirait
  les lignes écrites par la base elle-même comme le type lié, en perdant ce type d'événement et ses
  membres. Le constructeur lève donc `InvalidOperationException` (le message nomme le tag) et refuse avant
  le gel — aucune substitution silencieuse n'est possible. (Le seul trou restant : un événement dérivé dont
  le reader *reconnaît* le tag puis lève une exception — sa propre validation, pas une inscription
  manquante —, ce que la sonde du constructeur ne sait pas distinguer d'un tag inconnu.)

### Idle Passivation (opt-in) (Passivation par inactivité, optionnel)

Les acteurs restent en mémoire jusqu'à leur arrêt. Pour les charges comportant de nombreux
agrégats de longue vie, un budget d'inactivité récupère l'état matérialisé des acteurs
qui peuvent être reconstruits :

```csharp
var system = new ActorSystem(new ActorSystemOptions
{
    EventStore = store,
    IdleTimeout = TimeSpan.FromMinutes(5),        // default null = disabled
    IdleSweepInterval = TimeSpan.FromSeconds(30), // default: half the budget, min 1s
});
```

- Les candidats sont **uniquement des acteurs event-sourcés reconstruisibles** : un
  `EventSourcedActor` dont le type concret a été enregistré **avec une fabrique de
  reconstruction**. Les acteurs non-ES ne sont jamais touchés (leur état ne peut pas être reconstruit).
- Un candidat doit être initialisé, ne pas traiter de commande, avoir une boîte aux lettres vide
  et être inactif pendant tout le budget. L'arrêt transite par la
  boîte aux lettres sous forme de sentinelle du framework, il tombe donc sur une frontière de message ; la demande
  d'arrêt est vérifiée en propriété, si bien qu'une demande obsolète ne peut pas retirer une instance
  plus récente du même id.
- `SagaActor` en est exempté (`CanBePassivated => false`) : attendre une réponse
  externe ressemble à de l'inactivité, et le récupérer perdrait cette réponse.
- La réactivation est explicite : `GetAsync<T>(id)` rejoue le flux (ou restaure
  l'instantané et rejoue la queue). Jusque-là, `Send`/`AskAsync` se comportent
  exactement comme pour n'importe quel id non enregistré (`KeyNotFoundException`) — `AskAsync` n'a pas de
  paramètre de type, il ne peut donc pas choisir de fabrique de reconstruction.
- Observabilité : `SweepIdleActorsAsync()`, `PassivatedCount`, `ReactivatedCount`,
  et une ligne de log par reconstruction avec le nombre d'événements rejoués.

### Événements terminaux (EventSourcedActor)

L'état terminal de `SagaActor` vient d'événements du framework ; un
`EventSourcedActor` ordinaire peut déclarer le sien : implémenter `ITerminalEvent`
sur le type d'événement qui termina le flux, ou surcharger `IsTerminalEvent(IEvent)`
pour une règle conditionnelle (par ex. seul un résultat *final* termine la session).
Ne rien déclarer laisse l'actor exactement comme avant.

```csharp
public sealed record ChatTurnEnded(string Reason) : IEvent, ITerminalEvent;

// ou conditionnel :
protected override bool IsTerminalEvent(IEvent e) => e is SessionOutcome o && o.IsFinal;
```

Une fois l'événement terminal appliqué (en direct ou au replay) :

- **l'événement terminal est le DERNIER événement de son flux** — un `RaiseEvent`
  après lui (même dans le même lot) lève une exception ; les commandes arrivant
  ensuite sont refusées (`AskAsync` échoue avec
  `InvalidOperationException("Actor {id} already terminated.")`, un `Send` est ignoré) ;
- l'actor **s'arrête automatiquement** et quitte le registre ;
- **`GetAsync` ne le ressuscite jamais** — un rebuild d'un flux terminal répond
  `null` (le dernier événement décide, même si un instantané a restauré au-delà) ;
- un flush terminal n'écrit pas d'instantané ;
- `IsTerminal` de l'instance vaut true (restauré par le replay — le flux est le fait).

Comme le dernier événement décide, un sweep peut lire « le dernier événement est terminal »
comme « ce flux est terminal » — pas de table par type ni d'index : énumérer les ids
(`IEventStoreEnumerator`) + lire le dernier événement (`IEventLogTailReader.ReadTailAsync(id, 1)`).

Pour juger ce dernier événement, interroge le prédicat du framework — la même règle que
le rebuild, sans matérialiser l'actor ni faire d'E/S sur le flux :

```csharp
var tail = await tailReader.ReadTailAsync(streamId, 1);
var terminal = system.IsTerminalEvent<SessionActor>(tail!.Events[^1]);
// ou : system.IsTerminalEvent(typeof(SessionActor), lastEvent)
```

Cela couvre à la fois le marqueur statique (`ITerminalEvent`) et la surcharge
conditionnelle d'un actor. Le type d'actor doit être enregistré avec une fabrique de
reconstruction (celle que `GetAsync` utilise) ; le prédicat est pur, la réponse est la
même en direct et au replay.

### Flux archivés (IArchivedStreamStore)

Un stockage **peut** déclarer la capacité optionnelle d'archivage — découverte comme tout autre
port optionnel (`store is IArchivedStreamStore`) ; `IEventStore` lui-même ne change pas et
`InMemoryEventStore` ne la déclare pas. Archiver déplace un flux terminé (et son instantané
annexe) vers une racine froide ; ce n'est ni de la rétention ni de la suppression — le compactage est la capacité distincte `ICompactedEventStore`.

```csharp
// la porte du framework : seul un flux TERMINAL peut être archivé
var outcome = await system.TryArchiveAsync<SessionActor>(id);
// ArchiveOutcome: Archived | AlreadyArchived | NotFound | NotTerminal
// ou : system.TryArchiveAsync(typeof(SessionActor), id)

await archivedStore.IsArchivedAsync(id);      // true s'il est dans la racine froide
await archivedStore.TryRestoreAsync(id);      // froid -> chaud, false s'il est absent
await archivedStore.ListArchivedAsync();      // tous les id archivés
await archivedStore.ListArchivedAsync(nameof(SessionStarted)); // filtrer par type du premier événement
```

- **Seuls les flux terminaux sont déplacés.** `IActorSystem.TryArchiveAsync<T>` lit le dernier
  événement (`IEventLogTailReader`) et interroge `IsTerminalEvent` (la même règle que le rebuild :
  marqueur statique `ITerminalEvent` ou surcharge conditionnelle) — un flux non terminal répond
  `NotTerminal` et reste chaud. Un stockage sans la capacité ou sans le lecteur de queue lève
  `InvalidOperationException`.
- **Le contrat de `IEventStore` ne change pas.** Un flux archivé n'a pas de fichier chaud, donc
  `LoadAsync` répond vide — demandez d'abord `IsArchivedAsync` pour distinguer « archivé » de
  « absent ». `AppendAsync` sur un flux archivé lève `InvalidOperationException` jusqu'à la
  restauration.
- **`GetAsync` ne ressuscite jamais un flux archivé** — il répond `null`, le même refus qu'un flux
  déjà terminal.
- **Restore ne perd rien :** `TryRestoreAsync` ramène événements, version et instantané dans la
  racine chaude. Les moitiés chaude et froide d'un id ne sont jamais fusionnées : archiver comme
  restaurer refusent avec `InvalidOperationException` et ne déplacent aucune des deux.
- **La racine froide par défaut du stockage JSONL est `<root>-archive`** (instantanés dans
  `<root>-archive-snapshots` ; remplaçable par `JsonlEventStoreOptions.ArchiveRoot`). C'est la
  disposition que le sidecar de PicoAgent utilise déjà (`data/event-store-archive`), donc une
  racine froide existante est reprise telle quelle : aucun fichier n'est réécrit, le nom du flux
  (et la disposition `FileNameFormat`) est conservé, et restore le remet de la même façon.


### Compactage de flux (ICompactedEventStore)

Un stockage **peut** déclarer la capacité optionnelle de compactage — découverte comme tout autre
port optionnel (`store is ICompactedEventStore`) ; `IEventStore` et `IActorSystem` ne changent pas et
`InMemoryEventStore` ne la déclare pas. Un stockage qui la déclare doit aussi implémenter
`IEventStoreSnapshot` : un instantané durable à `atVersion` est la précondition d'une découpe, et la
découpe ne réécrit ni ne supprime jamais l'instantané. Le compactage n'est qu'un **mécanisme** : quand
découper, quels flux peuvent être compactés (typiquement des flux de type index sans consommateurs de
projection en aval) et la politique de rétention relèvent de l'application.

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

| membre | rôle |
|---|---|
| `GetBaseVersionAsync(id)` | `BaseVersion` du flux chaud (0 = jamais compacté / ancien / absent) |
| `LoadSliceAsync(id)` | une observation cohérente `(BaseVersion, EndVersion, Events)` de la tranche chaude |
| `LoadFullHistoryAsync(id)` | porte de secours : versions 1..End fusionnées des segments retenus + tranche chaude ; un trou de rétention lève `InvalidOperationException` |
| `TryCompactAsync(id, atVersion)` | découpe `(BaseVersion, atVersion]` dans un nouveau segment immuable et avance la base |
| `ListSegmentsAsync(id)` / `ReadSegmentAsync(id, ordinal)` | liste des `StreamSegment` retenus / événements vérifiés d'un segment |
| `TryDeleteSegmentAsync(id, ordinal)` | rétention : supprimer UN segment entier, le plus ancien uniquement |

- **Versions absolues + BaseVersion.** Après une découpe le flux chaud contient les versions
  `BaseVersion+1..End`. `GetVersionAsync`, `IEventCursor.End`/`CurrentVersion`,
  `EventLogTail.End`/`EventLogRange.End` et `AppendAsync` parlent en versions ABSOLUES. `LoadAsync`,
  `IEventLogReader`, `IEventLogTailReader` et le lecteur d'offset ne servent QUE la tranche chaude :
  un `fromVersion` à/en dessous de la base saute le préfixe archivé, et une demande tail/plage dans
  l'archive répond vide (jamais une erreur). La lecture inter-segments passe par `LoadFullHistoryAsync`
  ou `ReadSegmentAsync`.
- **Segments immuables et contigus.** Une découpe = un segment couvrant `(FromVersion, ToVersion]`
  (borne basse exclue, haute incluse) ; des segments retenus consécutifs vérifient
  `S[n].ToVersion == S[n+1].FromVersion`, et un segment contient exactement `ToVersion - FromVersion`
  événements en octets bruts du flux chaud (jamais réencodés). La rétention supprime uniquement le
  segment entier LE PLUS ANCIEN ; le manifeste est mis à jour atomiquement AVANT la suppression du fichier.
- **Ordre sûr en cas de crash.** instantané durable → segment temp+fsync+rename → manifeste
  temp+fsync+rename → flux chaud temp+fsync+rename. Un crash laisse soit un segment orphelin invisible
  (adopté par la découpe suivante de même version si son en-tête correspond), soit un manifeste en
  avance sur l'en-tête chaud (les lectures font foi de l'en-tête ; la découpe suivante répare le flux
  chaud). Rien n'est perdu ni renuméroté.
- **L'instantané fait partie de la vérité ; la porte de secours ne se tait jamais.** L'instantané reste
  lisible et une découpe n'y touche jamais. Un instantané manquant, rejeté ou antérieur à la base
  retombe sur `LoadFullHistoryAsync` (segments retenus + tranche chaude) ; si la rétention a supprimé le
  préfixe nécessaire pour atteindre la version 1, `GetAsync` lève `InvalidOperationException` — jamais
  `null` ni un état partiel. Conservé un instantané couvrant tout préfixe que vous supprimez.
- **Disposition JSONL et compatibilité.** `JsonlEventStore` implémente `ICompactedEventStore` ; sa racine
  de segments est par défaut `<root>-segments` (surcharge avec `JsonlEventStoreOptions.SegmentRoot` ;
  jamais dans `ArchiveRoot`), contenant `<actorId>/manifest.json` et `<actorId>/seg-00000001.jsonl`.
  La première découpe ajoute l'en-tête `#!PASTREAM/1 base=<n> kind=<kind>` en tête du flux chaud (écrit
  atomiquement avec la troncature), les anciens flux restant identiques octet pour octet avec base 0.
  **Les versions antérieures à 2026.19.0 ne peuvent pas lire un flux compacté** (échec bruyant) ;
  mettez à jour avant de compacter, ou rétrogradez seulement après avoir restauré une copie non compactée.
  Archiver un flux compacté ne déplace que le flux chaud et son instantané ; le répertoire de segments
  reste en place.
### SagaActor (Coordonnateur à durée de vie finie)

`SagaActor extends EventSourcedActor` — pour des opérations inter-agrégats avec un cycle de vie fini. Contrairement à un EventSourcedActor ordinaire dont la boîte aux lettres tourne indéfiniment, un SagaActor **s'arrête automatiquement** une fois que le framework a persisté son événement terminal.

L'état terminal est **généré par le framework** : `MarkComplete(result)` ajoute un événement `SagaCompleted(result)` au même lot que vos événements métier (append atomique — achèvement et persistance ne peuvent diverger) ; une exception métier non interceptée ajoute `SagaFailed(reason)` (« ExceptionType: message », tronqué à 512 caractères) et propage `SagaExecutionException(Id, Reason)` à l'appelant. Les sous-classes ne déclenchent ni ne traitent ces événements — `Mutate` ne voit que les événements métier.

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

**Cycle de vie :**

```
CreateAsync(cmd) → mailbox processes cmd → MarkComplete(result)
→ framework appends SagaCompleted(result) in the same flush batch (atomic)
→ ProcessAsync returns → auto-stop (fire-and-forget) → removed from registry
```

Échec métier : si `OnMessageAsync`/`ResumeAsync` lève une exception, le framework rejette les événements métier non validés, ajoute `SagaFailed(reason)`, s'arrête automatiquement et retourne l'échec `SagaExecutionException(Id, Reason)` à l'appelant d'Ask. Les échecs d'infrastructure (store indisponible) ne sont **pas** terminaux — les événements sont annulés et la saga reste Running.
Si la persistance de `SagaFailed` échoue elle aussi (store toujours indisponible), aucun état terminal n'est produit et l'exception **d'origine** est propagée à l'appelant.

**Récupération après crash :** `GetAsync` rejoue les événements → le framework restaure `Completed`/`Failed` depuis `SagaCompleted`/`SagaFailed` (les sagas terminales restent mortes — `GetAsync` renvoie null). Les sagas sans événement terminal voient `ResumeAsync()` appelé ; si cela atteint l'état terminal, le framework persiste `SagaCompleted` dans le même lot. La récupération est un tirage explicite, pas de la magie en arrière-plan.

**Récupération explicite par lots :**

```csharp
var results = await system.ResumeInterruptedSagasAsync<OrderSaga>(
    nameof(OrderPlaced));

foreach (var r in results)   // SagaResumeResult(Id, Status, Reason?)
{
    // SagaResumeStatus.Completed | Failed (Reason) | Running
}
```

`ResumeInterruptedSagasAsync<TSaga>(firstEventType, match?)` énumère les sagas par nom du type du premier événement, restaure chacune via `GetAsync` en single-flight et retourne la classification post-récupération : `Completed` / `Failed` (avec la raison restaurée par le framework) / `Running` (encore en attente d'une entrée externe). Les sagas déjà terminales ne ressuscitent jamais ; les vivantes sont classées sur place. Idempotent et sûr à réessayer (single-flight par id) ; un échec du store échoue rapidement afin que l'appelant puisse réessayer tout le lot.

**Patron process manager :**

la même classe de base couvre les process managers — les événements externes sont traduits en commandes par un gestionnaire d'événements au niveau applicatif (par ex. un abonné PicoMediator), qui les envoie dans la boîte aux lettres de la saga. Les événements n'entrent jamais directement dans les acteurs ; la saga ne voit que des commandes.

**API de commodité :**

```csharp
var execution = await system.ExecuteSaga<OrderSaga, Guid>(new PlaceOrder(orderId));
// SagaExecution<Guid>(Id, Result) — saga auto-stops, no StopAsync needed
```

`ExecuteSaga<TSaga, TResult>(command)` effectue `CreateAsync` + `AskAsync` en un seul appel. Retourne `SagaExecution<TResult>(Id, Result)` ; en cas d'échec métier elle lève `SagaExecutionException(SagaId, Reason)` afin que l'appelant obtienne toujours l'id de la saga.

### Messagerie : Ask vs Send

| Modèle | Méthode | Sémantique |
|---------|--------|-----------|
| Requête-Réponse | `AskAsync<TResult>(id, command)` | Retourne le résultat après traitement du message |
| Fire-and-Forget | `Send(id, command)` | Pas de réponse ; les échecs sont routés vers UnhandledErrorHandler (stderr sans logger) ; lève une exception pour un acteur inconnu ou une mailbox fermée (course d'arrêt) |

### OutputChannel

Les Acteurs diffusent des messages `ActorOutputEvent` aux abonnés externes :

```csharp
counter.OutputWriter = channel.Writer;
// Dans OnMessageAsync :
WriteOutput("Incremented", data: "Delta=5");
```

### Spawn

Les Acteurs créent des Acteurs enfants via la référence `System` :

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

## Intégration des Modules

### PicoDI

```csharp
var container = new SvcContainer();
container.AddPicoActor();               // Enregistre IActorSystem — aucun stockage
container.AddPicoActorInMemoryStore();  // PicoActor.EventStore.InMemory : le stockage en mémoire par défaut

// Stockage d'événements personnalisé
var store = new InMemoryEventStore();
container.AddPicoActor(store);

// Depuis PicoCfg
var cfg = CfgBind.Bind<ActorConfig>(configuration, "Actor");
container.AddPicoActor(cfg);
```

`IActorSystem` est enregistré en tant que **Singleton**. Si `ILoggerFactory`
est enregistré, un logger est automatiquement injecté.

`AddPicoActor()` n'enregistre plus aucun stockage, et n'échoue pas à l'enregistrement : c'est la
**résolution** de `IActorSystem` qui lève `InvalidOperationException` en nommant
`AddPicoActorInMemoryStore()` (l'ordre d'enregistrement reste donc libre, et un
`AddPicoActor(store)` explicite continue de gagner).

### IEventStore Personnalisé

```csharp
public sealed class PostgresEventStore : IEventStore
{
    public ValueTask<ulong> AppendAsync(Guid actorId, ulong expectedVersion,
        IReadOnlyList<IEvent> events) { /* INSERT avec vérification de concurrence */ }

    public ValueTask<IReadOnlyList<IEvent>> LoadAsync(Guid actorId)
    { /* SELECT ordonné par version */ }

    public ValueTask<IEvent?> PeekFirstAsync(Guid actorId)
    { /* SELECT du premier événement (énumération de récupération) */ }
}
```

### Sortie d'événements (PicoMediator)

`IEvent : INotification` — les événements de domaine sont des notifications de première classe pour PicoMediator. Après persist+mutate, le framework les publie sous forme d'**enveloppes de contexte** via le hook `IDomainEventPublisher` ; le replay (récupération) ne republie pas.

**Taxonomie des messages (issue de PicoMediator) :** tout message dérive de `IMessage`. `ICommand` est une intention et peut répondre ; `INotification` est une diffusion qui n'est **pas** promise comme un fait ; `IEvent` est une notification qui **est** un fait, et c'est donc le seul type que `IEventStore` accepte. L'enveloppe de transport (`DomainEventEnvelope`) est délibérément une `INotification` et jamais un `IEvent` — elle peut être diffusée, jamais ajoutée au journal. Décidez dans cet ordre : répond à quelque chose → `ICommand` ; un fait que vous pouvez stocker ou rejouer → `IEvent` ; sinon, une diffusion → `INotification`.

`MediatorDomainEventPublisher` est l'adaptateur prêt à l'emploi : enveloppe chaque événement dans un `DomainEventEnvelope(actorId, version, event)` et le publie via `Publish<DomainEventEnvelope>` (générique à la compilation, sûr pour AOT) avec isolation par événement — un abonné en échec ne bloque pas les événements suivants.

### Abonnement aux événements de domaine (declare-and-subscribe)

Les handlers d'événements sont des classes simples qui implémentent `IDomainEventSubscriber<TEvent>` — PicoActor.Gen (intégré dans PicoActor.Abs) les scanne et les auto-enregistre ; zéro câblage manuel. Le handler reçoit une enveloppe typée portant le contexte de l'agrégat source (`ActorId`, `Version`) plus un port étroit `ICommandSender` :

Les handlers peuvent être déclarés en class ou record. Une implémentation sans constructeur d'instance accessible (public/internal) échoue à la compilation avec **PICA001** au lieu de générer du code d'enregistrement cassé.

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

// Câblage : AddPicoMediator enregistre IMediator ; AddPicoActor() le détecte dans la
// fabrique ActorSystem et câble la sortie d'événements (paresseux — compatible Scoped).
var container = new SvcContainer();
container.AddPicoMediator();  // declare-and-subscribe : abonnés enregistrés automatiquement
container.AddPicoActor();     // câble automatiquement MediatorDomainEventPublisher
container.Build();
await using var scope = container.CreateScope();
var system = (IActorSystem)scope.GetService(typeof(IActorSystem));

// Câblage explicite pour publishers personnalisés : AddPicoActor(IPublisher)
// (l'instance doit être disponible avant Build()).
```

> **Packages requis :** en plus de `PicoActor` (qui embarque `PicoActor.Abs` et les abstractions `PicoDI.Abs`/`PicoLog.Abs`/`PicoMediator.Abs`/`PicoMediator`), il faut un package de stockage : `PicoActor.EventStore.InMemory` en mémoire (enregistré par `AddPicoActorInMemoryStore()`) ou `PicoActor.EventStore.Jsonl` pour la persistance (PicoJetson inclus). Déclarer des handlers `IDomainEventSubscriber<TEvent>` ne demande aucun package supplémentaire : `PicoMediator` est une dépendance de `PicoActor` (le configurateur généré s'enregistre auprès de `MediatorAutoSubscriptionRegistry` depuis un `[ModuleInitializer]`, et enregistre chaque handler avec `Reg<T>`). Ajoutez `PicoDI` + `PicoMediator.DI` lorsque vous câblez le conteneur (`SvcContainer`, `AddPicoMediator`).

**Le plancher de framework cible est `net11.0`, et il est imposé par les dépendances, pas par nous.** `PicoMediator.Abs`, `PicoDI` et `PicoLog.Abs` ne livrent `net11.0` qu'à partir de **`2026.11.3`**, et `PicoJetson` à partir de **`2026.18.0`**. Un projet qui cible encore `net10.0` échoue à `restore` avec **`NU1202`** — les packages n'ont aucun asset pour cette cible, ce n'est donc pas quelque chose qu'un `<NoWarn>` peut masquer.

**Si vous voyez `CS0436` nommant `EventDispatcher_*` :** c'est `PicoMediator.Gen` qui émet un dispatcher par assembly ; une bibliothèque qui déclare `InternalsVisibleTo` sur son projet de test et partage un type d'événement entre les deux provoque une collision de noms. C'est corrigé dans **`PicoMediator 2026.11.5`** (le nom du type porte désormais le suffixe de l'assembly), donc mettez à niveau puis **supprimez la suppression** — un `NoWarn` conservé après le correctif masque le signal que le générateur est en retard. Jugez l'appartenance au **préfixe du nom de type** dans l'avertissement, pas au code de l'avertissement : seul `EventDispatcher_*` relève de ce générateur.

> **Développement local (ProjectReference) :** les analyzers ne se propagent pas à travers les chaînes `ProjectReference` — les consommateurs par projet doivent ajouter une référence directe à `PicoActor.Gen` (`<ProjectReference Include="..\src\PicoActor.Gen\PicoActor.Gen.csproj" OutputItemType="Analyzer" />`, miroir de `tests/PicoActor.Tests`). Les consommateurs NuGet reçoivent le générateur automatiquement via les props `buildTransitive` de `PicoActor.Abs` — aucune référence supplémentaire.

Les événements circulent sous forme d'enveloppes via PicoMediator après persist+mutate ; le replay ne publie jamais. Les échecs de handler n'affectent jamais l'acteur (isolation par handler). Les boucles de traduction (événement → commande → événement) sont intentionnelles ; gardez les handlers idempotents et bornés.

> **Câbler un bridge d'abonnés à la main, c'est appeler le point d'entrée du package.** Le bridge
> d'enveloppe qui restreint `DomainEventEnvelope` à `IDomainEventSubscriber<TEvent>` est **internal**
> pour `PicoActor.Abs` : il ne fait délibérément pas partie de la surface publique, car une seule
> implémentation générique sert tous les types d'événement. Le code qui enregistre lui-même les
> abonnés au lieu de s'appuyer sur les enregistrements générés doit donc appeler
> `EnvelopeSubscriberBridges.RegisterSubscriberBridge<TEvent>(container)`, et non
> `new EnvelopeSubscriberBridge<TEvent>(...)` (qui ne compile pas hors du package).
> **Le code généré ne l'appelle pas.** Il enregistre un dispatcher de transport par assembly (`EnvelopeDispatcher_<asm>`), qui aiguille sur le type d'événement et appelle `EnvelopeSubscriberBridges.Deliver`. `RegisterSubscriberBridge<TEvent>` est la voie manuelle : elle vous donne un bridge par **type d'événement distinct** (pas par handler — un type avec cinq handlers n'obtient qu'un seul bridge) et n'est public que pour qu'un enregistrement écrit à la main dispose d'une voie d'entrée prise en charge.

> **Seule est généré ce que l'assembly utilise.** Une assembly dépourvue d'implémentation `IDomainEventSubscriber<T>` ne reçoit **aucun fichier généré du tout** — pas même un configurateur vide. L'ensemble de capacités ici ne compte qu'un élément (l'abonnement aux événements de domaine), et ses deux moitiés — la ligne `Reg<T>` par handler et la branche `switch` de la dispatch — sont émises ensemble ou pas du tout, car aucune ne fonctionne seule : un handler sans `Reg<T>` est invisible pour `TryGetServices`, et un `Reg<T>` sans branche n'est jamais atteint. C'est pour la même raison qu'il n'existe pas de sélecteur de capacités à base d'attributs (il n'aurait qu'une seule sous-classe). `PicoActor.EventStore.Gen` est l'autre moitié de la règle : il n'émet aucun code (analyzer pur) et il est livré à l'intérieur de `PicoActor.EventStore.Jsonl`, si bien qu'un projet qui ne référence pas ce stockage JSONL ne le charge jamais.

> **Changement cassant :** les abonnés directs `ISubscriber<TEvent>` (PicoMediator) ne reçoivent plus les événements de domaine de PicoActor. Migrez vers `IDomainEventSubscriber<TEvent>` ; l'`ActorId`/`Version` de l'enveloppe remplace tout id d'agrégat incrusté manuellement. Les publishers personnalisés (`AddPicoActor(IPublisher)`) reçoivent désormais des instances de `DomainEventEnvelope` au lieu d'événements bruts — adaptez les implémentations de `Publish<TEvent>` en conséquence (seule la forme du payload observé a changé ; le pipeline de l'acteur n'est pas affecté). `IEventStoreEnumerator.ListAggregateIds(string)` devient `ListAggregateIdsAsync(string)` (asynchrone) — les énumérateurs personnalisés doivent mettre à jour la signature.

Notes :
- `Register<T>` s'appelle une seule fois par type d'acteur : une seconde inscription lève désormais une exception au lieu de remplacer silencieusement la première fabrique.
- `Register<T>` rejette les types que le runtime ne peut pas servir : implémentations ne dérivant pas de `Actor`, et implémentations d'`IEventSourcedActor` ne dérivant pas d'`EventSourcedActor` (la persistance n'est câblée que pour les bases concrètes).
- `StopAsync`/`RequestStop` retirent d'abord l'acteur du registre puis vident les messages déjà présents dans sa mailbox (arrêt gracieux) ; les messages envoyés après échouent avec `KeyNotFoundException` (ou `InvalidOperationException` si la mailbox était déjà fermée — fenêtre de course d'arrêt).
- **La traduction événement→commande est la responsabilité de l'abonné (couche métier)** — PicoActor ne fait que publier ; les commandes entrent dans les acteurs exclusivement via la mailbox.
- La publication a lieu **après persist+mutate** — un échec de publication ne corrompt pas l'état de l'acteur (les événements sont déjà durables).
- La récupération est silencieuse : le replay ne republie pas.
- Les événements du framework (`SagaCompleted`/`SagaFailed`) sont abonnables typiquement comme tout autre événement (Abs cible net11.0).
- **Câblage automatique sûr depuis tout scope** : depuis PicoDI 2026.8.1 (E1), les fabriques de singletons utilisent le scope racine interne du conteneur — l'IMediator auto-câblé vit jusqu'à la libération du conteneur.
- **N'utilisez jamais `AskAsync` sur l'agrégat qui publie depuis son propre chemin de publication** — la mailbox source est occupée à faire le flush de l'événement ; la requête se bloquerait elle-même. Interrogez des projections de lecture (acteurs séparés) ; `Send` à l'agrégat source est sûr (fire-and-forget).

---

## Philosophie de Conception (克制 / 专注 / 优雅 / 高效)

| Principe | En pratique |
|-----------|------------|
| **克制 (Restraint / Retenue)** | Pas de consensus distribué, pas d'arbres de supervision — juste des Acteurs et des Événements. |
| **专注 (Focus / Concentration)** | Mono-thread par Acteur. Un message à la fois. |
| **优雅 (Elegance / Élégance)** | Persist-then-Mutate : l'état ne change qu'après persistance. Rollback automatique. |
| **高效 (Efficiency / Efficacité)** | Compatible AOT, zéro réflexion, abstractions `net11.0`. |

---

## Cas d'Usage

- **Systèmes d'IA agent** — chaque agent IA est un Acteur avec état de conversation
- **Orchestration de workflows** — les Acteurs modélisent des processus métier longs
- **État de serveur de jeux** — Acteurs Event Sourcing pour l'état joueur/jeu
- **État de dispositifs IoT** — Acteurs en mémoire avec snapshots périodiques

---

## Packages

| Package | Cible | Description |
|---------|--------|-------------|
| [PicoActor.Abs](https://www.nuget.org/packages/PicoActor.Abs) | `net11.0` | Abstractions fondamentales : `IActor`, `IActorSystem`, `ICommand`, `IEvent`, `IEventStore`, `Actor`, `EventSourcedActor`, `SagaActor` — plus les types d'abonnement (`IDomainEventSubscriber<TEvent>`, `DomainEventEnvelope`, `ICommandSender`) et l'analyseur intégré `PicoActor.Gen` (declare-and-subscribe) |
| [PicoActor](https://www.nuget.org/packages/PicoActor) | `net11.0` | Exécution : `ActorSystem`, `MediatorDomainEventPublisher` (flux sortant d'événements par enveloppe), intégration PicoDI (`AddPicoActor` câble automatiquement IMediator + ICommandSender) |
| [PicoActor.EventStore.InMemory](https://www.nuget.org/packages/PicoActor.EventStore.InMemory) | `net11.0` | Le stockage en mémoire (`InMemoryEventStore`, sorti de `PicoActor` en v2026.9) + `AddPicoActorInMemoryStore()` |
| [PicoActor.EventStore.Jsonl](https://www.nuget.org/packages/PicoActor.EventStore.Jsonl) | `net11.0` | Stockage d'événements JSONL durable : ajout seul, concurrence optimiste, reconstruction de la queue seule via `IEventLogReader`, sidecars de snapshot atomiques, compatible AOT (PicoJetson) — plus l'analyseur `PICOSTORE001` d'enregistrement |

---

## Comparaison

| Fonctionnalité | PicoActor | Akka.NET | Proto.Actor | Orleans |
|---------|:---:|:--:|:--:|:--:|
| Mémoire uniquement | ✅ | ✅ | ✅ | ❌ |
| AOT / Trimming | ✅ | ❌ | ❌ | ❌ |
| Event Sourcing | ✅ | ✅ | ❌ | ❌ |
| Abstractions netstandard2.0 | ❌ | ✅ | ✅ | ❌ |
| Intégration PicoDI | ✅ | ❌ | ❌ | ❌ |
| Persist-then-Mutate | ✅ | ❌ | ❌ | ❌ |
| Distribué / Clustering | ❌ | ✅ | ✅ | ✅ |
| Mono-thread par Acteur | ✅ | ✅ | ✅ | ❌ |
| Packages | 1 (+2 optional) | 8+ | 3+ | 10+ |

---

## Licence

MIT — voir [LICENSE](LICENSE).
