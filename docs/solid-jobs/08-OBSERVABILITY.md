# SJ-OBS — événements, métriques et SolidTrace

**Priorité : P1 véracité ; P2 enrichissement des métriques.**
Références : lib/solid_jobs/instrumentation.rb, observations.rb, heartbeat.rb, engine.rb, publisher.rb, backends/worker.rb, conductor.rb, catalog.rb.

## SJ-O-01 — contrat d'événements

Conserver la sémantique et les noms actuels tant qu'ils sont exacts. Clarifier dans la documentation :
- enqueued : publication acceptée par backend ; ne pas émettre pour un mode Lab qui n'a rien persisté sans distinguer le mode.
- journaled : préciser ce qui est journalisé. Si événement historique ne signifie pas fsync, ne jamais l'interpréter comme durabilité physique.
- reserved : réservation confirmée ; distinguer reprise d'un claim existant si nécessaire.
- started/completed/failed : exécution métier.
- acknowledged : confirmation de l'ACK réel d'une réservation donnée.
- retry_scheduled/dead : transition confirmée, ou événement séparé pour choix métier qui n'est pas committé.
- recovered : état de reprise réellement confirmé.

Proposer événements additionnels sans casser les abonnés : job.settlement_unknown, job.settlement_rejected, job.lease_lost, worker.degraded, worker.restarted, backend.unavailable (noms à valider). STALE et UNKNOWN ne doivent pas émettre acknowledged. Une erreur de subscriber ne doit pas faire échouer la transition système.

## SJ-O-02 — clés de corrélation

Versionner/documenter les attributs aditifs : job_id, reservation_id, attempt, backend_name/type, channel, node_id, worker_id stable et unique dans son groupe, execution_mode, timestamp et durée monotone. Fencing token peut être corrélé sans exposer de secret exploitable ; ne pas rendre les IDs de jobs labels de métriques agrégées à cardinalité non bornée.

Ne pas publier d'arguments métier, tokens d'authentification, données personnelles ou messages d'erreur non filtrés par défaut. Préserver la compatibilité des attributs historiques (ractor_id, worker_id) ; si l'index local est maintenu, ajouter une clé composite de corrélation. Exposer le mode thread/process sans prétendre qu'il s'agit d'un Ractor.

## SJ-O-03 — compteurs et santé

Distinguer executed/succeeded/failed, acked, retry_committed, dead_committed, settlement_unknown, stale, lease_extensions et expirations selon disponibilité. Compter une observation une fois, préciser si counters cumulés ou deltas, source, reset et limitation des doublons de reporting.

Vérifier que les compteurs d'activité deviennent visibles pendant un long run et pas exclusivement à l'arrêt d'un worker (heartbeat Redis actuel à auditer). Pour SolidEngine-only, fournir instrumentation indépendante de Redis et stats backend si capacité disponible. Pour une métrique non mesurable, exposer unavailable ou stale selon le modèle existant ; ne pas inventer des mesures per-Ractor. Les limites Redis-only de Catalog/Observations peuvent rester en 0.6.1 à condition d'être annoncées explicitement.

## SJ-O-04 — bornes et mesures

Instrumentation légère sur le chemin critique, exports bornés et isolation des erreurs. Pas d'IPC non borné, de scan intégral ou de mesure coûteuse par job. Mesurer l'impact avec instrumenter nul et actif. Si consommation/énergie souhaitée pour SolidTrace, traiter dans une campagne séparée, avec méthode et matériel explicités ; CPU et RSS ne sont pas des joules.

## Tests

- Valider l'ordre local des événements par job/réservation et la présence des attributs.
- Erreur de subscriber/timeout, ACK stale/unknown, NACK unknown, retry confirmé, duplicate publication, Lab capture.
- Plusieurs groupes backend de même index : corrélation sans collision.
- Mode SolidEngine seul, métriques non disponibles explicites, aucune connexion à Redis requise.
- Cumul des compteurs sous reconnexion/perte d'événements : documenter l'exactitude et vérifier que les chiffres ne revendiquent pas un état non confirmé.

## Acceptation

SolidTrace peut distinguer exécution réussie et ACK confirmé. Les utilisateurs ne voient pas un job déclaré dead/retry/acked à tort. Les changements de schéma compatibles sont documentés et aucun modèle de métrique impossible n'est présenté comme exact.
