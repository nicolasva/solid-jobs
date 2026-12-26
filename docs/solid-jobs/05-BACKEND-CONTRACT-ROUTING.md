# SJ-ROUTE — contrat unifié, capabilities et routage

**Priorité : P1.**
Références : lib/solid_jobs/blueprint.rb, backends/base.rb, backends/redis.rb, backends/solid_engine.rb, publisher.rb, conductor.rb, failure_policy.rb.

## SJ-B-01 — validation des configurations

Valider avant démarrage/producteur le backend par défaut, chaque nom d'adapter, URL, channel, poids, execution_mode, concurrency et paramètres numériques. Refuser les définitions inconnues et choix non supportés. Ne pas créer un fallback Redis implicite lorsqu'un backend demandé est absent.

Configurations minimales à qualifier :
1. Redis seul (config historique).
2. SolidEngine seul (sans connexion Redis).
3. Redis et SolidEngine dans le même runtime, channels distincts.
4. Backends nommés, y compris Redis nommé configuré par URL.

Vérifier sur HEAD si les multiples serveurs Redis sont effectivement supportés par Publisher, Conductor, Timer, Recovery et Catalog. Si oui : grouper la consommation, le scheduling, le recovery et le contrôle par instance et prouver le routage sur deux Redis différents. Si non : refuser explicitement la configuration qui ne peut être honorée, documenter la limitation et proposer un lot 0.7.0. Ne pas accepter des écritures sur une instance que nul worker ne consomme. Ne pas déclarer un backend de métrique Redis nécessaire au fonctionnement de SolidEngine seul.

## SJ-B-02 — channels SolidEngine

Le mapping CRC32 modulo 65 535 est non injectif. Pour les channels déclarés d'une même instance SolidEngine, valider au boot que les IDs sont distincts et dans le domaine prévu par le protocole ; valider aussi les IDs explicites. Définir le comportement des channels dynamiques non déclarés : refuser ou exiger un registre/mapping explicite. Ne pas remapper automatiquement des queues qui contiennent des jobs.

Test : générer deux noms de channels donnant le même ID ; erreur avant consommation ou publication, cas d'IDs explicites valides et invalides, stabilité entre processus, cloisonnement de deux instances distinctes. Lors d'un claim, valider cohérence channel/envelope ; en cas de divergence, ne pas exécuter un job destiné à un autre channel. Définir un diagnostic et une stratégie de quarantaine/settlement sûre.

## SJ-B-03 — capacités véridiques

Établir tableau de capabilities réelles par backend, testé et synchronisé avec README. La déduplication Redis est déclarée dans CAPABILITIES de la référence alors qu'enqueue retourne duplicate:false : retirer l'annonce non démontrée (ou implémenter une propriété idempotente dans un lot distinct). Ne pas confondre le fencing claim-token Redis et les tokens de réservation SolidEngine.

Vérifier scheduling, crash_recovery, fencing_tokens, lease_extension, get_job, cancel, deduplication, server_side_retries et traitement du dead state. NotSupported pour les opérations non supportées. Tests de conformité, positifs et négatifs, pour chaque capability. Ne pas changer le type de retour de enqueue_many ou les IDs publics en patch sans décision.

## SJ-B-04 — sémantique de retry

Produire une table de sémantique actuelle et cible pour :
- max_failures, nombre d'exécutions et limite serveur max_attempts ;
- attempt (réservation) vs failure_count (erreur métier) ;
- retry_within (première erreur Redis vs création du job SolidEngine dans la référence) ;
- retry_delay et backoff ; callbacks final_failure ;
- retry_channel, décisions drop/archive et conservation des dead jobs ;
- IDs, run_at et politique d'argumentation.

Ne pas prétendre que le moteur stocke des données non présentes dans le wire protocol. Proposition : conserver la sémantique Redis historique, déclarer et valider ce que SolidEngine ne peut pas honorer, puis obtenir un accord sur l'extension nécessaire à la parité. Pas de modification silencieuse du délai de retry ou du nombre maximal de tentatives. Une expiration de lease n'est pas forcément un échec métier.

Tests communs plus tests spécifiques : tâche planifiée longtemps avant sa première erreur, crash récupéré sans erreur métier, max_failures=0/1, retry_delay callback, drop/archive, retry_channel sur autre backend (refus si non supporté), final_failure callback en erreur, valeurs négatives/NaN et limites.

## SJ-B-05 — résultats de publication

Distinguer, au niveau interne au minimum, accepted, duplicate, rejected et unknown. Une reprise après publication ambiguë ne doit pas créer un nouveau job ID en silence. Pour SolidEngine, vérifier la durée et les conditions réelles de dedup serveur ; ne pas en déduire une garantie perpétuelle. En batch avec échec partiel, documenter quels IDs sont connus, confirmés ou indéterminés, ne pas déclarer un batch intégralement committé. Si le contrat public doit évoluer, solliciter une décision avant la modification.

## Acceptation

Matrice de routage à deux moteurs et, si supporté, deux Redis. Aucune erreur de routage silencieuse, aucune consommation du mauvais channel, aucune capability fausse et aucune parité de retry affichée sans preuve. Toutes les divergences explicites sont documentées et testées.
