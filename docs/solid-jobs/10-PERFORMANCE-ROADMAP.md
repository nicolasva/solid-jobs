# SJ-PERF — roadmap après la fiabilisation 0.6.1

**Statut : PROPOSITION NON IMPLÉMENTABLE dans le lot 0.6.1 sans approbation séparée.**
Les mesures du README (sur Ruby 4.0.7, CPU pur, mémoire et débit mesurés dans des campagnes distinctes) constituent des références publiées, pas des benchmarks réexécutés ici. Ne pas confondre comparaison à un processus Sidekiq et huit processus.

## Lot 0.7.0 — contrat, routage et observabilité

- API de capacités et conformance test suite communes ; résultat de publication batch/settlement structuré si évolution publique approuvée.
- Inspection et métrique natives SolidEngine sans dépendance Redis, cohérentes avec SolidTrace.
- Support de plusieurs Redis nommés uniquement si toutes les opérations de lifecycle sont partitionnées correctement.
- Si parité de retry exige une évolution du protocole SolidEngine, écrire une spec distincte côté Rust avant implementation.
- Pagination de Catalog et IntegrityCheck ; préserver le mode audit exact en quiescence. Éviter les LRANGE/SMEMBERS massifs sur les chemins sensibles.

## Lot 0.8.0 — modèles d'exécution explicites

Proposer par job :
- execution: :ractor — travail CPU compatible Ractor ;
- execution: :thread — I/O compatible thread, borné, sans prétendre au parallélisme CPU ;
- execution: :process — isolation des jobs Rails/non-Ractor-safe ;
- execution: :auto — heuristique documentée, pas de fallback après un effet indéterminé.

Le moteur de stockage et le modèle d'exécution sont deux dimensions indépendantes. Cette API n'existe pas encore sous cette forme. Spécifier les compatibilités Redis, SolidEngine, Active Job, retry, schedule, enqueue_many, héritage task_options et limites de concurrence. Aucune conversion silencieuse de mode ; ne pas introduire une file non durable entre le claim et le sort du job. Budgets par groupe et backpressure, isolation des jobs/processus et observabilité.

Pour les warm workers : distribuer la charge en tenant compte des queues saturées, avec éventuelle affinité demandée. Évaluer round-robin, least-loaded et work stealing seulement avec une politique documentée d'ordre et d'affinité. Éviter un hash fixe par classe lorsqu'il crée des hotspots. Tester saturation, fairness, timeouts et taille du pool.

## Lot 0.9.0 — pipeline et performance

### SJ-F-01 — batch enqueue SolidEngine

La référence Ruby appelle enqueue pour chaque enveloppe. Si le protocole actuel possède un batch natif, vérifier sa granularité d'atomicité et de réponse avant utilisation. Sinon évaluer un pipeline borné côté client, avec request_ids, limites d'in-flight, resynchronisation sûre, respect de l'ordre et réponses par job. Ne pas inventer de PUSH_MANY ni modifier le serveur sans validation.

Benchmark : 1, 10, 100, 1 000 jobs par lot, payloads réalistes, succès/échec partiel, perte de réponse. Reporter jobs/s, RTT, temps CPU, allocations, RSS et latence.

### SJ-F-02 — polling

Évaluer WAIT_FOR_JOB / claim wait_ms existants selon contrat et implémentation du serveur. Passer du polling court à une attente bornée adaptative, sans affamer d'autres channels d'un même worker ni dégrader quiet/stop. Ne pas bloquer sur un channel peu actif au détriment d'un backlog ailleurs. Utiliser une politique équitable selon les poids et priorités documentés.

Mesurer CPU à vide, jobs/s, p99 de dispatch, réveils/s, nombre de connexions et délai d'arrêt ; comparer mêmes charges et garanties.

### SJ-F-03 — allocations et contention

Profiler avant de changer : JSON, envelope, serialization, instantiation, Lua, RPC et instrumentation. Réutiliser les objets immuables partageables en respectant l'isolation. Limiter les queues internes, appels réseau et allocations de frame inutiles. Ne jamais partager de manière non sûre un état mutable entre Ractors. Mesurer par workload CPU, I/O, mixed et payload volumineux.

### SJ-F-04 — recovery contrôlé

Évaluer coûts SCAN, fréquence du heartbeat et recovery ; dimensionner le travail par tick et isoler la récupération de la promotion des jobs. Préserver la sûreté de la liveness et l'oracle à quiescence.

## Lot 1.0 — critères de publication proposés

Qualification continue, stabilité des contrats externes, suite de conformance, installation et documentation, plusieurs workloads, limites publiques et preuves. Toute évolution de version est une décision de Nicolas. Ne pas annoncer un standard industriel ou une consommation énergétique sans données indépendantes adaptées.
