# SJ-RAILS — gem réellement installée, compatibilité Rails et warm pool

**Priorité : P0 packaging ; P1 intégration et robustesse.**

Références : solid-jobs.gemspec, exe/solid-jobs, lib/solid_jobs/task.rb, app/jobs/solid_jobs_generic_executor.rb, script/warm_worker.rb, lib/solid_jobs/rails_adapter.rb, lib/active_job/queue_adapters/solid_jobs_adapter.rb, lib/solid_jobs/railtie.rb.

## SJ-G-01 — packaging (P0)

La liste spec.files auditée exclut app/jobs/solid_jobs_generic_executor.rb et script/warm_worker.rb, alors que le chemin hybride en dépend. Vérifier le manifeste HEAD et construire la gem. Solution possible : inclure les chemins requis (ou transférer les modules dans lib et proposer un exécutable gem pour le worker warm), sans casser les chemins de chargement installés.

La gem doit contenir tout code/documentation/exécutable indispensable ; retirer les références de chemin au checkout dans le runtime. Ne pas remplacer le worker Ruby par un projet externe.

**Test bloquant** : build gem, inspecter contenu, installation dans un GEM_HOME/bundle isolé, exécuter depuis un répertoire temporaire indépendant du checkout avec l'application de test, vérifier require, CLI, adapter Rails et lancement réel du warm worker. Interdire un faux positif causé par RUBYLIB ou load path pointant vers le projet source.

## SJ-G-02 — mode hybride

Le heuristic WarmPoolRouting de référence dépend du caractère shareable des arguments et de certaines variables de classe. C'est une indication, pas une preuve de compatibilité Ractor. Conserver le comportement actuel par défaut en 0.6.1 ; vérifier toutes les voies (enqueue, enqueue_many, schedule, with_options, Active Job). Documenter celles qui ne passent pas par la détection. Ne pas introduire de fallback automatique après un échec d'exécution qui pourrait répéter un effet externe.

Proposer dans 0.7/0.8, sans implémenter ici, un choix explicite per-task : ractor/thread/process/auto. Ne pas prétendre que le mode thread Redis existe déjà. Voir 10.

Vérifier que le routing hybride ne perd pas les options métier (channel, ids, retry, scheduling) ; si certaines ne peuvent être conservées, les refuser clairement ou présenter une décision de compatibilité. Tester sérialisation des valeurs JSON réellement supportées (dont valeurs non finies et références cycliques), target namespacé, arguments mutables et shareables, classes utilisant Active Record avec arguments simples, callbacks et modes Lab capture/execute.

## SJ-G-03 — warm IPC fiable

- Deadline de connect/write/read complète, taille maximale des requêtes/réponses, validation du JSON et registre de cibles autorisées en mode strict. Ne pas dépendre de socket.gets non borné.
- Socket dans un dossier privé et permissions validées ; prévenir les collisions de workers (worker_count positif, ID valide, démarrage concurrent). Ne jamais supprimer une socket d'un worker actif sans vérification.
- Refuser les requêtes inconnues proprement et préserver les autres clients. Ne pas laisser un client lent monopoliser le processus sans borne.
- Un timeout IPC n'annule pas nécessairement le job déjà lancé : classification indéterminée et politique at-least-once/idempotence. Ne pas annoncer une interruption si elle n'a pas eu lieu.
- Le redémarrage/supervision des warm workers doit être documenté ; au minimum diagnostic clair si indisponible. Ne pas introduire une supervision cachée sans décision.

Tests : chemin manquant, worker down, socket occupée, worker_count nul, request/réponse trop volumineuse, timeout, arrêt propre, isolation des réponses, cible non enregistrée en strict, tâche effectuant un effet puis timeout.

## SJ-G-04 — Active Job et charge CLI (P1)

Vérifier un vrai Rails/Active Job et ses versions supportées, pas seulement des mocks. Valider enqueue, enqueue_at, enqueue_all, provider_job_id, serialisation Active Job, échec et retry Active Job, utilisation du queue_name. Éviter les retries redondants entre Active Job et SolidJobs qui changent silencieusement la politique. Documenter les responsabilités de chaque couche.

Vérifier les options environnement/config de CLI (application Rails chargée avec le bon environnement), la prise en compte de la configuration du backend, start/quiet/TERM selon SJ-C-01. CLI seule avec un vrai SolidEngine ne doit nécessiter aucun Redis si tous les channels sont engine.

## Critères d'acceptation

Gem 0.6.x installée hors source : CLI et warm pool réellement utilisables. Aucune régression de l'API Rails documentée, pas de dépendance au checkout et limites hybrides explicites. Les tests de packaging font partie de la CI.
