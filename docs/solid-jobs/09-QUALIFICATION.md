# SJ-QUAL — qualification et non-régression

**Priorité : P0.** Cette spec conditionne toute publication.

## 1. Baseline

Avant modification, relever précisément :
- SHA Git, statut, version gem et version Ruby (patchlevel), OS, architecture ;
- RubyGems/Bundler, SolidRedis et dépendances résolues ;
- version Redis, configuration persistence, nombre de processus ;
- serveur SolidEngine : SHA/tag, version protocole, binaire release, options durability, data_dir, lease_ms ;
- commande de test, durée, nombre de tests/assertions, erreurs, exclusions et skips.

Le dépôt audité contient des tests SolidEngine qui sont ignorés en l'absence de SOLID_ENGINE_BIN. Les runners dédiés ne doivent pas considérer ce skip comme une qualification réussie. Pinner et vérifier le binaire/checkout compatible ; ne pas embarquer une révision serveur arbitraire. Si le binaire exact ne peut être obtenu, noter BLOCKED et demander la référence au mainteneur.

## 2. Matrice de qualification

| Gate | Environnement et scénario | Critère |
|---|---|---|
| Q01 | Ruby 4.x + Redis réel | Tests unitaires + intégration + stress Redis existants |
| Q02 | Ruby 4.x + SolidEngine réel strict | Conformité, claim/ack, lease, retry, fencing, restart dans le domaine qualifié |
| Q03 | Ruby 4.x + SolidEngine balanced | Résultats compatibles avec la garantie de persistance documentée |
| Q04 | Ruby 4.x + SolidEngine memory | Pas de promesse de persistance lors de restart ; fonctionnement vivant |
| Q05 | Ruby 4.x + backends mixtes | Routing, config, isolation des channels, supervisor et shutdown |
| Q06 | SolidEngine-only, Redis inaccessible | Startup, jobs, CLI, instrumentation et stop sans Redis |
| Q07 | Gem réellement installée hors source | API, executable, Rails adapter, warm worker, fichiers embarqués |
| Q08 | Ruby 3.4 et autres Ruby déclarés compatibles | Matrice selon politique validée, caveats Ractor explicites |
| Q09 | Faux serveur/proxy local | Codes erreur, frames invalides, deadlines, réponse perdue |
| Q10 | Campagne Redis transitions | Fault injection scheduler/retry/requeue/recovery, oracle des états |
| Q11 | Job long + lease + stop | Pas de redelivery saine, perte de lease signalée, shutdown borné |
| Q12 | Benchmark A/B contrôlé | Pas de régression non acceptée, résultats distincts de la fiabilité |

Si la gem annonce Ruby >= 3.2, ne pas qualifier uniquement 3.4 et 4.0 en laissant croire que 3.2/3.3 ont été testés. Ajouter les versions annoncées ou demander de modifier le contrat. Les contraintes d'un runtime Ruby ne doivent pas être dissimulées par des exclusions.

## 3. Campagne de fautes

Chaque scénario doit préciser la frontière exacte (avant requête, après exécution serveur avant réponse, après effet métier avant settlement). Utiliser un proxy de test local, barrières explicites, injection contrôlée et vrais processus quand le scénario porte sur SIGKILL. Ne pas s'appuyer uniquement sur sleep pour deviner si la fenêtre critique a été atteinte.

| ID | Faute | Oracle |
|---|---|---|
| QF01 | scheduler tué avant promotion | job source récupérable |
| QF02 | réponse promotion perdue après mutation | job dans un état actif valide, pas de ghost |
| QF03 | retry/discard interrompu avant/après commit | transition valide et fence |
| QF04 | deux récupérateurs concurrents | chaque occurrence restaurée sans double état |
| QF05 | worker tué pendant exécution | lease/claim récupéré selon contrat |
| QF06 | effet métier réalisé, ACK absent | redelivery autorisée ; pas de perte de job confirmé |
| QF07 | ACK appliqué, réponse perdue | job final côté moteur, aucun ACK fictif côté Ruby |
| QF08 | token ancien après reclaim | mutation rejetée |
| QF09 | perte temporaire de keepalive | reprise si valide ; échec/unknown explicite sinon |
| QF10 | surcharge / shutting_down / internal | backoff, supervision, pas de mort silencieuse |
| QF11 | frame malformée / lecture lente | erreur bornée, socket invalidée, retour sûr |
| QF12 | crash au startup d'un second groupe | nettoyage, pas de claim orphelin créé après erreur |
| QF13 | routing channel modifié avec backlog | pas de transfert silencieux ; erreur ou drain |
| QF14 | timeout warm IPC après effet | observation indéterminée, pas de faux ACK |
| QF15 | stop avec backend inaccessible | arrêt borné ou échec explicite, pas de fausse santé |

Pour QF03/QF04, utiliser IntegrityCheck quand applicable ; étendre l'oracle des tests SolidEngine sans prétendre qu'IntegrityCheck actuel supporte déjà le moteur. Les ID confirmés doivent être distincts des ID dont la publication est indéterminée.

## 4. Tests de non-régression

- Rejouer les tâches Minitest/rake existantes (vérifier les noms sur HEAD) : test et stress, campagnes torture/soak ciblées si disponibles. Exemple de commande actuelle : bundle exec rake test ; STRESS_JOBS=2000 bundle exec rake stress.
- Ajouter des tests de conformance par backend, unitaires sans Redis pour parsing/validation, intégration avec vrai moteur, end-to-end CLI et gem.
- Tests rouges avant fix lorsque le défaut est confirmé, puis verts ; un test passé seulement sur mock ne remplace pas le test d'intégration requis.
- Tests déterministes, timeouts raisonnables, cleanup même en échec, pas d'accès à un système externe de production.
- Utiliser des assertions de counts/états/identités et non une simple absence d'exception.

## 5. CI

Séparer jobs unitaires, Redis, SolidEngine, mixed, packaging Rails et fault tests. Ajouter le build/retrieval vérifié de SolidEngine et fournir SOLID_ENGINE_BIN. Le job SolidEngine obligatoire échoue si le binaire est absent, incompatible ou si les tests prévus ne tournent pas. Les campagnes longues peuvent être programmées, mais une campagne courte de régression doit tourner sur chaque PR pertinente.

Les tests nécessitant un système d'exploitation précis sont explicitement nommés. Couvrir Linux en CI, et macOS pour Unix sockets/portabilité si annoncé. Les logs et artifacts de qualification doivent contenir les versions, seeds et tests ignorés sans secrets.

## 6. Performance et critères

Comparer avant/après sur même machine, versions, durabilité, concurrence, payload, warmup et méthode. Reporter médiane + dispersion (au moins 6 répétitions pour le benchmark de décision), p50/p95/p99 si pertinent, throughput, mémoire, CPU, allocations. Proposer seuil initial : pas de régression > 5 % de débit médian ni > 10 % p99 en régime stable hors bruit, à confirmer avec Nicolas ; si seuil dépassé, isoler la cause et justifier/faire valider le compromis de fiabilité. Ne pas bloquer un fix critique en cachant une baisse.

## 7. Format QUALIFICATION-REPORT.md

- Résumé : PASS / FAIL / BLOCKED / PARTIAL, SHA et statut.
- Matrice exigences : ID, tests, résultat observé, référence log, limites.
- Résultats de Q01–Q12, QF01–QF15 et tests historiques, réellement exécutés.
- Bugs résiduels et scénarios hors périmètre (ex. panne électrique non testée, exactly-once non garanti, mémoire volatile).
- Comparaison performances et méthode.
- Checklist release (documentation, gem installée, CI, compatibilité, version proposée).
- Aucune publication automatique. Si une gate obligatoire manque, le verdict ne peut pas être PASS global.
