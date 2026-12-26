# SolidJobs Ruby — programme de fiabilisation 0.6.1

**Statut :** DRAFT — à confronter à HEAD avant toute modification.
**Référence audit :** nicolasva/solid-jobs, commit 9da0654b6f0c46ba5917bd367a7d098bbb78fb17, version 0.6.0.
**Périmètre :** code Ruby de SolidJobs. Ni port Rust, ni SolidAI, ni SolidWorkflow.
**Langage normatif :** DOIT = exigence ; DEVRAIT = recommandation ; PEUT = option.

## 1. But

Renforcer la fiabilité des transitions, la véracité de l'observabilité et la qualité de livraison, sans réécriture du runtime ni modification implicite du protocole SolidEngine. Préserver les API documentées de SolidJobs::Task, Active Job, les Ractors, la compatibilité des enveloppes persistées, les backends Redis et SolidEngine.

Les anomalies initiales sont issues d'une lecture statique, non de tests exécutés. Copilot DOIT vérifier chaque constat sur HEAD, indiquer les différences et ne pas corriger une anomalie déjà résolue. P0 désigne un blocage de qualification proposé ; P1 une anomalie importante ; P2 une amélioration à planifier.

## 2. Documents normatifs

| Document | Périmètre | Priorité |
|---|---|---|
| [01](01-STATE-MACHINE.md) | Invariants, états, durabilité | P0 |
| [02](02-REDIS-ATOMIC-TRANSITIONS.md) | Scheduler, retry, requeue, recovery | P0/P1 |
| [03](03-SOLIDENGINE-SETTLEMENT-LEASES.md) | ACK/NACK, leases, erreurs serveur | P1 |
| [04](04-CONDUCTOR-SUPERVISION.md) | Startup, CLI runtime, quiet/stop | P0/P1 |
| [05](05-BACKEND-CONTRACT-ROUTING.md) | Routage, capabilities, sémantique métier | P1 |
| [06](06-PROTOCOL-HARDENING.md) | Validation binaire, délais, connexions | P1 |
| [07](07-RAILS-PACKAGING-CLI.md) | Gem installée, warm workers, Active Job | P0/P1 |
| [08](08-OBSERVABILITY.md) | Événements et métriques SolidTrace | P1/P2 |
| [09](09-QUALIFICATION.md) | Tests déterministes, CI, preuves de passage | P0 |
| [10](10-PERFORMANCE-ROADMAP.md) | Optimisations après qualification | Hors 0.6.1 |

## 3. Règles d'architecture

- Ne pas remplacer le runtime existant, SolidRedis, les Ractors ou le protocole natif.
- Préserver les noms publics existants, le format JSON et les identifiants. Toute extension de contrat nécessaire doit être minimale, documentée, compatible ou faire l'objet d'une décision explicite.
- Aucun retry automatique d'une mutation dont l'effet serveur est inconnu, sauf si l'opération est réellement idempotente et si cette propriété est démontrée dans le protocole.
- Distinguer réponse positive, refus certain et résultat indéterminé.
- Ne pas confondre succès du stockage, succès métier, durabilité physique et observabilité.
- N'introduire aucune dépendance lourde ou service externe sans justification et approbation.
- Ne pas affaiblir les garanties pour obtenir un benchmark favorable.
- Ne pas renommer/reformater massivement le code. Respecter les conventions existantes.
- Pas de migration automatique d'un channel entre backends. Le drain et le changement de routage restent explicites.
- Ne pas modifier le dépôt SolidEngine, ses versions de protocole ou ses garanties ; soulever une décision d'interface si nécessaire.

## 4. Séquencement

### Gate A — audit de HEAD, sans code de production

1. Relever SHA, branche, git status, version Ruby, versions dépendances, révision du serveur Rust réellement utilisé.
2. Lire README, CHANGELOG, Gemfile, gemspec, workflows, tests et code visés. Repérer les conventions AGENTS.md éventuelles.
3. Établir la matrice : identifiant exigence -> preuve fichier/lignes -> état CONFIRMED, ALREADY_FIXED, NOT_APPLICABLE, NEEDS_VALIDATION ou BLOCKED.
4. Proposer les choix nécessaires (compatibilité, capacités serveur, opérations cross-backend, versions Ruby).
5. Écrire HEAD-AUDIT.md et IMPLEMENTATION-PLAN.md dans ce dossier. Ne pas écrire de code productif ni modifier l'existant avant validation de Nicolas.

### Gate B — régressions et correctifs P0

Après approbation : tests prouvant la défaillance (rouges sur la révision auditée si reproductible), correction minimale, tests verts. Priorité aux transitions de jobs planifiés, au packaging, à la CLI et à la qualification à partir de la gem réellement construite. Un lot logique par changement. Aucun commit/push/release automatique.

### Gate C — P1

Appliquer les spécifications de settlement, supervision, routage, protocole, observabilité et retry. Ne pas implémenter d'extension de protocole sans accord. Si besoin, isoler les travaux non compatibles avec une release corrective et les classer dans le lot 0.7.0. Préserver les tests historiques.

### Gate D — qualification

Exécuter la matrice 09-QUALIFICATION.md. Produire QUALIFICATION-REPORT.md avec commandes, versions, sorties et diagnostics. Distinguer tests exécutés, ignorés, bloqués et non exécutés. Aucun verdict PASS global lorsque des gates obligatoires sont manquants.

## 5. Définition de terminé

- Toutes les exigences P0 et les P1 retenues ont une preuve associée ; les autres sont explicitement différées avec risque.
- Aucune perte de job confirmé dans le domaine de panne spécifié ; redelivery autorisée par le modèle at-least-once.
- Aucune télémétrie de confirmation sans confirmation réelle.
- Aucun worker définitivement mort et silencieusement compté comme actif.
- Les modes et capabilities exposés correspondent à ce qui est supporté.
- Gem installable hors checkout, CLI qualifiée sur Redis et SolidEngine seul, tests de panne effectivement exécutés.
- CHANGELOG/README/documentation synchronisés ; compatibilité et limites explicites.
- Rapport final séparé des résultats de benchmark. Aucun code, tag, publication ni push sans décision du mainteneur.

## 6. Documentation de sortie

- HEAD-AUDIT.md : constats et preuves actuelles.
- IMPLEMENTATION-PLAN.md : lots, dépendances, tests et décisions à valider.
- QUALIFICATION-REPORT.md : résultats réels, matrice des exigences, réserves.
- Mise à jour des docs publiques uniquement après validation des résultats.
