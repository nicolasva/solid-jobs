# SJ-CONDUCTOR — démarrage, supervision, quiet et arrêt

**Priorité : P0 pour CLI ; P1 pour supervision et cohérence de cycle de vie.**
Références : lib/solid_jobs/conductor.rb, startup_barrier.rb, engine.rb, console.rb.

## SJ-C-01 — interface de contrôle CLI (P0)

Dans le commit audité Console#wait_for_shutdown appelle Conductor#remote_signal après un private. Vérifier la visibilité effective sur HEAD et reproduire avec un vrai sous-processus CLI. Rendre l'interface de contrôle réellement accessible à Console (public ou abstraction dédiée). Le chemin SolidEngine-only ne doit jamais contacter Redis par défaut pour le contrôle.

- En mode Redis : préserver les contrôles historiques lorsqu'ils sont supportés.
- En mode SolidEngine-only : les signaux locaux INT/TERM/TSTP doivent fonctionner sans Redis ; exposer l'indisponibilité du contrôle distant Redis, ou un mécanisme natif existant après validation.
- Une panne temporaire du backend de contrôle ne doit pas masquer les signaux locaux ou faire tomber la CLI de façon silencieuse.
- Installer/retirer les handlers et nettoyer tous les composants dans les scénarios d'échec. Ne pas appeler stop indéfiniment depuis un handler de signal.
- Test : démarrage, attente supérieure à l'intervalle de polling, quiet, TERM propre ; avec Redis puis avec SolidEngine seul et adresse Redis volontairement indisponible.

## SJ-C-02 — démarrage transactionnel des composants (P1)

La startup barrier doit couvrir la préparation complète des groupes de workers. Ne pas autoriser les workers à commencer si un composant indispensable ne peut démarrer. Vérifier les connexions réelles (la création lazy d'un adapter ne constitue pas un PING). En cas de démarrage partiel, envoyer abort/stop à tous les composants déjà créés, attendre avec une borne, remonter la cause et nettoyer les ressources.

Liveness : enregistrer le node Redis avant sa première réservation ; pas de faux dead node au startup. SolidEngine uniquement ne nécessite pas un heartbeat Redis. Définir readiness séparément de running : une instance lancée mais sans backend utilisable n'est pas prête.

Tester : endpoint inexistant, un groupe invalide après un groupe valide, délai au boot, erreur de callback startup, annulation et start/stop/start. Aucun worker orphelin et aucune nouvelle réservation après échec annoncé, sous réserve documentée d'un appel distant déjà engagé.

## SJ-C-03 — supervision runtime (P1)

Détecter l'arrêt inattendu d'un Ractor/thread, du scheduler ou du heartbeat. Au minimum notifier une dégradation visible et sortir de façon contrôlée avec code non nul si une reprise sûre n'existe pas. Un redémarrage local PEUT être implémenté si la réservation précédente est récupérable et si le groupe possède une identité distincte.

- Pas de boucle de restart illimitée : budget, backoff, seuil d'échec et diagnostic.
- Aucun Ractor mort considéré comme vivant dans running?/readiness/metrics.
- Lors d'un remplacement, fencing et recovery restent valides ; ne jamais recréer une identité de propriétaire pouvant acquitter une réservation obsolète.
- Une surcharge serveur transitoire ne déclenche pas nécessairement le redémarrage du worker (voir SJ-E-03).
- Les workers s'identifient par node/backend/group/worker, éviter les collisions du même index local.
- Ne pas promettre un redémarrage local d'un Ractor bloqué par un deadlock global de la VM ; le superviseur externe reste nécessaire dans ce cas.

Tester : exception non gérée worker, scheduler mort, heartbeat mort, mode thread et Ractor, épuisement du budget, pas de perte de claim récupérable.

## SJ-C-04 — quiet et shutdown cohérents (P1)

Après quiet effectif, aucune nouvelle réservation n'est initiée. Une requête en vol avant quiet doit être traitée selon le contrat (finir ou remettre en file/laisser expirer en évitant les effets non nécessaires). Après stop, terminer in-flight dans un délai global documenté, arrêter les renouvellements après settlement ou abandon sûr, fermer les clients, produire les résultats en distinguant arrêt normal et abandon.

Vérifier que les deadlines ne sont pas multipliées sans borne par le nombre de workers et STOP_RESENDS. Si une unité ne peut être jointe/arrêtée, l'indiquer explicitement, empêcher un second start chevauchant cette unité ou faire sortir le processus. Un abandon de Ractor n'est pas une preuve d'arrêt.

Tests : arrêt à vide, job long, ACK lent, backend bloqué, erreurs de threads, signal double, quiet pendant claim, stop mixte, stress de plusieurs cycles. Mesurer wall-clock et invariants, fixer une marge adaptée à CI.

## SJ-C-05 — versions Ruby

La référence documente un défaut du runtime Ruby 3.4 en multi-Ractor. Vérifier sur HEAD la politique de support pour les modes Redis ET SolidEngine-only ; ne pas contourner en désactivant silencieusement le parallélisme. Mettre avertissement clair, CI et documentation en cohérence avec required_ruby_version. Toute hausse de Ruby minimum nécessite l'accord de Nicolas.
