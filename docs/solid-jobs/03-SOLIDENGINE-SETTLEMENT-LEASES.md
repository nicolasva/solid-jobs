# SJ-ENGINE — settlement, leases et résilience client

**Priorité : P1.** Concernant uniquement l'adapter Ruby et ses workers.

Références : lib/solid_jobs/backends/worker.rb (perform, handle_failure, settle, start_keepalive, next_claim), lib/solid_jobs/backends/solid_engine.rb ; test/solid_engine_reliability_test.rb.

## SJ-E-01 — confirmation de settlement

Dans 0.6.0, settle absorbe certaines erreurs, mais l'appelant émet acknowledged/retry_scheduled/dead et peut compter l'exécution comme acquittée.

Introduire un résultat interne explicite et exhaustif :
- CONFIRMED : réponse positive validée par l'adapter.
- STALE : le backend a rejeté le token.
- REJECTED : erreur serveur définitive, clairement interprétée selon le contrat.
- UNKNOWN : coupure, timeout ou erreur protocole après émission potentielle de la mutation.

Les API publiques existantes (ack, retry_job, fail_job, etc.) peuvent continuer à renvoyer true ou lever une exception ; la classification interne ne doit pas introduire une rupture impromptue. Les événements et compteurs de confirmation ne sont émis qu'en CONFIRMED. Distinguer job exécuté, effet métier réussi, settlement confirmé et redelivery probable. UNKNOWN n'autorise pas une compensation ou un ACK aveugle.

Si le serveur a bien committé mais que la réponse a été perdue, l'absence d'ACK confirmé côté Ruby est correcte. Si la mutation n'a pas eu lieu, laisser le moteur gérer les leases et le retry selon son contrat. Une éventuelle réconciliation de GET_JOB ne suffit pas à prouver qu'une réservation particulière a été acquittée si le protocole n'expose pas cette preuve.

Tests : ACK confirmé, refus stale, coupure avant ACK, ACK appliqué mais réponse perdue, NACK/déplacement DEAD confirmés ou indéterminés ; vérifier états moteur ET événements Ruby, pas uniquement la survie du processus.

## SJ-E-02 — keepalive et perte de lease

- Renouveler à intervalles bornés en utilisant une horloge monotone pour les deadlines locales ; ne pas supposer que le timestamp brut du serveur est une horloge monotone locale.
- Calculer la marge par rapport à la durée accordée, avec des timeouts réseau plus courts que la marge. Une erreur transitoire peut entraîner des tentatives de prolongation bornées avec backoff/jitter seulement si la réservation est encore valide et le contrat du serveur l'autorise.
- Ne pas réutiliser un token après rejet stale. Un échec indéterminé ne prouve ni prolongation ni expiration.
- Signaler LOST ou UNCERTAIN avec job_id, reservation_id, backend, worker. Ne pas promettre l'annulation d'un effet externe déjà exécuté.
- Exposer au task context une information coopérative lorsque compatible, sans tuer arbitrairement un thread au milieu d'un effet. La stratégie d'interruption éventuelle est une décision de mainteneur.
- Coordonner keepalive et settlement : aucune extension ne doit survivre au settlement confirmé ; pas de deadlock entre mutex du client et join. Couvrir les courses extension/ACK, stop et fermeture de socket. Toutes les opérations réseau et join ont des bornes.
- Si une exécution est longue par rapport à lease_ms, éviter la redelivery en régime sain. En panne, accepter la redelivery et ne jamais déclarer une confirmation non obtenue.

Tests : job supérieur à deux leases, erreur transitoire avant marge puis reprise, partition durable, token stale, ACK concurrent à extension, disparition du serveur, arrêt propre sous réseau bloqué, absence de fuite threads/sockets.

## SJ-E-03 — erreurs serveur et backpressure

Classer les codes réels du moteur après vérification de sa révision :
- overloaded : backoff borné avec jitter, retry des futures opérations de claim, pas de boucle chaude ni disparition silencieuse de worker ; ne pas bloquer inutilement les autres channels.
- shutting_down : worker en attente/reconnexion ou arrêt ordonné selon état du conductor.
- internal : diagnostic, réessai borné lorsque sûr ou remontée à la supervision ; ne pas transformer une mutation inconnue en succès.
- bad_request/payload_too_large : erreur de configuration/données, pas de retry infini.
- not_found/invalid_state/stale_reservation : interpréter par opération ; ne pas traiter arbitrairement tous ces codes comme ACK.

Si une erreur survient avant exécution d'un claim, ne pas rejouer le même appel de mutation automatiquement. Dans le cas ambigu, le job éventuellement réservé par le premier appel reste soumis au lease. Backoff et supervision doivent empêcher une accumulation démesurée de réservations indéterminées ; documenter les limites imposées par le protocole.

Tests : erreurs injectées sur CLAIM, ACK, NACK et EXTEND_LEASE ; succès après surcharge, stop pendant backoff, aucun spin, progression d'un autre channel, limite de budget.

## SJ-E-04 — décision retry

Appliquer la sémantique convenue dans 05. Ne pas inventer une valeur de first_failed_ms côté Ruby si le moteur ne la conserve pas. Ne pas confondre attempt serveur (claims compris) et failure_count métier. Si une parité exige la modification de payload par NACK ou un nouveau champ serveur, classer comme évolution de protocole et demander approbation au lieu de changer silencieusement le moteur.

## Acceptation

Tous les événements de confirmation concordent avec les résultats reçus. En cas de perte de connexion, l'état final est retrouvé dans la durée/conditions compatibles avec le lease et le modèle de retry. Le mode strict est qualifié avec un vrai binaire ; le mode memory ne reçoit pas de promesse de survie au restart.
