# SJ-REDIS — transitions atomiques du backend Redis

**Priorité : P0 scheduler ; P1 transitions d'échec, requeue, recovery.**

## Références initiales à vérifier

- lib/solid_jobs/timer.rb : POP_DUE (ZREM) puis Publisher.publish.
- lib/solid_jobs/engine.rb, failure_policy.rb, claim.rb : programmation de retry/discard puis ACK.
- lib/solid_jobs/catalog.rb : StoredTask#requeue fait remove puis publish.
- lib/solid_jobs/recovery.rb : contrôle de liveness et restauration.
- lib/solid_jobs/publication_barrier.rb, publisher.rb : marqueurs d'ordre de publication.
- lib/solid_jobs/backends/redis.rb : retry_job et complete.

## SJ-R-01 — transfert des jobs arrivés à échéance (P0)

**Constat :** dans la référence auditée, POP_DUE retire le membre du sorted set avant la publication dans le channel. Un crash ou une erreur après ZREM et avant LPUSH peut perdre un job.

**Contrat :** pour PLANNED et RETRIES, le transfert local dans le même Redis DOIT être une transition indivisible vis-à-vis des autres clients. Le job est soit encore source, soit visible dans READY avec son identité préservée (éventuellement bloqué brièvement par la publication barrier).

**Conception proposée :**
1. Lire/sélectionner le membre éligible sans suppression destructive.
2. Calculer et valider destination, contenu, identifiant, type des clés et contraintes nécessaires avant la première écriture. Redis Lua n'offre pas de rollback des mutations déjà effectuées si une erreur survient.
3. Effectuer, dans une opération serveur bornée, la transition et les mises à jour d'index. Préserver l'ordre FIFO existant selon l'échéance et les règles actuelles, dans la mesure définie par le contrat.
4. Si nécessaire, poser un marqueur de publication récupérable à durée bornée avant visibilité du job, puis le libérer après notification. Ne pas faire dépendre la persistance du succès d'un subscriber.
5. Conserver ID, payload, tentatives/compteurs et timestamps métier ; définir queued_ms au transfert, éviter la réexécution non contractuelle des interceptors producteurs. Documenter les événements émis par promotion.
6. Si un interceptor doit absolument être exécuté lors de promotion, prévoir un état intermédiaire durable avec reprise, ou solliciter une décision de compatibilité. Ne pas enfouir une exécution Ruby arbitraire dans une opération Lua.
7. Si la destination est un backend différent, NE PAS simuler une atomicité inter-moteur. Bloquer/refuser la migration implicite et conserver la source. Une migration avec journal durable, identité idempotente, confirmation et reprise est un projet séparé.

Les scripts doivent être bornés, gérer NOSCRIPT selon le modèle existant et tenir compte du support Redis/Redis Cluster réellement déclaré (pas de promesse cross-slot). Aucun nouveau sweep destructif non borné.

**Tests :**
- SJ-R-T01 : deux schedulers concurrents sur les mêmes jobs, chaque occurrence transférée une seule fois.
- SJ-R-T02 : crash du scheduler après sélection et avant transfert, puis reprise.
- SJ-R-T03 : coupure avant exécution du script et après exécution avant réponse ; aucun ID confirmé perdu, pas de nouvel enqueue aveugle.
- SJ-R-T04 : malformed JSON/clé de type inattendu : aucune suppression destructive ; diagnostic/quarantaine selon décision.
- SJ-R-T05 : marqueur de publication, crash avant release, expiration puis exécution.
- SJ-R-T06 : job planifié d'un channel rerouté vers un autre backend : état conservé et diagnostic explicite.

## SJ-R-02 — retry et discard atomiques (P1)

**Constat :** FailurePolicy écrit le retry/discard avant complete. Un crash ou une réservation obsolète peut laisser un original CLAIMED et une copie RETRYING/DISCARDED.

**Contrat :** produire la décision métier hors script (erreur, delay, callback, enveloppe), puis la committer par comparaison des métadonnées et du token de réservation. Vérifier la présence de l'occurrence revendiquée, valider la destination, opérer ZADD ou abandon explicite + retrait du claim + métadonnées/index dans la même transition serveur. Les choix de conservation de l'index de tentatives doivent être cohérents avec la sémantique existante et testés. Ne pas faire une purge globale coûteuse des dead jobs sur le chemin critique.

Émettre les événements de transition uniquement après réponse positive. La perte d'une réponse donne INDETERMINATE : aucune répétition aveugle des callbacks ou écritures. Les callbacks applicatifs ne deviennent pas exactly-once.

Tester : Retry/Dead/Drop, token périmé, double tentative de settlement, crash avant/après transition, réponse perdue, erreurs d'interceptor/callback, réexécution après recovery et limites de rétention.

## SJ-R-03 — requeue manuel (P1)

StoredTask#requeue doit conditionner la nouvelle publication au retrait confirmé de la bonne occurrence. Pour une transition dans le même Redis, utiliser un script atomique avec vérification de la source ; une concurrence avec Timer ou un autre opérateur ne doit pas créer de job fantôme. requeue_all par lots bornés. Une destination cross-backend doit être refusée ou faire l'objet d'une migration explicitement validée. Conserver le format de retour public si possible, documenter toute exception.

## SJ-R-04 — recovery et robustesse (P1)

Vérifier la course entre premier heartbeat et début des claims, l'identité du node, les heartbeat obsolètes et la restauration concurrente. Le premier heartbeat / enregistrement de liveness doit précéder les claims Redis, ou une preuve équivalente doit empêcher une récupération prématurée. Définir les hypothèses relatives au TTL, pause VM, partitions et horloges. Ne jamais prétendre empêcher tout double effet après partition.

Ne pas supprimer une liste de claims ou ses métadonnées de manière à effacer une nouvelle réservation vivante. Opérations de restauration idempotentes, conditionnées à l'identité/époque pertinente. Vérifier cjson.decode et autres erreurs avant des écritures destructives.

Tests : deux récupérateurs, startup concurrent, heartbeat retardé, timeout réseau, claim rejoué, stale ACK, ancienne identité, job invalide, réconciliation finale à quiescence.

## Critères d'acceptation

- SJ-INV-01/02/03/05/06 vérifiés dans la matrice applicable.
- Tests existants de scheduler, retry, recovery et intégrité conservés.
- Les scénarios de perte de réponse explicitent si la transition a été exécutée.
- Aucun appel au moteur Rust nécessaire dans un script Redis.
- Pas de changement silencieux de garantie pour reliable_fetch désactivé : limites documentées et testées séparément.
