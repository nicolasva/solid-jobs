# SJ-STATE — contrat de fiabilité et invariants

**Priorité : P0.** Dépendance de toutes les autres specs.

## 1. États et événements

Décrire séparément le stockage et l'exécution :
- READY, SCHEDULED/RETRYING, CLAIMED, COMPLETED (ou ACKED logiquement si suppression), DEAD/DISCARDED, CANCELLED si supporté.
- Un résultat métier peut précéder la confirmation du backend ; l'événement job.completed ne prouve pas l'ACK.
- Un client peut observer une transition comme INDETERMINATE après perte de réponse. Cet état d'observation n'est pas nécessairement un nouvel état persisté.
- Une publication acceptée par le backend n'est durable face à la perte de données que selon sa configuration de persistance.
- Pour Redis, le registre d'ACK peut être externe dans les tests ; ne pas imposer un historique persistant illimité en production.

## 2. Garanties

| ID | Invariant |
|---|---|
| SJ-INV-01 | Un job dont la soumission est confirmée et durable dans le scénario considéré ne disparaît pas sans état terminal légitime. |
| SJ-INV-02 | Le claim et l'acquittement concernent exactement la réservation identifiée ; un token obsolète ne peut modifier la nouvelle réservation. |
| SJ-INV-03 | Une transition interne atomique ne laisse pas deux états actifs contradictoires pour la même occurrence logique du job. Les duplications de soumission indépendantes (Redis sans dedup) sont hors de cet invariant. |
| SJ-INV-04 | Au crash après effet externe mais avant ACK, la redelivery est autorisée : aucune promesse exactly-once. L'application doit assurer l'idempotence de ses effets. |
| SJ-INV-05 | Le scheduler ne perd pas un job entre état planifié et file prête ; le même état logique existe avant ou après toute interruption. |
| SJ-INV-06 | job.acknowledged est émis uniquement après confirmation positive de l'opération correspondante. Un timeout n'est pas un ACK, ni une preuve de rejet. |
| SJ-INV-07 | Le nombre de réservations locales simultanées ne dépasse pas le nombre de workers autorisés ; documenter toute réservation détachée lors d'un crash. |
| SJ-INV-08 | Le routing préserve le backend et le channel attendus par l'identité du job. Aucun fallback silencieux vers un autre moteur. |
| SJ-INV-09 | Un job malformé ne doit pas faire disparaître silencieusement des jobs valides ni faire tourner une boucle de crash ; traitement explicite, quarantaine ou échec de démarrage documenté. |
| SJ-INV-10 | Une politique de retry déclarée est appliquée conformément au contrat du backend ; les différences de capacités sont déclarées avant exécution. |

## 3. Frontières de panne

Définir la couverture par scénario : crash du worker, du scheduler, coupure réseau avant/après mutation, restart strict, balanced, memory, Redis configuré pour persistance appropriée, perte totale de stockage. Ne pas extrapoler un crash processus à une panne machine ou une coupure électrique.

Pour le mode memory, la perte lors du restart serveur est une limite attendue, à tester séparément. Pour balanced, ne pas annoncer un RPO nul sans preuve du contrat engine et de la configuration réelle. Pour strict, qualifier précisément la frontière de confirmation durable selon le serveur utilisé.

## 4. Oracle de tests

Conserver un ensemble des IDs confirmés (et séparément les IDs indéterminés), des états observés dans chaque collection, des réservations et des effets métier enregistrés de manière durable. Au point de quiescence :

- aucun ID confirmé manquant hors cas documentés ;
- aucune réservation orpheline non récupérable ;
- aucune double transition terminale incompatible ;
- aucun index invalide ;
- chaque ACK observé correspond à une confirmation réelle ;
- distinguer doublon d'effet métier autorisé et duplication illégitime de l'état de stockage.

Les checks effectués en concurrence ne doivent pas prétendre constituer un snapshot atomique global. Qualifier les scans à quiescence, ou fournir une méthode de snapshot démontrée.

## 5. Exigences de preuve

Pour chaque test, noter état initial, action, point d'injection, état final attendu, oracle, borne temporelle et condition d'échec. Ne pas remplacer un test de panne déterministe par un simple sleep ou un benchmark.
