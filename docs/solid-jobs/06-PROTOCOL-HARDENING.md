# SJ-PROTOCOL — durcissement du client binaire Ruby

**Priorité : P1.** Référence : lib/solid_jobs/backends/solid_engine.rb, notamment call, read_response, read_exact, write_frame, connect. Aucun changement de wire protocol dans le lot correctif.

## SJ-P-01 — validation des frames

- Lire un header complet de taille fixe. Valider magic, version supportée, flags autorisés, request_id et opcode attendu selon la spécification effective du serveur.
- Valider longueur du body AVANT allocation/lecture : maximum de frame compatible avec le serveur, bornes spécifiques par type, CRC complet, aucune lecture au-delà du buffer. Valider les structures et champs de longueur imbriqués (dont le payload CLAIM, réponse ERROR, PUSH, GET_JOB et STATS). Refuser champ obligatoire manquant ou type incohérent.
- Le maximum doit provenir d'une limite annoncée/documentée et validée contre la révision serveur. Si une valeur divergente est nécessaire, en faire un paramètre borné compatible, jamais une constante arbitraire qui casse les payloads valides.
- Détecter JSON malformé ou enveloppe incorrecte ; diagnostic limité sans journaliser tout le payload ; appliquer la stratégie de job malformé de SJ-INV-09. Si une réservation a été créée mais que son résultat est illisible, la traiter comme incertaine et laisser le mécanisme serveur gérer sa reprise.
- Valider les types, domaines des entiers, UUID, valeurs de délai, channel IDs, priority et max_attempts avant pack. Ne pas tolérer silencieusement les dépassements ou valeurs non finies.
- Toute erreur de framing pouvant désynchroniser la connexion invalide et ferme la socket avant toute requête suivante. Une réponse métier valide de type ERROR ne signifie pas automatiquement une corruption de framing.

## SJ-P-02 — budget temporel global

Une requête normale doit posséder une deadline basée sur CLOCK_MONOTONIC, couvrant connexion, attente du verrou lorsque cela est nécessaire, écriture partielle, header, body, checksum et validation. wait_ms demandé au serveur doit être pris en compte dans le budget, avec marge documentée. Ne pas renouveler un timeout complet à chaque fragment. Les appels réseau keepalive et les opérations terminales doivent pouvoir cesser dans une borne compatible avec la lease et shutdown.

Implémentation compatible avec la version Ruby minimale retenue : préférer primitives réseau non bloquantes avec deadline ou API de timeout éprouvées, sans Timeout.timeout arbitraire qui laisse une socket partagée dans un état incohérent. Fermer la connexion sur timeout ou corruption. Synchroniser les accès et la libération de ressources.

## SJ-P-03 — stratégie de retry protocolaire

Autoriser le retry automatique seulement pour les lectures réellement idempotentes, dans un budget global borné. Valeurs proposées : ping, get_job, stats, à vérifier avec le protocole. Les mutations (push, claim, ack, nack, extend, cancel) suivent la classification SJ-E-01 et le contrat de chaque opcode. Ne pas rejouer une mutation ambiguë simplement parce que la reconnexion a réussi.

## SJ-P-04 — frontière de confiance

- Unix socket : dossier privé, permissions appropriées et contrôle de l'endpoint, pas de socket publique par défaut.
- TCP : documenter qu'une liaison non authentifiée/non chiffrée n'est pas destinée à un réseau non fiable. Le chiffrement/authentification natifs ne sont pas présumés disponibles. Un transport sécurisé doit être une décision coordonnée avec SolidEngine.
- Ne pas inclure payloads, arguments, URLs avec secrets ou contenu détaillé de la réponse dans les logs par défaut.
- Validation des enveloppes et des cibles exécutables : privilégier un registre explicite de classes/services de jobs enregistrés ou une vérification d'appartenance au contrat SolidJobs::Task. Conserver l'adapter Active Job fonctionnel. Respecter les options et usages existants ; si l'activation par défaut d'une allowlist est incompatible, proposer un mode strict opt-in, puis migration documentée. Ne pas faire d'une simple validation de classe une promesse de sandbox.

## Tests et critères

- SJ-P-T01 : header tronqué, mauvaise version/magic, mauvais ID/opcode/flags, CRC erroné, taille hors limite.
- SJ-P-T02 : body tronqué, longueurs incohérentes, erreur serveur mal encodée, JSON invalide, réponse vide non valide.
- SJ-P-T03 : envoi fragmenté lent, lecture bloquée, écriture bloquée, connexion interrompue ; budget global respecté.
- SJ-P-T04 : nouvelle requête après erreur protocole, sur connexion neuve ; aucune réponse précédente attribuée à une nouvelle opération.
- SJ-P-T05 : fuzz déterministe de petites frames et frontières de taille, pas d'allocation non bornée, pas de hang, erreur contrôlée.
- SJ-P-T06 : opérations valides avec vrai serveur, Unix socket et TCP, comportement inchangé et absence de retry de mutation non prouvé.
- SJ-P-T07 : arguments invalides, cible de job inconnue/non autorisée, diagnostic sans données sensibles.

Utiliser fixtures locales, faux serveurs de test et environnement isolé. Pas de test réseau contre un système tiers.
