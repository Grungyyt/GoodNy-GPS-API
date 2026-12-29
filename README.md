# GoodNy GPS API

API HTTP (Hono) qui répartit des enregistrements JSON et des **signalements communautaires**
entre deux serveurs Neon Postgres. La répartition est déterministe : un hachage FNV-1a de
l’identifiant choisit le serveur, donc le même identifiant tombe toujours sur le même
serveur, sans table d’annuaire.

Le même code de routes tourne :

- en **Node.js** (`pg`, pool de connexions) pour le développement et un hébergement longue
  durée ;
- en **Cloudflare Worker** (`@neondatabase/serverless`, requêtes HTTP) pour le site public.

| Shard | Projet Neon | Branche | Variables locales |
| --- | --- | --- | --- |
| `shard-1` | `muddy-silence-08456421` | `production` | `.env.local` |
| `shard-2` | `green-wildflower-79069269` | `production` | `.env.shard2.local` |

## Fonctionnement

- **Driver Node** : `pg` (node-postgres). Un pool de 5 connexions est créé au démarrage pour
  chaque serveur Neon et réutilisé par toutes les requêtes. Les migrations utilisent la
  connexion directe non poolée (`DATABASE_URL_UNPOOLED`), comme recommandé par Neon.
- **Driver Worker** : `@neondatabase/serverless` en HTTP, sans pool ni `pg`. Le Worker
  réutilise les mêmes routes que le serveur Node.
- **Schéma** : chaque serveur contient les tables `records` (`id`, `kind`, `payload` JSONB,
  `created_at`, `updated_at`), `reports` (`id`, `type`, `lat`, `lng`, `area`,
  `confirmations`, `created_at`, `updated_at`, `expires_at`), `presences` (`id`, `mood`,
  `lat`, `lng`, `created_at`, `updated_at`, `expires_at`), `rate_limits` (`bucket`,
  `window_start`, `count`, `updated_at`) et `schema_migrations`. Les migrations SQL sont
  dans `migrations/`.
- **Répartition** : `POST /records` et `POST /reports` hachent l’identifiant et écrivent sur
  un seul serveur. Les lectures et suppressions par identifiant visent le même serveur.
  `GET /records` et `GET /reports` interrogent les deux serveurs puis fusionnent les
  résultats.
- **Signalements 24 h** : `expires_at = created_at + 24 h`, fixe ; une confirmation n’allonge
  jamais la durée. Les signalements expirés sont ignorés par `GET /reports`, purgés à chaque
  `GET`/`POST /reports`, au démarrage de l’API Node et toutes les 5 minutes par un minuteur
  Node. Confirmer ou supprimer un signalement expiré renvoie `404` et supprime la ligne.
- **Personnes à proximité** : présence éphémère et anonyme. `POST /presence` enregistre
  un identifiant `presence-<uuid>`, l’humeur (`happy`, `chill`, `speedy`, `star`) et la
  position **précise à 6 décimales** (environ 10 cm) ; `expires_at = now() + 5 minutes`,
  repoussé à chaque battement de cœur. `GET /presence` renvoie les présences actives dans
  un rayon (3 km par défaut, 100 m à 10 km), triées par distance, 50 maximum, sans
  l’identifiant `exclude` (soi-même). `DELETE /presence/:id` retire la présence. Les
  présences expirées sont purgées à chaque lecture ou écriture et par le minuteur Node.
- **WebSocket temps réel** : `WS /ws/presence` (même Worker et même port que l’API). Le
  client envoie `{ "type": "update", "id", "mood", "lat", "lng", "radius"? }` toutes
  les 2 s ; le serveur enregistre la présence dans Neon (si la position ou l’humeur change,
  sinon au moins toutes les 25 s) et répond aussitôt `{ "type": "nearby", "count",
  "radius", "ttlSeconds", "presences" }`. `{ "type": "leave", "id" }` et la fermeture du
  socket retirent la présence. Messages limités à 512 octets, 12 messages en réserve et
  1,5 par seconde en continu. Les origines non autorisées sont refusées (`403`).
- **Limite de débit** : compteurs partagés dans la table `rate_limits` des Neon, une ligne
  par IP hachée (SHA-256) et par type d’action : lecture `120` requêtes/min, création
  `15` requêtes/5 min, confirmation, retrait, présence ou retrait de présence `60`
  requêtes/min. Au-delà, la réponse est
  `429` avec `Retry-After` et les en-têtes `RateLimit-Limit`, `RateLimit-Remaining` et
  `RateLimit-Reset`. Les IPv6 sont regroupées par préfixe `/64`. Le Worker lit
  `CF-Connecting-IP` et le serveur Node lit l’adresse de la socket, sans faire confiance
  aux en-têtes de proxy. Si le compteur est indisponible, l’API répond `503`. Les lignes
  de plus d’une heure sont purgées au plus une fois par minute et par instance.
- **Validation renforcée** : les corps JSON doivent être déclarés `application/json` et
  sont limités à 4 Ko pour les signalements et 64 Ko pour les enregistrements. Les champs
  inconnus et les caractères de contrôle sont refusés ; `area` est ramenée à 160
  caractères au maximum ; les identifiants de signalement doivent avoir le format
  `report-<uuid>`.
- **CORS** : les requêtes navigateur sont acceptées depuis le domaine personnalisé
  `https://goodny.vth-mc.fr`, le site GitHub Pages `grungyyt.github.io`, les aperçus
  Freebuff (`goodny-gps-*.freebuff.site`) et le développement local (`localhost`).
- **Résilience** : `GET /health` teste les deux bases, renvoie le nombre de signalements
  actifs et `503` si l’une ne répond pas.

## Configuration Neon

Le dossier est lié au projet `muddy-silence-08456421` (`.neon`). La politique `neon.ts`
est commune aux deux projets ; Postgres est fourni sur chaque branche.

```bash
# Shard 1 (déjà lié par `neon init -y --org-id org-wild-wind-04688916
# --project-id muddy-silence-08456421 --branch production --services postgres`)
npx neon@latest deploy

# Shard 2 : même politique, sans écraser .env.local du shard 1
npx neon@latest deploy --project-id green-wildflower-79069269 --branch production --no-env-pull
npx neon@latest env pull --project-id green-wildflower-79069269 --branch production --file .env.shard2.local

# Installer, migrer les deux bases, compiler et lancer
npm install
npm run migrate
npm run build
npm start
```

Variables lues par l’API :

| Variable | Rôle |
| --- | --- |
| `DATABASE_URL` dans `.env.local` | Connexion poolée du shard 1 |
| `DATABASE_URL_UNPOOLED` dans `.env.local` | Connexion directe du shard 1 (migrations) |
| `DATABASE_URL` dans `.env.shard2.local` | Connexion poolée du shard 2 |
| `DATABASE_URL_UNPOOLED` dans `.env.shard2.local` | Connexion directe du shard 2 (migrations) |
| `SHARD_1_DATABASE_URL`, `SHARD_2_DATABASE_URL` | Remplacent les fichiers pour un déploiement hébergé (obligatoires pour le Worker) |
| `SHARD_1_PROJECT_ID`, `SHARD_2_PROJECT_ID` | Identifiants affichés par l’API (valeurs par défaut : les deux projets) |
| `PORT` | Port HTTP (8787 par défaut) |

`.env.local`, `.env.shard2.local`, `.neon`, `dist/`, `dist-worker/`, `.secret-*` et
`.site-id` ne sont pas versionnés. `.env.example` documente les variables.

## Endpoints

| Méthode | Chemin | Description |
| --- | --- | --- |
| `GET` | `/` | Nom de l’API, TTL et liste des routes |
| `GET` | `/health` | État, latence, nombre d’enregistrements et de signalements actifs des deux shards |
| `GET` | `/shards` | Stratégie et état des shards |
| `POST` | `/records` | Crée un enregistrement sur le shard calculé depuis son `id` |
| `GET` | `/records/:id` | Lit un enregistrement sur son shard |
| `GET` | `/records?limit=50` | Fusionne les enregistrements des shards (limite 1 à 200) |
| `DELETE` | `/records/:id` | Supprime un enregistrement sur son shard |
| `GET` | `/reports?limit=200` | Fusionne les signalements actifs des deux shards (limite 1 à 200), les plus récents d’abord |
| `POST` | `/reports` | Crée un signalement 24 h (identifiant `report-<uuid>`) |
| `POST` | `/reports/:id/confirm` | Incrémente les confirmations sans changer `expiresAt` |
| `DELETE` | `/reports/:id` | Supprime un signalement sur son shard |
| `POST` | `/presence` | Crée ou renouvelle une présence 5 min (position précise à 6 décimales) |
| `GET` | `/presence?lat=&lng=&radius=&exclude=` | Liste les présences actives autour d’un point |
| `DELETE` | `/presence/:id` | Retire une présence |
| `WS` | `/ws/presence` | WebSocket temps réel : `update` puis `nearby`, `leave` |

### Enregistrements

`POST /records` accepte `{ "id"?: string, "kind"?: string, "payload"?: any }`. Sans `id`,
un UUID est généré. La réponse `201` contient l’enregistrement et `shard` :

```json
{
  "id": "demo-1",
  "kind": "report",
  "payload": { "lat": 48.8566, "lng": 2.3522 },
  "createdAt": "2026-12-28T00:00:00.000Z",
  "updatedAt": "2026-12-28T00:00:00.000Z",
  "shard": { "name": "shard-1", "projectId": "muddy-silence-08456421" }
}
```

Un identifiant déjà présent renvoie `409`. `GET /records/:id` et `DELETE /records/:id`
renvoient `404` si l’enregistrement n’existe pas sur le shard assigné.

### Signalements

`POST /reports` accepte `{ "type": "jam" | "police" | "accident" | "hazard" | "construction" | "closure" | "pothole" | "fuel", "lat": number, "lng": number, "area"?: string }` (les identifiants de `src/data/reports.ts` : trafic, police, accident, danger, travaux, route barrée, nid-de-poule, carburant).
Les coordonnées sont validées (`-90..90`, `-180..180`) et `area` est limitée à 160
caractères. Réponse `201` :

```json
{
  "report": {
    "id": "report-2f0c9a1e-7b3d-4a5e-9c1f-1234567890ab",
    "type": "pothole",
    "lat": 48.8566,
    "lng": 2.3522,
    "area": "Rue de Rivoli",
    "confirmations": 1,
    "createdAt": "2026-12-28T15:00:00.000Z",
    "updatedAt": "2026-12-28T15:00:00.000Z",
    "expiresAt": "2026-12-29T15:00:00.000Z",
    "shard": { "name": "shard-1", "projectId": "muddy-silence-08456421" }
  }
}
```

`POST /reports/:id/confirm` renvoie le signalement avec `confirmations` incrémenté.
`DELETE /reports/:id` renvoie `{ "deleted": true, "id": "...", "shard": { ... } }`. Un
signalement expiré ou inconnu renvoie `404` (`Report introuvable ou expiré.`). Un corps
invalide renvoie `400`, `413` ou `415`, et un dépassement de limite renvoie `429`.

```bash
curl -s http://localhost:8787/health
curl -s -X POST http://localhost:8787/reports \
  -H 'Content-Type: application/json' \
  -d '{"type":"pothole","lat":48.8566,"lng":2.3522,"area":"Rue de Rivoli"}'
curl -s 'http://localhost:8787/reports?limit=200'
curl -s -X POST http://localhost:8787/reports/<id>/confirm
curl -s -X DELETE http://localhost:8787/reports/<id>
```

## Déploiement Cloudflare Worker (Sites)

L’API publique du site GitHub Pages est déployée sur Freebuff Sites (environnement
`production`) : <https://goodny-gps-api-cyvq2o.freebuff.site>. Le site utilise
`VITE_REPORTS_API_URL` si elle est définie (fichier local `.env.production`, non versionné),
sinon cette URL publique par défaut.

```bash
npm run build:worker   # bundle dist-worker/worker.js (esbuild)
```

Le manifeste `site-manifest.json` pointe sur `dist-worker/worker.js`. Les secrets
`SHARD_1_DATABASE_URL` et `SHARD_2_DATABASE_URL` sont définis dans les réglages Sites de
l’environnement `production` (jamais dans le dépôt). Le déploiement Sites se fait ensuite avec
ce manifeste. L’environnement `production` du site API est publié.

## Vérification effectuée

- `npm run migrate` : `001_create_records.sql`, `002_create_reports.sql`,
  `003_create_rate_limits.sql` et `004_create_presences.sql` appliqués sur `shard-1` et
  `shard-2`.
- `npm run build` (Node) et `npm run build:worker` (Worker) : OK.
- `GET /health` sur le Worker public de production : `200`, `shard-1` et `shard-2` en `status: "ok"`.
- Test réel Worker + Neon : création `201` (shard 1, TTL 24 h), liste `200`, confirmation
  `200` (`confirmations: 2`, `expiresAt` inchangé), suppression `200`, puis `404`.
- Test réel API Node + Neon de la protection : création/confirmation/suppression OK ;
  corps non JSON `415`, corps trop gros `413`, JSON invalide, champ inconnu, `area` trop
  longue ou avec caractère de contrôle, coordonnées invalides et identifiant invalide `400` ;
  15 créations sous la limite puis 16e en `429` avec `Retry-After`, lecture toujours `200`.
- Test réel API Node + Neon : création, confirmation, validation `400`, suppression
  `200`/`404`/`404`, signal expiré exclu de la liste, confirmation expirée `404` et ligne
  supprimée, aucun signalement de test restant.
- `build:worker` et le Worker ont été testés hors Cloudflare avec le pilote HTTP Neon, puis
  en ligne sur l’URL preview.

### Présence

`POST /presence` accepte `{ "id": "presence-<uuid>", "mood": "happy" | "chill" | "speedy" | "star", "lat": number, "lng": number }`. La position est conservée avec 6 décimales (environ 10 cm) avant stockage. Réponse `200` : `{ "presence": { ... }, "ttlSeconds": 300 }`.
`GET /presence?lat=&lng=&radius=&exclude=` renvoie `{ "count", "radius", "ttlSeconds", "presences": [{ "id", "mood", "lat", "lng", "updatedAt", "expiresAt", "distanceMeters" }] }`. `DELETE /presence/:id` renvoie `{ "deleted": true, "id": "...", "shard": {...} }` ou `404`. En WebSocket, `WS /ws/presence` accepte `{ "type": "update", "id", "mood", "lat", "lng", "radius"? }` et répond `{ "type": "nearby", ... }` (même format que `GET /presence`) ; `{ "type": "leave", "id" }` répond `{ "type": "left", "id" }`.

```bash
curl -s -X POST http://localhost:8787/presence \
  -H 'Content-Type: application/json' \
  -d '{"id":"presence-2f0c9a1e-7b3d-4a5e-9c1f-1234567890ab","mood":"happy","lat":48.8566,"lng":2.3522}'
curl -s 'http://localhost:8787/presence?lat=48.8566&lng=2.3522&radius=5000'
curl -s -X DELETE http://localhost:8787/presence/presence-2f0c9a1e-7b3d-4a5e-9c1f-1234567890ab
```

## Limites actuelles

- L’API est publique, sans authentification. CORS accepte le site GitHub Pages, les
  aperçus Freebuff et le développement local. La limite de débit par IP et la validation
  stricte réduisent les abus, mais une vérification de jeton reste nécessaire avant d’y
  stocker des données privées. La présence est anonyme et précise (6 décimales) ; un
  TTL de 5 minutes, la suppression à la désactivation et l’interrupteur limitent le partage.
- La répartition se fait à l’écriture par hachage de l’identifiant ; il n’y a pas de
  rééquilibrage automatique des enregistrements déjà écrits. La purge des signalements
  expirés côté Worker est opportuniste (à chaque lecture ou création).
- Un déploiement hébergé doit fournir `SHARD_1_DATABASE_URL` et
  `SHARD_2_DATABASE_URL` (et leurs variantes `_UNPOOLED` pour les migrations).
- L’URL publique actuelle est celle de l’environnement `production` Sites.
