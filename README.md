# GoodNy GPS API

API HTTP Node.js (Hono + `node-postgres`) qui répartit des enregistrements JSON entre
plusieurs serveurs Neon Postgres. La répartition est déterministe : un hachage FNV-1a
de l'identifiant de l'enregistrement choisit le serveur. Le même identifiant tombe donc
toujours sur le même serveur, sans table d'annuaire.

| Shard | Projet Neon | Branche | Variables locales |
| --- | --- | --- | --- |
| `shard-1` | `muddy-silence-08456421` | `production` | `.env.local` |
| `shard-2` | `green-wildflower-79069269` | `production` | `.env.shard2.local` |

## Fonctionnement

- **Driver** : `pg` (node-postgres), recommandé pour un serveur Node longue durée. Un pool
  de 5 connexions est créé au démarrage pour chaque serveur Neon et réutilisé par toutes
  les requêtes. Les migrations utilisent la connexion directe non poolée
  (`DATABASE_URL_UNPOOLED`), comme recommandé par Neon.
- **Schéma** : chaque serveur contient la table `records` (`id`, `kind`, `payload` JSONB,
  `created_at`, `updated_at`) et `schema_migrations`. Les migrations SQL sont dans
  `migrations/`.
- **Répartition** : `POST /records` hache l'identifiant et écrit sur un seul serveur.
  `GET /records/:id` et `DELETE /records/:id` visent le même serveur. `GET /records`
  interroge les deux serveurs puis fusionne les résultats.
- **Résilience** : `GET /health` teste les deux bases et renvoie `503` si l'une ne répond
  pas.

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

Variables lues par l'API :

| Variable | Rôle |
| --- | --- |
| `DATABASE_URL` dans `.env.local` | Connexion poolée du shard 1 |
| `DATABASE_URL_UNPOOLED` dans `.env.local` | Connexion directe du shard 1 (migrations) |
| `DATABASE_URL` dans `.env.shard2.local` | Connexion poolée du shard 2 |
| `DATABASE_URL_UNPOOLED` dans `.env.shard2.local` | Connexion directe du shard 2 (migrations) |
| `SHARD_1_DATABASE_URL`, `SHARD_2_DATABASE_URL` | Remplacent les fichiers pour un déploiement hébergé |
| `SHARD_1_PROJECT_ID`, `SHARD_2_PROJECT_ID` | Identifiants affichés par l'API (valeurs par défaut : les deux projets) |
| `PORT` | Port HTTP (8787 par défaut) |

`.env.local`, `.env.shard2.local`, `.neon` et `dist/` ne sont pas versionnés.
`.env.example` documente les variables.

## Endpoints

| Méthode | Chemin | Description |
| --- | --- | --- |
| `GET` | `/` | Nom de l'API et liste des routes |
| `GET` | `/health` | État, latence et nombre d'enregistrements des deux serveurs Neon |
| `GET` | `/shards` | Stratégie et état des shards |
| `POST` | `/records` | Crée un enregistrement sur le shard calculé depuis son `id` |
| `GET` | `/records/:id` | Lit un enregistrement sur son shard |
| `GET` | `/records?limit=50` | Fusionne les enregistrements des shards (limite 1 à 200) |
| `DELETE` | `/records/:id` | Supprime un enregistrement sur son shard |

`POST /records` accepte `{ "id"?: string, "kind"?: string, "payload"?: any }`. Sans `id`,
un UUID est généré. La réponse `201` contient l'enregistrement et `shard` :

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
renvoient `404` si l'enregistrement n'existe pas sur le shard assigné.

```bash
curl -s http://localhost:8787/health
curl -s -X POST http://localhost:8787/records \
  -H 'Content-Type: application/json' \
  -d '{"id":"demo-1","kind":"report","payload":{"lat":48.8566,"lng":2.3522}}'
curl -s http://localhost:8787/records/demo-1
curl -s 'http://localhost:8787/records?limit=20'
curl -s -X DELETE http://localhost:8787/records/demo-1
```

## Vérification effectuée

- `npm run migrate` : `001_create_records.sql` appliqué sur `shard-1` et `shard-2`.
- `GET /health` : `200`, les deux serveurs répondent `status: "ok"`.
- 8 `POST /records` : 4 enregistrements sur `shard-1` (muddy-silence-08456421) et
  4 sur `shard-2` (green-wildflower-79069269).
- `GET /records/:id` : chaque identifiant est relu sur le même shard ; doublon refusé
  en `409` ; `GET /records?limit=20` fusionne les deux shards ; `DELETE` puis `GET`
  renvoient `200` puis `404`.
- Lecture directe avec `pg` : 3 lignes restantes sur chaque base avant le nettoyage
  final des enregistrements de test.
- `npx neon deploy` n'a pas pu s'exécuter : aucune clé API Neon n'était disponible dans
  cet environnement. Les migrations ont été appliquées directement sur les deux bases
  avec les URL de connexion fournies, sans les écrire dans le dépôt.

## Limites actuelles

- L'API est publique, sans authentification, avec CORS ouvert à toutes les origines.
  Ajouter une vérification de jeton avant d'y stocker des données privées.
- La répartition se fait à l'écriture par hachage de l'identifiant ; il n'y a pas de
  rééquilibrage automatique des enregistrements déjà écrits.
- Un déploiement hébergé hors Neon doit fournir `SHARD_1_DATABASE_URL` et
  `SHARD_2_DATABASE_URL` (et leurs variantes `_UNPOOLED` pour les migrations).
