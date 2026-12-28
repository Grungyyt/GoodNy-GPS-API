import { defineConfig } from "@neon/config/v1";

// Politique Neon commune aux deux projets de l'API :
// muddy-silence-08456421 (shard 1) et green-wildflower-79069269 (shard 2).
// Postgres est fourni sur chaque branche ; aucune autre ressource n'est requise.
export default defineConfig({
  auth: false,
  branch: (branch) => {
    if (branch.isDefault) {
      return {};
    }
    if (!branch.exists) {
      return { ttl: "7d" };
    }
    return {};
  },
});
