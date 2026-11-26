import { api } from "encore.dev/api";

// Serves the game client (game/public/index.html) at "/" as a fallback route.
export const assets = api.static({ expose: true, path: "/!path", dir: "./public" });
