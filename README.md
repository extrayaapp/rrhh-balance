# RRHH Balance — Reverdecer Este

App web de personal (faltas, licencias, sanciones, balance e informes).

- Se publica en Cloudflare Workers (`faena`, antes `rrhh-c14`) automáticamente con cada cambio en la rama `main`.
- Los datos viven en Supabase. Acá no hay datos de personal ni claves secretas: `config.js` lleva solo la clave *publishable*.
- No subir nunca: planillas con cédulas, archivos `.sql` con datos, la clave `sb_secret_...`, la clave VAPID privada ni el `CRON_SECRET`.
