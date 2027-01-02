# Local gateway

The gateway binds 127.0.0.1 and defaults to 8028. Use that exact host. Static files are allowlisted. Browser requests cannot invoke Docker actions. The native gateway needs read access to Docker metadata. No socket is mounted into web containers.

- GET /ui/session returns the deployment id, lab flag and fixed size. Browser client IDs and records use this id. Old unscoped UI-03 data is deliberately left untouched and excluded.
- GET /ui/events and /ui/seats use BookingClient with event-1. Artwork, venue, price and date remain presentation data.
- POST /ui/bookings accepts JSON containing request_id, client_id, event_id and seat_id. Supply X-Eventra-Deployment from the session. A mismatched scope gives 409. Docker identity is checked again before submission. An unavailable deployment can fail closed. Keep the original payload until reconciled.
- GET /ui/lookup?request_id=... reports the exact reference outcome. An uncertain local payload remains uncertain until an identical retry resolves it. ID_REUSE remains distinct. An independent browser cannot reconstruct the seat from a reference alone.
- GET /ui/status samples each node independently. GET /ui/activity shows up to 250 recent local client observations in memory. Reachability does not establish quorum or a global order.
- GET /ui/demo returns lab false in normal mode. In lab mode it reads the deployment report, restart trace samples and policy and application clock readbacks. Missing observations stay unavailable. No administrative mutations are routed. Operator actions use an exclusive local lock.

Identity includes project and a digest of named volume metadata including creation times. Do not replace databases inside an existing volume or clone identical metadata. Such changes cannot reliably be detected. Use separate projects and fresh volumes for independent deployments. Stop the gateway before changing projects. Browser storage is local to the origin and profile. Clearing it removes local payloads. No automatic retry occurs on reload.
