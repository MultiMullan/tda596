# Lab 1: HTTP server (TDA596)

## Build and run
<!-- 2–3 lines: the go build command, how to start it with a port, where files are served from (www/) -->

## What it does
<!-- 3–4 bullets: GET/POST, allowed extensions + content types, which status codes and when
     (400 / 404 / 501), path traversal protection -->

## Design choices
### Concurrency limit
<!-- buffered channel as a semaphore; why the token is taken BEFORE Accept
     (waiting clients stay in the kernel backlog); released with defer -->

### Atomic file updates
<!-- per-file RWMutex: GETs share, POSTs exclusive; lock covers ONLY the disk operation,
     never network I/O (and why: a client that stops reading). Briefly: the alternatives
     you considered, (a) one global lock and (c) temp file + rename, and why you chose this -->

### Deadlines
<!-- why: idle clients would otherwise hold all 10 slots; read deadline before parsing,
     write deadline per response -->

## Testing
<!-- what you ran: curl cases per status code, path traversal on GET and POST,
     the idle-client test, -race, the stress test and its result (only 2 fingerprints) -->

## Known limitations
<!-- the honest list: lock map grows forever (also from GETs of missing files);
     10 s absolute deadline cuts off very slow uploads/downloads (what you'd do instead);
     no upload size limit (if you skipped it); unknown methods give 501 instead of 400 (if not fixed) -->